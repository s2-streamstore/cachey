mod cluster;
mod resilience;
mod routing_and_streaming;

use std::{
    collections::BTreeSet,
    fmt::Write as _,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use cachey_client::Priority;
use parking_lot::Mutex;
use rand::{RngExt as _, SeedableRng as _, rngs::StdRng};
use tokio::sync::watch;

use self::{
    cluster::{
        CLIENT_NAMES, ChaosSimParams, ClusterState, POD_NAMES, PodKeySets, PodLimits,
        all_endpoints, build_client, build_client_with_config, default_sim_load_bounds,
        discover_primary_key_sets, make_profiles, run_cachey_pod, wait_for_pods,
    },
    resilience::{
        ChaosFaultCounts, DEFAULT_CHAOS_ROUNDS, drive_nemesis_and_workload,
        phase3_coalescing_hedging_and_pool, phase4_partitions_holds_drain_and_bounce,
        run_chaos_workload, run_nemesis, verify_strict_convergence,
    },
    routing_and_streaming::{
        phase1_steady_state_and_streaming_ingress, phase2a_damped_weighted_routing,
        phase2b_streaming_ingress_and_closed_loop_network_bps,
    },
};

const SEED_ENV: &str = "CACHEY_DST_SEED";
const BASE_SEED_ENV: &str = "CACHEY_DST_BASE_SEED";
const COUNT_ENV: &str = "CACHEY_DST_COUNT";
const CHAOS_ROUNDS_ENV: &str = "CACHEY_DST_CHAOS_ROUNDS";
const REPLAY_CHECKS_ENV: &str = "CACHEY_DST_REPLAY_CHECKS";
const TRACE_PREFIX: &str = "DST_TRACE: ";

const SCRIPTED_TEST_NAME: &str = "scripted_cluster_scenarios";
const CHAOS_TEST_NAME: &str = "randomized_cluster_chaos";
const DEFAULT_CHAOS_COUNT: usize = 3;
const DEFAULT_REPLAY_CHECKS: usize = 1;

#[test]
fn scripted_cluster_scenarios() {
    assert_real_clocks();
    if let Ok(raw) = std::env::var(SEED_ENV) {
        let seed: u64 = raw.parse().expect("CACHEY_DST_SEED must be a u64");
        for line in simulate_scripted(seed) {
            println!("{TRACE_PREFIX}{line}");
        }
        return;
    }

    let seeds = pick_distinct_seeds(2);
    let (s1, s2) = (seeds[0], seeds[1]);
    eprintln!("cachey-dst {SCRIPTED_TEST_NAME} seeds=[{s1}, {s2}]");

    let jobs = vec![(s1, None), (s1, None), (s2, None)];
    let results = run_jobs_in_parallel(SCRIPTED_TEST_NAME, &jobs);
    let (run1a, run1b, run2) = (&results[0], &results[1], &results[2]);

    assert!(
        run1a.len() > 1 && run1a[0].starts_with("seed="),
        "simulation transcript must include seed banner and outcomes (repro: {})",
        repro_command(SCRIPTED_TEST_NAME, s1, None),
    );
    assert_eq!(
        run1a,
        run1b,
        "seed {s1} replay diverged (repro: {}):\n--- run a ---\n{}\n--- run b ---\n{}",
        repro_command(SCRIPTED_TEST_NAME, s1, None),
        run1a.join("\n"),
        run1b.join("\n"),
    );
    assert_ne!(
        &run1a[1..],
        &run2[1..],
        "distinct seeds {s1} and {s2} must diverge in simulation outcomes"
    );
}

#[test]
fn randomized_cluster_chaos() {
    assert_real_clocks();
    let rounds = parse_env_usize(CHAOS_ROUNDS_ENV, DEFAULT_CHAOS_ROUNDS);
    assert!(rounds >= 1, "{CHAOS_ROUNDS_ENV} must be >= 1");

    if let Ok(raw) = std::env::var(SEED_ENV) {
        let seed: u64 = raw.parse().expect("CACHEY_DST_SEED must be a u64");
        for line in simulate_chaos(seed, rounds) {
            println!("{TRACE_PREFIX}{line}");
        }
        return;
    }

    let count = parse_env_usize(COUNT_ENV, DEFAULT_CHAOS_COUNT);
    assert!(count >= 1, "{COUNT_ENV} must be >= 1");
    let replay_checks = parse_env_usize(REPLAY_CHECKS_ENV, DEFAULT_REPLAY_CHECKS).min(count);
    let seeds = pick_distinct_seeds(count);

    if seeds.len() <= 16 {
        eprintln!(
            "cachey-dst {CHAOS_TEST_NAME} count={count} rounds={rounds} replay_checks={replay_checks} seeds={seeds:?}"
        );
    } else {
        eprintln!(
            "cachey-dst {CHAOS_TEST_NAME} count={count} rounds={rounds} replay_checks={replay_checks} first_seeds={:?}",
            &seeds[..8]
        );
    }

    let mut jobs = Vec::with_capacity(count + replay_checks);
    for &seed in &seeds {
        jobs.push((seed, Some(rounds)));
    }
    for &seed in seeds.iter().take(replay_checks) {
        jobs.push((seed, Some(rounds)));
    }

    let results = run_jobs_in_parallel(CHAOS_TEST_NAME, &jobs);

    for (idx, &seed) in seeds.iter().take(replay_checks).enumerate() {
        let run_a = &results[idx];
        let run_b = &results[count + idx];
        assert!(
            run_a.len() > 1 && run_a[0].starts_with("seed="),
            "chaos transcript must include seed banner and outcomes (repro: {})",
            repro_command(CHAOS_TEST_NAME, seed, Some(rounds)),
        );
        assert_eq!(
            run_a,
            run_b,
            "chaos seed {seed} replay diverged (repro: {}):\n--- run a ---\n{}\n--- run b ---\n{}",
            repro_command(CHAOS_TEST_NAME, seed, Some(rounds)),
            run_a.join("\n"),
            run_b.join("\n"),
        );
    }

    if count >= 2 {
        let unique_outcomes: BTreeSet<&[String]> = results[..count]
            .iter()
            .map(|transcript| &transcript[1..])
            .collect();
        assert_eq!(
            unique_outcomes.len(),
            count,
            "distinct chaos seeds must diverge in outcomes (unique={}, count={count})",
            unique_outcomes.len()
        );
    }
}

fn parse_env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(raw) => raw
            .parse()
            .unwrap_or_else(|err| panic!("{name}={raw:?} must be a usize: {err}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(err) => panic!("failed reading {name}: {err}"),
    }
}

fn pick_distinct_seeds(count: usize) -> Vec<u64> {
    let mut seen = BTreeSet::new();
    let mut seeds = Vec::with_capacity(count);
    let mut base_rng = std::env::var(BASE_SEED_ENV)
        .ok()
        .filter(|raw| !raw.is_empty())
        .map(|raw| {
            let base: u64 = raw
                .parse()
                .unwrap_or_else(|err| panic!("{BASE_SEED_ENV}={raw:?} must be a u64: {err}"));
            StdRng::seed_from_u64(base)
        });

    while seeds.len() < count {
        let candidate = match base_rng.as_mut() {
            Some(rng) => rng.random(),
            None => getrandom::u64().expect("OS getrandom u64 before mad-turmoil init"),
        };
        if seen.insert(candidate) {
            seeds.push(candidate);
        }
    }
    seeds
}

fn repro_command(test_name: &str, seed: u64, rounds: Option<usize>) -> String {
    match rounds {
        Some(rounds) => format!(
            "{SEED_ENV}={seed} {CHAOS_ROUNDS_ENV}={rounds} cargo test --locked -p cachey-dst --test cluster_dst -- --exact {test_name} --nocapture"
        ),
        None => format!(
            "{SEED_ENV}={seed} cargo test --locked -p cachey-dst --test cluster_dst -- --exact {test_name} --nocapture"
        ),
    }
}

fn run_jobs_in_parallel(test_name: &str, jobs: &[(u64, Option<usize>)]) -> Vec<Vec<String>> {
    let parallelism = std::thread::available_parallelism()
        .map_or(4, usize::from)
        .min(jobs.len())
        .max(1);
    let next_idx = AtomicUsize::new(0);
    let slots: Vec<Mutex<Option<Vec<String>>>> =
        (0..jobs.len()).map(|_| Mutex::new(None)).collect();

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(parallelism);
        for _ in 0..parallelism {
            let next_idx = &next_idx;
            let slots = &slots;
            handles.push(scope.spawn(move || {
                loop {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= jobs.len() {
                        break;
                    }
                    let (seed, rounds) = jobs[idx];
                    let transcript = run_seed_subprocess(test_name, seed, rounds);
                    *slots[idx].lock() = Some(transcript);
                }
            }));
        }
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });

    slots
        .into_iter()
        .map(|slot| slot.into_inner().expect("completed job slot"))
        .collect()
}

fn run_seed_subprocess(test_name: &str, seed: u64, rounds: Option<usize>) -> Vec<String> {
    let exe = std::env::current_exe().expect("current test executable path");
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", test_name, "--nocapture"])
        .env(SEED_ENV, seed.to_string())
        .env_remove(BASE_SEED_ENV)
        .env_remove(COUNT_ENV)
        .env_remove(REPLAY_CHECKS_ENV);
    if let Some(rounds) = rounds {
        cmd.env(CHAOS_ROUNDS_ENV, rounds.to_string());
    }
    let output = cmd.output().expect("spawn cachey-dst subprocess");
    assert!(
        output.status.success(),
        "cachey-dst {test_name} seed {seed} failed (status={})\nReproduce with:\n  {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        repro_command(test_name, seed, rounds),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    String::from_utf8(output.stdout)
        .expect("utf8 transcript")
        .lines()
        .filter_map(|line| line.strip_prefix(TRACE_PREFIX))
        .map(str::to_owned)
        .collect()
}

fn assert_real_clocks() {
    let since_epoch = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("system time after unix epoch");
    assert!(since_epoch > Duration::from_secs(1_700_000_000));
    let start = Instant::now();
    std::thread::sleep(Duration::from_millis(2));
    assert!(start.elapsed() >= Duration::from_millis(2));
}

fn format_totals_line(state: &ClusterState, elapsed: Duration) -> String {
    let boots: Vec<u64> = (0..3).map(|i| state.boot_count(i)).collect();
    let normal_hits = state.fetch_hits(Priority::Normal);
    let high_hits = state.fetch_hits(Priority::High);
    let stats_hits: [u64; 3] = std::array::from_fn(|i| state.stats_hits(i));
    let replica_reads: [u64; 3] = std::array::from_fn(|r| state.replica_reads_for(r));

    let mut totals = String::new();
    let _ = write!(
        &mut totals,
        "totals: elapsed_ms={} boots={boots:?} normal_hits={normal_hits:?} high_hits={high_hits:?} stats_hits={stats_hits:?} replica_reads={replica_reads:?}",
        elapsed.as_millis(),
    );
    totals
}

fn format_chaos_summary_lines(
    state: &ClusterState,
    faults: &ChaosFaultCounts,
    elapsed: Duration,
) -> Vec<String> {
    let chaos = state.client_chaos.lock();
    vec![
        format!(
            "chaos: c0=(ok={},err={}) c1=(ok={},err={}) faults=(part={},oneway={},hold={},drain={},bounce={},churn={},replica={},mem={})",
            chaos[0].ok,
            chaos[0].transient_err,
            chaos[1].ok,
            chaos[1].transient_err,
            faults.partitions,
            faults.oneway_partitions,
            faults.holds,
            faults.drains,
            faults.bounces,
            faults.endpoint_churns,
            faults.replica_faults,
            faults.memory_holds,
        ),
        format_totals_line(state, elapsed),
    ]
}

fn simulate_scripted(seed: u64) -> Vec<String> {
    mad_turmoil::rand::set_rng(StdRng::seed_from_u64(seed));
    let rng_a = getrandom::u64().expect("deterministic getrandom u64");
    let rng_b = getrandom::u64().expect("deterministic getrandom u64");
    let clock_guard = mad_turmoil::time::SimClocksGuard::init();

    let state = Arc::new(ClusterState::new(seed));
    state.log(format!(
        "seed={seed} getrandom=({rng_a:#018x},{rng_b:#018x})"
    ));

    let (ep0_tx, ep0_rx) = watch::channel(all_endpoints());
    let mut sim = turmoil::Builder::new()
        .rng_seed(seed)
        .tick_duration(Duration::from_millis(5))
        .simulation_duration(Duration::from_secs(600))
        .min_message_latency(Duration::from_millis(5))
        .max_message_latency(Duration::from_millis(15))
        .epoch(SystemTime::UNIX_EPOCH)
        .build();

    for (pod_idx, pod_name) in POD_NAMES.into_iter().enumerate() {
        let state = Arc::clone(&state);
        sim.host(pod_name, move || {
            run_cachey_pod(pod_idx, Arc::clone(&state), PodLimits::default())
        });
    }

    let state_c0 = Arc::clone(&state);
    sim.client(CLIENT_NAMES[0], async move {
        wait_for_pods(&state_c0).await;
        let client = Arc::new(build_client(ep0_rx, default_sim_load_bounds()));
        let (bulk, fast) = make_profiles();

        let keys =
            phase1_steady_state_and_streaming_ingress(&state_c0, &client, &bulk, &fast).await;
        phase2a_damped_weighted_routing(&state_c0, &client, &bulk, &fast, &keys).await;
        phase2b_streaming_ingress_and_closed_loop_network_bps(&state_c0, &bulk, &fast, &keys).await;
        phase3_coalescing_hedging_and_pool(&state_c0, &client, &bulk, &fast).await;
        phase4_partitions_holds_drain_and_bounce(&state_c0, &client, &ep0_tx, &bulk, &fast, &keys)
            .await;
        Ok(())
    });

    drive_sim_to_completion(&mut sim, &state);

    let elapsed = sim.elapsed();
    let mut transcript = std::mem::take(&mut *state.transcript.lock());
    transcript.push(format_totals_line(&state, elapsed));

    drop(sim);
    drop(clock_guard);
    assert_real_clocks();
    transcript
}

fn simulate_chaos(seed: u64, rounds: usize) -> Vec<String> {
    mad_turmoil::rand::set_rng(StdRng::seed_from_u64(seed));
    let rng_a = getrandom::u64().expect("deterministic getrandom u64");
    let rng_b = getrandom::u64().expect("deterministic getrandom u64");
    let clock_guard = mad_turmoil::time::SimClocksGuard::init();

    let params = ChaosSimParams::from_seed(seed);
    let state = Arc::new(ClusterState::new(seed));
    state.log(format!(
        "seed={seed} getrandom=({rng_a:#018x},{rng_b:#018x})"
    ));
    state.log(format!("params: rounds={rounds} {}", params.summary()));

    let (ep0_tx, ep0_rx) = watch::channel(all_endpoints());
    let (ep1_tx, ep1_rx) = watch::channel(all_endpoints());
    let chaos_faults = Arc::new(Mutex::new(ChaosFaultCounts::default()));
    let shared_keys: Arc<Mutex<Option<PodKeySets>>> = Arc::new(Mutex::new(None));

    let sim_budget = Duration::from_secs(600 + (rounds as u64).saturating_mul(12));
    let mut sim = turmoil::Builder::new()
        .rng_seed(seed)
        .tick_duration(Duration::from_millis(5))
        .simulation_duration(sim_budget)
        .min_message_latency(Duration::from_millis(params.min_latency_ms))
        .max_message_latency(Duration::from_millis(params.max_latency_ms))
        .epoch(SystemTime::UNIX_EPOCH)
        .build();

    for (pod_idx, pod_name) in POD_NAMES.into_iter().enumerate() {
        let state = Arc::clone(&state);
        let pod_limits = params.pod_limits.clone();
        sim.host(pod_name, move || {
            run_cachey_pod(pod_idx, Arc::clone(&state), pod_limits.clone())
        });
    }

    register_chaos_clients(
        &mut sim,
        seed,
        rounds,
        &params,
        &state,
        [ep0_tx, ep1_tx],
        [ep0_rx, ep1_rx],
        &chaos_faults,
        &shared_keys,
    );

    drive_sim_to_completion(&mut sim, &state);

    let elapsed = sim.elapsed();
    let summary = format_chaos_summary_lines(&state, &chaos_faults.lock(), elapsed);
    let mut transcript = std::mem::take(&mut *state.transcript.lock());
    transcript.extend(summary);

    drop(sim);
    drop(clock_guard);
    assert_real_clocks();
    transcript
}

#[allow(clippy::too_many_arguments)]
fn register_chaos_clients(
    sim: &mut turmoil::Sim<'_>,
    seed: u64,
    rounds: usize,
    params: &ChaosSimParams,
    state: &Arc<ClusterState>,
    ep_txs: [watch::Sender<Arc<cachey_client::Endpoints>>; 2],
    ep_rxs: [watch::Receiver<Arc<cachey_client::Endpoints>>; 2],
    chaos_faults: &Arc<Mutex<ChaosFaultCounts>>,
    shared_keys: &Arc<Mutex<Option<PodKeySets>>>,
) {
    let [ep0_tx, ep1_tx] = ep_txs;
    let [ep0_rx, ep1_rx] = ep_rxs;
    let poll_interval = params.poll_interval;
    let max_conns = params.client_config.normal_pool.max_conns;
    let heal_wait = poll_interval.saturating_mul(2) + Duration::from_secs(1);
    let c0_drain_wait = Duration::from_secs(11).saturating_sub(heal_wait);

    let state_c0 = Arc::clone(state);
    let cfg_c0 = params.client_config.clone();
    let faults_out = Arc::clone(chaos_faults);
    let keys_c0 = Arc::clone(shared_keys);
    sim.client(CLIENT_NAMES[0], async move {
        wait_for_pods(&state_c0).await;
        let client = Arc::new(build_client_with_config(ep0_rx, cfg_c0));
        let (bulk, fast) = make_profiles();

        let keys = discover_primary_key_sets(&state_c0, &client, &bulk, &fast).await;
        *keys_c0.lock() = Some(keys.clone());

        state_c0.chaos_started.store(true, Ordering::Release);
        state_c0.chaos_start.notify_waiters();

        let nemesis_task = tokio::spawn(run_nemesis(
            seed,
            rounds,
            poll_interval,
            Arc::clone(&state_c0),
            [ep0_tx, ep1_tx],
        ));
        let faults = drive_nemesis_and_workload(
            nemesis_task,
            run_chaos_workload(
                seed,
                0,
                Arc::clone(&state_c0),
                Arc::clone(&client),
                bulk.clone(),
                fast.clone(),
            ),
        )
        .await;
        *faults_out.lock() = faults;

        state_c0.chaos_finished.store(true, Ordering::Release);
        state_c0.chaos_done.notify_waiters();

        verify_strict_convergence(
            0,
            &state_c0,
            &client,
            &bulk,
            &fast,
            &keys,
            max_conns,
            c0_drain_wait,
        )
        .await;
        state_c0.client0_converged.store(true, Ordering::Release);
        state_c0.client0_converged_notify.notify_waiters();
        Ok(())
    });

    let state_c1 = Arc::clone(state);
    let cfg_c1 = params.client_config.clone();
    let keys_c1 = Arc::clone(shared_keys);
    sim.client(CLIENT_NAMES[1], async move {
        wait_for_pods(&state_c1).await;
        if !state_c1.chaos_started.load(Ordering::Acquire) {
            state_c1.chaos_start.notified().await;
        }
        let client = Arc::new(build_client_with_config(ep1_rx, cfg_c1));
        let (bulk, fast) = make_profiles();

        run_chaos_workload(
            seed,
            1,
            Arc::clone(&state_c1),
            Arc::clone(&client),
            bulk.clone(),
            fast.clone(),
        )
        .await;

        if !state_c1.chaos_finished.load(Ordering::Acquire) {
            state_c1.chaos_done.notified().await;
        }
        if !state_c1.client0_converged.load(Ordering::Acquire) {
            state_c1.client0_converged_notify.notified().await;
        }
        let keys = keys_c1.lock().clone().expect("client-0 discovered keys");
        verify_strict_convergence(
            1,
            &state_c1,
            &client,
            &bulk,
            &fast,
            &keys,
            max_conns,
            Duration::from_secs(11),
        )
        .await;
        Ok(())
    });
}

fn drive_sim_to_completion(sim: &mut turmoil::Sim<'_>, state: &ClusterState) {
    loop {
        let finished = sim.step().expect("turmoil simulation step");
        while let Some(pod_idx) = state.bounces.pop() {
            sim.bounce(POD_NAMES[pod_idx]);
        }
        if finished {
            break;
        }
    }
}
