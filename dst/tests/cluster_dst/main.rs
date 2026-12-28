mod cluster;
mod resilience;
mod routing_and_streaming;

use std::{
    fmt::Write as _,
    process::Command,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant, SystemTime},
};

use cachey_client::Priority;
use parking_lot::Mutex;
use rand::{SeedableRng as _, rngs::StdRng};
use tokio::sync::watch;

use self::{
    cluster::{
        CLIENT_NAMES, ClusterState, POD_NAMES, all_endpoints, build_client,
        default_sim_load_bounds, make_profiles, run_cachey_pod, wait_for_pods,
    },
    resilience::{
        ChaosFaultCounts, phase3_coalescing_hedging_and_pool,
        phase4_partitions_holds_drain_and_bounce, run_chaos_workload, run_nemesis,
        verify_full_convergence,
    },
    routing_and_streaming::{
        phase1_steady_state_and_streaming_ingress, phase2a_damped_weighted_routing,
        phase2b_streaming_ingress_and_closed_loop_network_bps,
    },
};

const SEED_ENV: &str = "CACHEY_DST_SEED";
const TRACE_PREFIX: &str = "DST_TRACE: ";

#[test]
fn deterministic_cluster_simulation() {
    assert_real_clocks();
    if let Ok(raw) = std::env::var(SEED_ENV) {
        let seed: u64 = raw.parse().expect("CACHEY_DST_SEED must be a u64");
        for line in simulate(seed) {
            println!("{TRACE_PREFIX}{line}");
        }
    } else {
        let (run1a, run1b, run2, run3) = std::thread::scope(|scope| {
            let h1a = scope.spawn(|| run_seed_subprocess(1));
            let h1b = scope.spawn(|| run_seed_subprocess(1));
            let h2 = scope.spawn(|| run_seed_subprocess(2));
            let h3 = scope.spawn(|| run_seed_subprocess(3));
            (
                h1a.join().expect("seed 1a thread"),
                h1b.join().expect("seed 1b thread"),
                h2.join().expect("seed 2 thread"),
                h3.join().expect("seed 3 thread"),
            )
        });
        assert!(
            run1a.len() > 1,
            "simulation transcript must include outcomes"
        );
        assert!(
            run1a[0].starts_with("seed="),
            "expected seed banner on line 0, got {:?}",
            run1a[0]
        );
        assert_eq!(
            run1a,
            run1b,
            "seed 1 replay diverged:\n--- run 1a ---\n{}\n--- run 1b ---\n{}",
            run1a.join("\n"),
            run1b.join("\n"),
        );

        assert_ne!(
            &run1a[1..],
            &run2[1..],
            "distinct seeds 1 and 2 must diverge in simulation outcomes"
        );
        assert_ne!(
            &run1a[1..],
            &run3[1..],
            "distinct seeds 1 and 3 must diverge in simulation outcomes"
        );
        assert_ne!(
            &run2[1..],
            &run3[1..],
            "distinct seeds 2 and 3 must diverge in simulation outcomes"
        );
    }
}

fn run_seed_subprocess(seed: u64) -> Vec<String> {
    let exe = std::env::current_exe().expect("current test executable path");
    let output = Command::new(exe)
        .args(["--exact", "deterministic_cluster_simulation", "--nocapture"])
        .env(SEED_ENV, seed.to_string())
        .output()
        .expect("spawn cachey-dst subprocess");
    assert!(
        output.status.success(),
        "cachey-dst seed {seed} failed (status={}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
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

fn format_summary_lines(
    state: &ClusterState,
    faults: &ChaosFaultCounts,
    elapsed: Duration,
) -> Vec<String> {
    let chaos = state.client_chaos.lock();
    let boots: Vec<u64> = (0..3).map(|i| state.boot_count(i)).collect();
    let normal_hits = state.fetch_hits(Priority::Normal);
    let high_hits = state.fetch_hits(Priority::High);
    let stats_hits: [u64; 3] = std::array::from_fn(|i| state.stats_hits(i));
    let replica_reads: [u64; 3] = std::array::from_fn(|r| state.replica_reads_for(r));

    let mut lines = Vec::new();
    lines.push(format!(
        "phase5: chaos c0=(ok={},err={}) c1=(ok={},err={}) faults=(part={},oneway={},hold={},drain={},bounce={},churn={},replica={})",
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
    ));
    let mut totals = String::new();
    let _ = write!(
        &mut totals,
        "totals: elapsed_ms={} boots={boots:?} normal_hits={normal_hits:?} high_hits={high_hits:?} stats_hits={stats_hits:?} replica_reads={replica_reads:?}",
        elapsed.as_millis(),
    );
    lines.push(totals);
    lines
}

fn simulate(seed: u64) -> Vec<String> {
    mad_turmoil::rand::set_rng(StdRng::seed_from_u64(seed));
    let rng_a = getrandom::u64().expect("deterministic getrandom u64");
    let rng_b = getrandom::u64().expect("deterministic getrandom u64");
    let clock_guard = mad_turmoil::time::SimClocksGuard::init();

    let state = Arc::new(ClusterState::new(seed));
    state.log(format!(
        "seed={seed} getrandom=({rng_a:#018x},{rng_b:#018x})"
    ));

    let (ep0_tx, ep0_rx) = watch::channel(all_endpoints());
    let (ep1_tx, ep1_rx) = watch::channel(all_endpoints());
    let chaos_faults = Arc::new(Mutex::new(ChaosFaultCounts::default()));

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
            run_cachey_pod(pod_idx, Arc::clone(&state))
        });
    }

    let state_c0 = Arc::clone(&state);
    let faults_out = Arc::clone(&chaos_faults);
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

        state_c0.chaos_started.store(true, Ordering::Release);
        state_c0.chaos_start.notify_waiters();

        let nemesis_task = tokio::spawn(run_nemesis(seed, Arc::clone(&state_c0), [ep0_tx, ep1_tx]));
        run_chaos_workload(
            seed,
            0,
            Arc::clone(&state_c0),
            Arc::clone(&client),
            bulk.clone(),
            fast.clone(),
        )
        .await;
        let faults = nemesis_task.await.expect("nemesis task");
        *faults_out.lock() = faults;

        state_c0.chaos_finished.store(true, Ordering::Release);
        state_c0.chaos_done.notify_waiters();
        verify_full_convergence(&state_c0, &client, &bulk, &fast).await;
        Ok(())
    });

    let state_c1 = Arc::clone(&state);
    sim.client(CLIENT_NAMES[1], async move {
        wait_for_pods(&state_c1).await;
        if !state_c1.chaos_started.load(Ordering::Acquire) {
            state_c1.chaos_start.notified().await;
        }
        let client = Arc::new(build_client(ep1_rx, default_sim_load_bounds()));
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
        verify_full_convergence(&state_c1, &client, &bulk, &fast).await;
        Ok(())
    });

    loop {
        let finished = sim.step().expect("turmoil simulation step");
        while let Some(pod_idx) = state.bounces.pop() {
            sim.bounce(POD_NAMES[pod_idx]);
        }
        if finished {
            break;
        }
    }

    let elapsed = sim.elapsed();
    let summary = format_summary_lines(&state, &chaos_faults.lock(), elapsed);
    let mut transcript = std::mem::take(&mut *state.transcript.lock());
    transcript.extend(summary);

    drop(sim);
    drop(clock_guard);
    assert_real_clocks();
    transcript
}
