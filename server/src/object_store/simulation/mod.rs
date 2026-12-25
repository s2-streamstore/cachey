mod backend;
mod model;
mod report;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use eyre::WrapErr as _;
use parking_lot::Mutex;
use tokio::time::{Instant, sleep_until};

pub(super) use self::report::AttemptKind;
use self::{
    backend::{SimulatedBackend, WARM_READ},
    model::{Scenario, mix},
    report::{Copy, Health, Observations, Read, Report},
};
use super::{Backend, DownloadLimits, Downloader, S3RequestConfig};
use crate::types::{ObjectKey, Priority, ReplicaList, ReplicaName};

struct Controls {
    capacity: Option<usize>,
    seed: u64,
    replica_overhead_bytes: u64,
    state: Mutex<ControlState>,
}

struct ControlState {
    epoch: Instant,
    recovery_draw: u64,
    copies: Vec<Copy>,
    active_copies: usize,
    peak_copies: usize,
    active_bytes: u64,
    peak_bytes: u64,
    active_replica_copies: Vec<usize>,
    peak_replica_copies: Vec<usize>,
    active_replica_bytes: Vec<u64>,
    peak_replica_bytes: Vec<u64>,
    completed_reads: usize,
}

impl Controls {
    fn new(scenario: &Scenario, seed: u64, native_reservoir: bool) -> Arc<Self> {
        let replica_count = scenario.replicas.len();
        Arc::new(Self {
            capacity: (!native_reservoir)
                .then_some(scenario.reads() * 2 + scenario.warmup_per_replica as usize + 16),
            seed,
            replica_overhead_bytes: if scenario.replica_max_bytes.is_some() {
                scenario.replica_per_request_overhead_bytes
            } else {
                0
            },
            state: Mutex::new(ControlState {
                epoch: Instant::now(),
                recovery_draw: 0,
                copies: vec![],
                active_copies: 0,
                peak_copies: 0,
                active_bytes: 0,
                peak_bytes: 0,
                active_replica_copies: vec![0; replica_count],
                peak_replica_copies: vec![0; replica_count],
                active_replica_bytes: vec![0; replica_count],
                peak_replica_bytes: vec![0; replica_count],
                completed_reads: 0,
            }),
        })
    }

    fn reset(&self, epoch: Instant) {
        let mut state = self.state.lock();
        state.epoch = epoch;
        state.copies.clear();
        state.peak_copies = 0;
        state.peak_bytes = 0;
        state.peak_replica_copies.fill(0);
        state.peak_replica_bytes.fill(0);
    }
}

tokio::task_local! { static CONTROLS: Arc<Controls>; }
tokio::task_local! { static COPY_INDEX: usize; }
tokio::task_local! { static QUEUED_ADMISSION_TIMEOUT: AtomicBool; }

pub(super) fn record_queued_admission_timeout() {
    let _ = QUEUED_ADMISSION_TIMEOUT.try_with(|flag| flag.store(true, Ordering::Relaxed));
}

pub(super) fn histogram_capacity() -> Option<usize> {
    CONTROLS
        .try_with(|controls| controls.capacity)
        .ok()
        .flatten()
}

pub(super) fn recovery_delay() -> Option<Duration> {
    CONTROLS
        .try_with(|controls| {
            let mut state = controls.state.lock();
            state.recovery_draw += 1;
            Duration::from_millis(24_000 + mix(controls.seed ^ state.recovery_draw) % 12_001)
        })
        .ok()
}

struct CopyGuard {
    controls: Arc<Controls>,
    index: usize,
    replica: usize,
    bytes: u64,
    replica_bytes: u64,
    won: bool,
}

impl Drop for CopyGuard {
    fn drop(&mut self) {
        let mut state = self.controls.state.lock();
        let now = state.epoch.elapsed().as_micros() as u64;
        state.copies[self.index].end_us = now;
        state.copies[self.index].won = self.won;
        state.active_copies -= 1;
        state.active_bytes -= self.bytes;
        state.active_replica_copies[self.replica] -= 1;
        state.active_replica_bytes[self.replica] -= self.replica_bytes;
    }
}

pub(super) async fn record_copy<T, E>(
    object: &ObjectKey,
    name: &ReplicaName,
    bytes: u64,
    kind: AttemptKind,
    overlaps: bool,
    fetch: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let Ok(mut guard) = CONTROLS.try_with(|controls| {
        let read = object
            .strip_prefix("read-")
            .expect("simulation object")
            .parse()
            .unwrap();
        let replica: usize = name
            .strip_prefix("replica-")
            .expect("simulation replica")
            .parse()
            .unwrap();
        let replica_bytes = bytes.saturating_add(controls.replica_overhead_bytes);
        let mut state = controls.state.lock();
        let index = state.copies.len();
        let start_us = state.epoch.elapsed().as_micros() as u64;
        state.active_copies += 1;
        state.peak_copies = state.peak_copies.max(state.active_copies);
        state.active_bytes += bytes;
        state.peak_bytes = state.peak_bytes.max(state.active_bytes);
        state.active_replica_copies[replica] += 1;
        state.peak_replica_copies[replica] =
            state.peak_replica_copies[replica].max(state.active_replica_copies[replica]);
        state.active_replica_bytes[replica] += replica_bytes;
        state.peak_replica_bytes[replica] =
            state.peak_replica_bytes[replica].max(state.active_replica_bytes[replica]);
        state.copies.push(Copy {
            read,
            replica,
            kind,
            overlaps,
            won: false,
            attempts: 0,
            start_us,
            end_us: 0,
        });
        CopyGuard {
            controls: controls.clone(),
            index,
            replica,
            bytes,
            replica_bytes,
            won: false,
        }
    }) else {
        return fetch.await;
    };
    // Retries and simultaneous copies on the same replica must remain distinguishable.
    let result = COPY_INDEX.scope(guard.index, fetch).await;
    guard.won = result.is_ok();
    result
}

async fn simulate(scenario: Scenario, seed: u64, native_reservoir: bool, trace: bool) -> Report {
    scenario.validate().expect("valid scenario");
    let backend = SimulatedBackend::new(Arc::new(scenario), seed);
    if backend.scenario.sdk_attempts > 1 {
        run(
            &backend,
            backend.s3_client(),
            &S3RequestConfig::default(),
            native_reservoir,
            trace,
        )
        .await
    } else {
        run(
            &backend,
            backend.clone(),
            &backend.scenario.delivery,
            native_reservoir,
            trace,
        )
        .await
    }
}

async fn run<B: Backend<Request = ()>>(
    backend: &SimulatedBackend,
    client: B,
    config: &B::Config,
    native_reservoir: bool,
    trace: bool,
) -> Report {
    let scenario = backend.scenario.as_ref();
    let seed = backend.seed;
    let controls = Controls::new(scenario, seed, native_reservoir);
    CONTROLS
        .scope(controls.clone(), async {
            let downloader =
                Downloader::new_shared(client, scenario.limits(), Arc::default()).unwrap();
            let replicas = ReplicaList::new(
                (0..scenario.replicas.len())
                    .map(|index| ReplicaName::new(format!("replica-{index}")).unwrap()),
            )
            .unwrap();
            calibrate(backend, &downloader, &replicas, config).await;
            let downloader = match scenario.replica_limits() {
                Some(limits) => downloader.with_replica_limits(limits).unwrap(),
                None => downloader,
            }
            .with_replica_locality_margin(Duration::from_millis(
                scenario.replica_locality_margin_ms,
            ));
            let high_downloader = downloader.with_priority(Priority::High);
            let epoch = backend.state.lock().epoch;
            controls.reset(epoch);
            let reads = futures::future::join_all((0..scenario.reads()).map(|id| {
                let high_priority = scenario.read_is_high_priority(seed, id as u64);
                let active_downloader = if high_priority {
                    &high_downloader
                } else {
                    &downloader
                };
                simulate_read(
                    backend,
                    active_downloader,
                    &replicas,
                    config,
                    epoch,
                    id as u64,
                    high_priority,
                )
            }))
            .await;
            let client_finished_us = epoch.elapsed().as_micros() as u64;
            backend.drain().await;
            let histograms = downloader.simulation_histograms();
            if !native_reservoir {
                assert!(
                    histograms
                        .iter()
                        .all(|(updates, retained)| *updates == *retained as u64),
                    "exact-retention histogram evicted samples"
                );
            }
            let (copies, peak_copies, peak_bytes, peak_replica_copies, peak_replica_bytes) = {
                let mut state = controls.state.lock();
                assert_eq!(state.active_copies, 0);
                assert!(state.active_replica_copies.iter().all(|&count| count == 0));
                assert!(state.active_replica_bytes.iter().all(|&bytes| bytes == 0));
                (
                    std::mem::take(&mut state.copies),
                    state.peak_copies,
                    state.peak_bytes,
                    std::mem::take(&mut state.peak_replica_copies),
                    std::mem::take(&mut state.peak_replica_bytes),
                )
            };
            Report::new(
                scenario.clone(),
                seed,
                native_reservoir,
                trace,
                Observations {
                    reads,
                    copies,
                    peak_copies,
                    peak_bytes,
                    peak_replica_copies,
                    peak_replica_bytes,
                    backend: &backend.state.lock(),
                    last_read_us: client_finished_us,
                    histograms,
                },
            )
        })
        .await
}

async fn calibrate<B: Backend<Request = ()>>(
    backend: &SimulatedBackend,
    downloader: &Downloader<B>,
    replicas: &ReplicaList,
    config: &B::Config,
) {
    let scenario = &backend.scenario;
    if scenario.warmup_per_replica == 0 {
        return;
    }

    // Calibrate even replicas too slow for the campaign deadline.
    let calibration = downloader
        .clone()
        .with_test_limits(DownloadLimits {
            download_timeout: Duration::from_secs(60),
            replica_timeout: Duration::from_secs(60),
            hedge_budget_percent: 0,
            ..scenario.limits()
        })
        .unwrap();
    for (index, replica) in replicas.iter().enumerate() {
        let singleton = ReplicaList::from(replica.clone());
        for warm in 0..scenario.warmup_per_replica {
            let id = WARM_READ + index as u64 * 1_000_000 + u64::from(warm);
            let range = 0..scenario.read_request_bytes(backend.seed, id);
            calibration
                .download(
                    &singleton,
                    ObjectKey::new(format!("read-{id}")).unwrap(),
                    &range,
                    None,
                    config,
                )
                .await
                .expect("healthy calibration read");
        }
    }
    backend.drain().await;
    backend.reset();
}

async fn simulate_read<B: Backend<Request = ()>>(
    backend: &SimulatedBackend,
    downloader: &Downloader<B>,
    replicas: &ReplicaList,
    config: &B::Config,
    epoch: Instant,
    id: u64,
    high_priority: bool,
) -> Read {
    let scenario = &backend.scenario;
    let seed = backend.seed;
    let at_us = scenario.arrival_us(seed, id);
    sleep_until(epoch + Duration::from_micros(at_us)).await;
    let started_us = epoch.elapsed().as_micros() as u64;
    let object = ObjectKey::new(format!("read-{id}")).unwrap();
    let body_bytes = scenario.read_body_bytes(seed, id);
    let range = 0..scenario.read_request_bytes(seed, id);
    let (result, queued_admission_timeout) = QUEUED_ADMISSION_TIMEOUT
        .scope(AtomicBool::new(false), async {
            let operation = downloader.download(replicas, object, &range, None, config);
            tokio::pin!(operation);
            let result = if let Some(cancel_ms) = scenario.read_cancel_after_ms(seed, id) {
                tokio::select! {
                    biased;
                    () = tokio::time::sleep(Duration::from_millis(cancel_ms)) => None,
                    result = &mut operation => Some(result),
                }
            } else {
                Some(operation.await)
            };
            let queued = QUEUED_ADMISSION_TIMEOUT.with(|flag| flag.load(Ordering::Relaxed));
            (result, queued)
        })
        .await;
    let end_us = epoch.elapsed().as_micros() as u64;
    let completion_order = CONTROLS.with(|controls| {
        let mut state = controls.state.lock();
        let order = state.completed_reads;
        state.completed_reads += 1;
        order
    });
    let (error, primary, winner, hedged, hedge) = match result {
        Some(Ok(output)) => {
            assert_eq!(output.piece.data.len(), body_bytes);
            (
                None,
                Some(output.primary_replica_idx),
                Some(output.used_replica_idx),
                output.hedged,
                output.hedge.map(|hedge| hedge.labels().join("/")),
            )
        }
        Some(Err(error)) => (
            Some(report::error_name(&error).to_owned()),
            None,
            None,
            false,
            None,
        ),
        None => (Some("caller_cancelled".to_owned()), None, None, false, None),
    };
    let mut health = vec![];
    downloader.observe_replica_metrics(|replica, metrics| {
        health.push(Health {
            replica: replica.strip_prefix("replica-").unwrap().parse().unwrap(),
            deprioritized: metrics.deprioritized,
            recovery_successes: metrics.recovery_successes,
        });
    });
    health.sort_by_key(|health| health.replica);
    Read {
        id,
        high_priority,
        body_bytes,
        completion_order,
        arrival_us: at_us,
        started_us,
        end_us,
        queued_admission_timeout,
        error,
        primary,
        winner,
        hedged,
        hedge,
        health,
    }
}

fn scenario_named(name: &str) -> Scenario {
    model::scenarios()
        .into_iter()
        .find(|scenario| scenario.name == name)
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn buffered_reads_do_not_train_streaming_body_hedges() {
    use model::{Delivery, Replica};

    let scenario = Scenario {
        name: "mixed".into(),
        body_bytes: 4096,
        replicas: vec![Replica {
            headers_ms: 3,
            body_ms: 40,
            ..Replica::default()
        }],
        hedge_percent: 100,
        ..Scenario::default()
    };
    let limits = scenario.limits();
    let backend = SimulatedBackend::new(Arc::new(scenario), 7);
    let downloader = Downloader::new(backend.clone(), limits, Arc::default()).unwrap();
    let replicas = ReplicaList::from(ReplicaName::new("replica-0").unwrap());
    let metrics = || {
        let mut snapshot = None;
        downloader.observe_replica_metrics(|_, metrics| snapshot = Some(metrics.clone()));
        snapshot.expect("observed the replica")
    };
    let read = async |delivery| {
        let result = downloader
            .download(
                &replicas,
                ObjectKey::new("read-0").unwrap(),
                &(0..4096),
                None,
                &delivery,
            )
            .await
            .unwrap();
        assert!(!result.hedged, "{delivery:?}");
    };

    read(Delivery::Buffered).await;
    read(Delivery::Buffered).await;
    let buffered = metrics();
    let latency = Duration::from_millis(43);
    assert_eq!(buffered.request.unwrap().sizes[0].quantiles, [latency; 3]);
    assert_eq!(buffered.first_byte_hedge_delays[0], Some(latency));
    assert_eq!(buffered.body_hedge_delays[0], None);

    read(Delivery::Streaming).await;
    read(Delivery::Buffered).await;
    read(Delivery::Streaming).await;
    assert_eq!(
        metrics().body_hedge_delays[0],
        Some(Duration::from_millis(40))
    );
    backend.drain().await;
}

#[tokio::test(start_paused = true)]
async fn simulation_guarantees() {
    for name in [
        "s3_express_healthy",
        "s3_standard_cold_cross_region_failover",
        "s3_express_two_zones_fail",
        "s3_express_two_zones_header_stall",
        "s3_express_two_zones_body_stall",
        "s3_standard_cross_region_deadline",
        "s3_standard_replication_lag",
        "s3_standard_internal_errors",
        "s3_express_guarded_recovery",
        "s3_express_delayed_cancellation",
        "s3_express_single_zone_header_stalls",
        "s3_express_single_zone_slow_bodies",
        "s3_express_header_stalls_page_admission",
    ] {
        let mut scenario = scenario_named(name);
        if !matches!(
            name,
            "s3_standard_internal_errors"
                | "s3_express_guarded_recovery"
                | "s3_express_delayed_cancellation"
        ) {
            scenario.duration_ms = 250;
            scenario.faults.iter_mut().for_each(|fault| {
                fault.start_ms = 0;
                fault.end_ms = 250;
            });
        }
        let report = simulate(scenario, 7, false, true).await;
        assert_eq!(report.completed, report.arrivals, "{name}: {report:?}");
        if name == "s3_standard_internal_errors" {
            assert_eq!(report.sdk_invocations, report.arrivals);
            assert_eq!(report.transport_attempts, report.arrivals * 2);
            assert_eq!(
                report.attempts_by_kind[&AttemptKind::SdkRetry].wins,
                report.arrivals
            );
            assert_eq!(report.overlapping_reads, 0);
        } else {
            assert_eq!(report.sdk_invocations, 0, "{name}");
        }
        if name == "s3_express_guarded_recovery" {
            assert!(
                report
                    .recoveries
                    .iter()
                    .any(|recovery| recovery.replica == 0 && recovery.successes >= 20)
            );
        }
        if name == "s3_express_delayed_cancellation" {
            let primary = &report.attempts_by_kind[&AttemptKind::Primary];
            assert_eq!(primary.cancelled_service_us, primary.service_us);
            assert_eq!(primary.post_read_service_us, report.post_read_service_us);
            assert!(primary.post_read_service_us >= 40_000);
            assert_eq!(report.attempts_by_kind[&AttemptKind::EarlyHedge].wins, 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn simulation_counts_overlap_even_when_no_copy_wins() {
    let mut scenario = scenario_named("s3_standard_cross_region_deadline");
    scenario.duration_ms = 1;
    scenario.download_timeout_ms = 100;
    scenario.faults[0].start_ms = 0;
    for (cancel, error) in [(None, "timeout"), (Some(50), "caller_cancelled")] {
        scenario.cancel_read_after_ms = cancel;
        let report = simulate(scenario.clone(), 7, false, true).await;
        let read = &report.reads.as_ref().unwrap()[0];
        assert_eq!(read.error.as_deref(), Some(error));
        assert_eq!(read.primary, Some(0));
        assert!(read.hedged);
        assert_eq!(report.overlapping_reads, 1);
        assert!(report.hedges.is_empty());
        let rescue = &report.attempts_by_kind[&AttemptKind::DeadlineRescue];
        assert_eq!((rescue.attempts, rescue.cancelled, rescue.wins), (1, 1, 0));
    }
    scenario.max_inflight_requests = 1;
    scenario.cancel_read_after_ms = Some(50);
    let queued = simulate(scenario, 7, false, false).await;
    assert_eq!(queued.transport_attempts, 1);
    assert_eq!(queued.overlapping_reads, 0);
}

#[tokio::test(start_paused = true)]
async fn simulation_distinguishes_winning_copies_and_retries() {
    use model::{Fault, FaultKind};

    for (fault, replicas, hedge_percent, winner) in [
        (FaultKind::HeaderStall, 1, 100, AttemptKind::EarlyHedge),
        (FaultKind::BodyError, 1, 0, AttemptKind::BodyRetry),
        (FaultKind::Missing, 2, 0, AttemptKind::Fallback),
    ] {
        let mut scenario = Scenario {
            name: "first_copy_fault".into(),
            duration_ms: 1,
            hedge_percent,
            faults: vec![Fault {
                kind: fault,
                start_ms: 0,
                end_ms: 1,
                clock_at_arrival: false,
                duration_ms: 20,
                ..Fault::default()
            }],
            ..Scenario::default()
        };
        scenario.replicas.truncate(replicas);
        let report = simulate(scenario, 7, false, false).await;
        assert_eq!(report.transport_attempts, 2, "{fault:?}");
        assert_eq!(report.attempts_by_kind[&winner].wins, 1);
        assert_eq!(
            report.overlapping_reads,
            usize::from(winner == AttemptKind::EarlyHedge)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn simulation_reads_finishing_at_their_tail_are_not_hedged() {
    let scenario = scenario_named("s3_express_healthy_page_admission");
    let report = simulate(scenario, 7, false, false).await;
    assert_eq!(report.completed, report.arrivals, "{report:?}");
    assert_eq!(report.overlapping_reads, 0, "{report:?}");
}

/// Check latency bounds for hedges that escape faults; allow at most 1% late unhedged reads.
async fn assert_stalls_are_rescued(
    scenario: Scenario,
    min_rescued: usize,
    bound_ms: impl Fn(&model::Scenario, usize) -> u64,
) -> Vec<Report> {
    let mut reports = Vec::new();
    for seed in [7, 42, 2026] {
        let late = |read: &Read| read.latency_us() > bound_ms(&scenario, read.body_bytes) * 1000;
        let report = simulate(scenario.clone(), seed, false, true).await;
        assert_eq!(report.completed, report.arrivals, "seed {seed}");
        let reads = report.reads.as_deref().unwrap();
        assert!(
            reads.iter().all(|read| read.latency_us() > 0),
            "seed {seed}"
        );
        let (rescued, unhedged): (Vec<_>, Vec<_>) = reads.iter().partition(|read| read.hedged);
        assert!(
            rescued.len() >= min_rescued,
            "seed {seed}: {}",
            rescued.len()
        );
        let late_rescues = rescued
            .iter()
            .filter(|read| {
                late(read)
                    && report
                        .transports
                        .iter()
                        .flatten()
                        .any(|transport| transport.read == read.id && transport.fault.is_none())
            })
            .map(|read| (read.body_bytes, read.latency_us()))
            .collect::<Vec<_>>();
        assert!(late_rescues.is_empty(), "seed {seed}: {late_rescues:?}");
        let late_unhedged = unhedged.iter().filter(|read| late(read)).count();
        assert!(
            late_unhedged * 100 <= report.arrivals,
            "seed {seed}: {late_unhedged}"
        );
        reports.push(report);
    }
    reports
}

/// Allow 1.5 nominal reads for the hedge delay plus one for the replacement. Where reads of
/// a size split between warm and cold objects, every read's hedge waits past the cold
/// ones, so each nominal read allows for a cold object.
fn hedged_read_ms(scenario: &Scenario, bytes: usize) -> u64 {
    let replica = &scenario.replicas[0];
    let cold_ms = replica
        .hot_cache
        .as_ref()
        .map_or(0, |cache| cache.cold_headers_ms);
    (replica.read_ms(bytes) + cold_ms) * 5 / 2 + 30
}

/// Allow at most 2% of healthy reads to overlap copies.
async fn assert_rarely_hedged(name: &str) {
    for seed in [7, 42, 2026] {
        let report = simulate(scenario_named(name), seed, false, false).await;
        assert_eq!(report.completed, report.arrivals, "{name} seed {seed}");
        assert!(
            report.overlapping_reads * 50 <= report.arrivals,
            "{name} seed {seed}: {} hedged",
            report.overlapping_reads
        );
    }
}

/// Stalls exceed 1% of reads, so uncapped p99 would delay hedges too long.
#[tokio::test(start_paused = true)]
async fn simulation_s3_shaped_stalls_are_hedged_at_size_aware_tails() {
    assert_stalls_are_rescued(scenario_named("s3_standard_stalls"), 10, hedged_read_ms).await;
}

/// Buffering the range requires a full-chunk latency bound even for small reads.
/// Startup uncertainty must not cause lasting preference for another zone.
#[tokio::test(start_paused = true)]
async fn simulation_stalled_buffered_reads_are_hedged_to_another_zone() {
    let mut scenario = scenario_named("buffered_stalls");
    let bound_ms = |scenario: &Scenario, _| scenario.replicas[0].read_ms(scenario.body_bytes) * 3;
    for report in assert_stalls_are_rescued(scenario.clone(), 5, bound_ms).await {
        assert!(!report.hedges.is_empty());
        assert!(
            report
                .hedges
                .keys()
                .all(|key| key.starts_with("first_byte/"))
        );
    }
    scenario.duration_ms = 120_000;
    for fault in &mut scenario.faults {
        fault.end_ms = scenario.duration_ms;
    }
    for report in assert_stalls_are_rescued(scenario, 5, bound_ms).await {
        let settled_reads: Vec<_> = report
            .reads
            .iter()
            .flatten()
            .filter(|read| read.arrival_us >= 60_000_000)
            .collect();
        let local_wins = settled_reads
            .iter()
            .filter(|read| read.winner == Some(0))
            .count();
        assert!(
            local_wins * 10 >= settled_reads.len() * 9,
            "{local_wins}/{}",
            settled_reads.len()
        );
    }
}

/// Exact-range sizes span three orders of magnitude. Size-aware estimates hedge stalls
/// without spending the hedge budget on healthy large reads.
#[tokio::test(start_paused = true)]
async fn simulation_exact_ranges_hedge_stalls_but_not_healthy_reads() {
    for profile in ["s3_standard", "s3_express", "buffered"] {
        assert_rarely_hedged(&format!("{profile}_exact_ranges_healthy")).await;
        assert_stalls_are_rescued(
            scenario_named(&format!("{profile}_exact_ranges_stalls")),
            5,
            hedged_read_ms,
        )
        .await;
    }
}

/// S3 Standard serves an object cold once it ages out of its cache, sooner the larger it
/// is, and a second copy of a cold read finishes no sooner than the first. Reads that are
/// merely cold must not spend the hedge budget, which stalls still need.
#[tokio::test(start_paused = true)]
async fn simulation_cold_objects_are_not_hedged_but_stalls_are() {
    assert_rarely_hedged("s3_standard_cold_objects").await;
    let scenario = scenario_named("s3_standard_cold_objects_stalls");
    assert_stalls_are_rescued(scenario, 5, hedged_read_ms).await;
}

/// At one read per second, a half-life still spans enough observations that healthy
/// reads rarely hedge.
#[tokio::test(start_paused = true)]
async fn simulation_sparse_reads_rarely_hedge() {
    assert_rarely_hedged("s3_express_sparse_reads").await;
}

#[tokio::test(start_paused = true)]
async fn simulation_reservations_survive_reordering_and_admission_wait() {
    for name in [
        "s3_standard_cross_region_deadline",
        "s3_standard_queued_long_read",
    ] {
        let scenario = scenario_named(name);
        let report = simulate(scenario, 7, false, true).await;
        assert_eq!(report.completed, report.arrivals, "{name}: {report:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn simulation_repeatability_and_cancellation() {
    let mut scenario = scenario_named("s3_express_independent_errors");
    scenario.duration_ms = 500;
    scenario.faults[0].start_ms = 0;
    let first = simulate(scenario.clone(), 42, false, true).await;
    let second = simulate(scenario, 42, false, true).await;
    assert_eq!(
        serde_json::to_value(first).unwrap(),
        serde_json::to_value(second).unwrap()
    );
    let recovery = scenario_named("s3_express_recovery_during_peer_outage");
    let recovery_report = simulate(recovery, 7, false, true).await;
    assert_eq!(
        recovery_report
            .recoveries
            .iter()
            .filter(|recovery| recovery.replica == 0)
            .count(),
        1
    );
    let scenario = scenario_named("s3_express_caller_cancellation");
    let report = simulate(scenario, 7, false, true).await;
    assert_eq!(
        report.errors.get("caller_cancelled"),
        Some(&report.arrivals)
    );
    assert!(report.cancelled_transports >= report.arrivals);
}

#[tokio::test(start_paused = true)]
async fn simulation_rescue_preserves_availability_and_work_under_overload() {
    for (name, completed, attempts) in [
        ("buffered_overload", 1807, 3100),
        ("s3_express_overload_sdk_retries", 1808, 3620),
    ] {
        let scenario = scenario_named(name);
        let report = simulate(scenario, 7, false, false).await;
        assert!(report.completed >= completed, "{name}: {report:?}");
        assert!(report.transport_attempts <= attempts, "{name}: {report:?}");
        assert!(report.service_us <= 24_000_000, "{name}: {report:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn simulation_admission_handles_blips_stuck_slots_and_mixed_sizes() {
    // Repeated blips on both exact 16 MiB and unsized 15 MiB-in-16 MiB page reads recover
    // cleanly without post-blip poisoning.
    for body_bytes in [16 * 1024 * 1024, 15 * 1024 * 1024] {
        let mut scenario = scenario_named("s3_standard_admission_blip_load78");
        scenario.body_bytes = body_bytes;
        scenario.duration_ms = 6_000;
        let report = simulate(scenario, 7, false, true).await;
        assert!(report.completed >= 1200, "body={body_bytes}: {report:?}");
        assert!(
            report.late_admission_timeouts <= 10,
            "body={body_bytes}: too many late timeouts {}",
            report.late_admission_timeouts
        );
        let post_blip_failures = report
            .reads
            .as_deref()
            .unwrap()
            .iter()
            .filter(|read| read.arrival_us >= 4_500_000 && read.error.is_some())
            .count();
        assert_eq!(
            post_blip_failures, 0,
            "body={body_bytes}: post-blip poisoning detected"
        );
    }

    // Per-replica partial stuck slots (75% stuck on r0) spill promptly to healthy peers.
    let mut stuck = scenario_named("s3_standard_replica_limits_stuck_75pct");
    stuck.duration_ms = 4_000;
    let stuck_report = simulate(stuck, 7, false, false).await;
    assert_eq!(stuck_report.completed, stuck_report.arrivals);
    assert!(stuck_report.wins_by_replica[1] > 0);
    assert!(
        stuck_report.success_latency.p99_us <= 120_000,
        "p99={}",
        stuck_report.success_latency.p99_us
    );

    // Mixed-size byte-capped saturation completes steadily without excessive late timeouts.
    let mut mixed = scenario_named("s3_standard_admission_mixed_32mib");
    mixed.duration_ms = 5_000;
    let mixed_report = simulate(mixed, 7, false, false).await;
    assert!(mixed_report.completed >= 140, "{mixed_report:?}");
    assert!(
        mixed_report.late_admission_timeouts <= 40,
        "late={}",
        mixed_report.late_admission_timeouts
    );
}

#[tokio::test(start_paused = true)]
async fn simulation_admission_covers_bimodal_slowdown_final_blip_cancels_priority_and_poisson() {
    // Bimodal warm/cold S3 Standard under ReplicaLimits saturation completes with zero sheds.
    let mut bimodal = scenario_named("s3_standard_cold_objects_replica_limits");
    bimodal.duration_ms = 3_000;
    let bimodal_report = simulate(bimodal, 7, false, false).await;
    assert_eq!(bimodal_report.completed, bimodal_report.arrivals);
    assert_eq!(bimodal_report.instant_sheds, 0);

    // Sustained uniform slowdown (30 ms -> 250 ms -> 30 ms) sheds excess and recovers cleanly.
    let slowdown = scenario_named("s3_standard_admission_uniform_slowdown");
    let slowdown_report = simulate(slowdown, 7, false, false).await;
    assert!(slowdown_report.instant_sheds >= 150, "{slowdown_report:?}");
    assert!(
        slowdown_report.outside_fault_window_failures <= 10,
        "post-slowdown failures={}",
        slowdown_report.outside_fault_window_failures
    );

    // Final-replica blip across all replicas uses blip-first HardShed (0 false 503s).
    let mut all_blip = scenario_named("s3_standard_replica_limits_all_blip");
    all_blip.duration_ms = 5_000;
    let all_blip_report = simulate(all_blip, 7, false, false).await;
    assert_eq!(all_blip_report.completed, all_blip_report.arrivals);
    assert_eq!(all_blip_report.instant_sheds, 0);
    assert_eq!(all_blip_report.late_admission_timeouts, 0);

    // Partial caller-cancellation storm does not collapse wait prediction (Bug #286).
    let mut cancel_global = scenario_named("s3_standard_admission_cancel_storm");
    cancel_global.duration_ms = 3_000;
    let cancel_report = simulate(cancel_global, 7, false, false).await;
    assert_eq!(
        cancel_report.late_admission_timeouts, 0,
        "{cancel_report:?}"
    );
    assert!(cancel_report.instant_sheds > 100);

    let mut cancel_replica = scenario_named("s3_standard_replica_limits_cancel_storm");
    cancel_replica.duration_ms = 3_000;
    let cancel_replica_report = simulate(cancel_replica, 7, false, false).await;
    assert!(cancel_replica_report.wins_by_replica[1] > 0);
    assert_eq!(cancel_replica_report.late_admission_timeouts, 0);

    let mut dual = scenario_named("s3_standard_admission_dual_priority");
    dual.duration_ms = 3_000;
    let dual_report = simulate(dual, 7, false, false).await;
    let high = &dual_report.by_priority["high"];
    let normal = &dual_report.by_priority["normal"];
    assert_eq!(high.completed, high.arrivals, "{dual_report:?}");
    assert_eq!(high.instant_sheds, 0);
    assert!(normal.instant_sheds > 0);

    // Non-periodic Poisson bursty arrivals under ReplicaLimits complete cleanly.
    let mut poisson = scenario_named("s3_standard_replica_limits_poisson_bursts");
    poisson.duration_ms = 3_000;
    let poisson_report = simulate(poisson, 7, false, false).await;
    assert_eq!(poisson_report.completed, poisson_report.arrivals);
    assert!(
        poisson_report.success_latency.p99_us <= 150_000,
        "p99={}",
        poisson_report.success_latency.p99_us
    );
}

#[tokio::test(start_paused = true)]
async fn simulation_classifies_poisson_instant_sheds_without_timer_rounding() {
    let mut immediate = scenario_named("s3_standard_replica_limits_poisson_bursts");
    immediate.duration_ms = 500;
    immediate.interval_ms = 50;
    immediate.warmup_per_replica = 10;
    immediate.replica_max_requests = None;
    immediate.replica_max_bytes = None;
    immediate.max_inflight_requests = 64;
    let imm_report = simulate(immediate, 7, false, false).await;
    assert_eq!(imm_report.completed, imm_report.arrivals);
    assert_eq!(
        imm_report.admission_wait.max_us, 0,
        "immediately admitted Poisson reads must not leak timer rounding into admission_wait"
    );

    let mut shed = scenario_named("s3_standard_replica_limits_poisson_bursts");
    shed.duration_ms = 500;
    shed.interval_ms = 5;
    shed.warmup_per_replica = 10;
    shed.replica_max_requests = None;
    shed.replica_max_bytes = None;
    shed.max_inflight_requests = 1;
    shed.download_timeout_ms = 80;
    shed.replica_timeout_ms = 50;
    let shed_report = simulate(shed, 7, false, false).await;
    assert!(
        shed_report.instant_sheds > 0,
        "sub-millisecond Poisson rejections must classify as instant_sheds, got sheds={} late={}",
        shed_report.instant_sheds,
        shed_report.late_admission_timeouts
    );
}

#[tokio::test(start_paused = true)]
async fn simulation_records_retry_global_then_global_shed_as_queued_timeout() {
    let global = super::admission::DownloadAdmission::new(DownloadLimits {
        max_inflight_requests: 3,
        high_priority_reserve_percent: 0,
        ..DownloadLimits::default()
    });
    let ra = super::admission::ReplicaAdmission::new(
        super::ReplicaLimits {
            max_inflight_requests: Some(1),
            ..super::ReplicaLimits::default()
        },
        Some(Arc::clone(&global)),
    );
    let r0 = ReplicaName::new("r0").unwrap();
    let replica_timing = Some(super::admission::PermitTiming {
        expected_hold: Duration::from_millis(100),
        overdue_after: Duration::from_secs(2),
    });
    let slow_global = Some(super::admission::PermitTiming {
        expected_hold: Duration::from_secs(3),
        overdue_after: Duration::from_secs(10),
    });
    // Fill r0 (1 slot) while global still has headroom so `bounce` queues on r0 first.
    let r_hold = super::admission::try_acquire_copy(
        &global,
        Priority::Normal,
        Some(&ra),
        &r0,
        10,
        replica_timing,
    )
    .into_permit()
    .unwrap();
    let (res, queued_timeout) = QUEUED_ADMISSION_TIMEOUT
        .scope(AtomicBool::new(false), async {
            let now = Instant::now();
            let mut bounce = std::pin::pin!(super::admission::acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &r0,
                10,
                now + Duration::from_millis(500),
                Duration::from_millis(200),
                replica_timing,
                false,
            ));
            assert!(futures::poll!(bounce.as_mut()).is_pending());

            // Now saturate global with slow 3 s holds and queue a High waiter ahead of Normal
            // `bounce`. Releasing r_hold wakes High g_steal (keeping global full at 3 s/3 = 1 s
            // predicted wait) and sends RetryGlobal to `bounce`, which then immediately sheds on
            // global HardShed (1 s >= 500 ms).
            let g_fill_1 = global
                .try_acquire_with_timing(Priority::Normal, 10, slow_global)
                .unwrap();
            let g_fill_2 = global
                .try_acquire_with_timing(Priority::Normal, 10, slow_global)
                .unwrap();
            let mut g_steal = std::pin::pin!(global.acquire_with_timing(
                Priority::High,
                10,
                now + Duration::from_secs(5),
                None,
                slow_global,
                super::admission::WaitPolicy::HardShed,
            ));
            assert!(futures::poll!(g_steal.as_mut()).is_pending());

            drop(r_hold);
            let stolen = g_steal.await.unwrap();
            let res = bounce.await;
            drop((stolen, g_fill_1, g_fill_2));
            let flag = QUEUED_ADMISSION_TIMEOUT.with(|f| f.load(Ordering::Relaxed));
            (res, flag)
        })
        .await;
    assert!(matches!(
        res,
        Err(super::admission::AcquireError::Download(
            super::DownloadError::AdmissionTimeout
        ))
    ));
    assert!(
        queued_timeout,
        "RetryGlobal bounce followed by global shed must record queued_admission_timeout"
    );
}

#[tokio::test(start_paused = true)]
async fn simulation_replica_locality_margin_eliminates_low_latency_drift_while_preserving_failover()
{
    let base = Scenario {
        name: "low_latency_local_preference".to_owned(),
        delivery: model::Delivery::Buffered,
        duration_ms: 4_000,
        interval_ms: 20,
        burst: 2,
        warmup_per_replica: 16,
        body_bytes: 128 * 1024,
        jitter_percent: 20,
        replicas: vec![
            model::Replica {
                headers_ms: 2,
                ..model::Replica::default()
            },
            model::Replica {
                headers_ms: 1,
                ..model::Replica::default()
            },
        ],
        replica_timeout_ms: 250,
        download_timeout_ms: 2_000,
        hedge_percent: 0,
        ..Scenario::default()
    };

    // Without a locality floor (0 ms), 1 ms peer (1.5 ms adjusted) displaces 2 ms healthy local.
    let without_margin = simulate(
        Scenario {
            replica_locality_margin_ms: 0,
            ..base.clone()
        },
        7,
        false,
        false,
    )
    .await;
    assert_eq!(without_margin.completed, without_margin.arrivals);
    assert!(
        without_margin.primary_by_replica[1] > without_margin.arrivals / 2,
        "expected cross-AZ drift without locality margin: {without_margin:?}"
    );

    // With the default 3 ms locality margin, healthy reads stay 100% local on replica-0.
    let healthy_report = simulate(base.clone(), 7, false, false).await;
    assert_eq!(healthy_report.completed, healthy_report.arrivals);
    assert_eq!(
        healthy_report.primary_by_replica[0],
        healthy_report.arrivals
    );
    assert_eq!(healthy_report.wins_by_replica[1], 0);

    // A genuine slowdown on replica-0 (> peer + margin) still shifts primary reads to replica-1.
    let degraded = Scenario {
        replica_locality_margin_ms: 10,
        faults: vec![model::Fault {
            start_ms: 1_000,
            end_ms: 3_500,
            replicas: vec![0],
            kind: model::FaultKind::Slow,
            probability_ppm: 1_000_000,
            duration_ms: 25,
            ..model::Fault::default()
        }],
        ..base
    };
    let degraded_report = simulate(degraded, 7, false, false).await;
    assert_eq!(degraded_report.completed, degraded_report.arrivals);
    assert!(
        degraded_report.wins_by_replica[1] > 100,
        "expected failover to replica-1 during genuine local slowdown: {degraded_report:?}"
    );
}

#[test]
fn simulation_scenarios_are_valid() {
    let scenarios = model::scenarios();
    assert!(!scenarios.is_empty());
    for scenario in scenarios {
        scenario
            .validate()
            .unwrap_or_else(|err| panic!("invalid scenario {}: {err}", scenario.name));
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "explicit simulation campaign; see docs/simulation/README.md"]
async fn campaign() -> eyre::Result<()> {
    let seeds = std::env::var("CACHEY_SIM_SEEDS").unwrap_or_else(|_| "7,42,2026".to_owned());
    let filter = std::env::var("CACHEY_SIM_SCENARIOS").ok();
    let rates = std::env::var("CACHEY_SIM_RATE_MULTIPLIERS").unwrap_or_else(|_| "1".to_owned());
    let native = std::env::var("CACHEY_SIM_NATIVE_RESERVOIR").is_ok_and(|value| value == "1");
    let trace = std::env::var("CACHEY_SIM_TRACE").is_ok_and(|value| value == "1");
    let mut reports = vec![];
    for scenario in model::campaign_scenarios()? {
        if filter
            .as_ref()
            .is_some_and(|filter| !filter.split(',').any(|name| name == scenario.name))
        {
            continue;
        }
        for rate in rates.split(',').map(|value| {
            value
                .parse::<u64>()
                .expect("integer arrival rate multiplier")
        }) {
            for seed in seeds
                .split(',')
                .map(|value| value.parse().expect("integer seed"))
            {
                let mut scenario = scenario.clone();
                scenario.interval_ms = scenario
                    .interval_ms
                    .checked_div(rate)
                    .filter(|value| *value > 0)
                    .expect("rate must preserve millisecond interval");
                if let Ok(limit) = std::env::var("CACHEY_SIM_REQUEST_LIMIT") {
                    scenario.max_inflight_requests = limit.parse().expect("request limit");
                }
                scenario
                    .validate()
                    .wrap_err_with(|| format!("invalid scenario {}", scenario.name))?;
                let report = simulate(scenario, seed, native, trace).await;
                eprintln!(
                    "{} seed={seed}: {}/{} complete ({} shed, {} late_to, {} outside_fault_fail), {} wire attempts, {} us work",
                    report.scenario.name,
                    report.completed,
                    report.arrivals,
                    report.instant_sheds,
                    report.late_admission_timeouts,
                    report.outside_fault_window_failures,
                    report.transport_attempts,
                    report.service_us
                );
                reports.push(report);
            }
        }
    }
    assert!(!reports.is_empty(), "scenario filter matched nothing");
    let output =
        std::env::var("CACHEY_SIM_OUTPUT").expect("set CACHEY_SIM_OUTPUT to a report path");
    let revision = std::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .expect("git revision");
    let dirty = std::process::Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .expect("git status");
    let envelope = serde_json::json!({ "schema": 1, "git_revision": String::from_utf8(revision.stdout).unwrap().trim(),
        "working_tree_dirty": !dirty.stdout.is_empty(), "sdk_backoff": "real S3 client with static exponential backoff for sdk_attempts > 1",
        "clock": "paused Tokio, millisecond timers, current-thread scheduler", "reports": reports });
    std::fs::write(output, serde_json::to_vec_pretty(&envelope).unwrap())
        .expect("write campaign report");
    Ok(())
}
