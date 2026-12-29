use std::{
    collections::BTreeSet,
    future::Future,
    pin::pin,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use cachey::{
    common::{
        PAGE_SIZE,
        headers::{C0_BACKEND, C0_REPLICA},
    },
    service::Checksum,
};
use cachey_client::{
    CacheyClient, ClientConfig, ClientError, Endpoint, Endpoints, FetchHints, LoadBounds, Priority,
    Profile, Timeouts, TlsMode,
};
use crc_turbo::{CrcAlgorithm, checksum as crc_checksum};
use http::{Method, Request, Version, header::RANGE};
use http_body_util::{BodyExt as _, Empty};
use rand::{RngExt as _, SeedableRng as _, rngs::StdRng};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::{
    CLIENT_NAMES, CatalogEntry, ChaosClientSummary, ClusterState, HOLD_PAGE_OBJECT, NemesisStatus,
    POD_NAMES, POD_PORT, PodKeySets, REPLICAS, ReplicaFault, Xxh3Digest, all_endpoints,
    build_client, build_client_with_config, default_sim_load_bounds, deterministic_bytes,
    diff_single_pod, pod_endpoint, raw_h2_request, spill_pool_config, try_hold_normal_response,
    wait_for_boot, wait_for_stats_polls, wait_until_response_memory_clear,
};

pub const DEFAULT_CHAOS_ROUNDS: usize = 16;
pub const CHAOS_WORKERS: usize = 4;

pub async fn phase3_coalescing_hedging_and_pool(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    fast: &Profile,
) {
    verify_singleflight_coalescing_and_cancellation(state, client).await;
    let (skew_peer_reads, hedge_wins, rec_r0_completions) =
        verify_latency_skew_hedging(state, bulk).await;
    verify_download_admission_priority_reserve(state, bulk, fast).await;
    let (spill_conns, post_evict) = verify_pool_pack_spill_and_idle_eviction(state, bulk).await;

    state.log(format!(
        "phase3_core: ok t={}ms skew_peers={skew_peer_reads} hedge_wins={hedge_wins} rec_r0={rec_r0_completions} spill_conns={spill_conns} post_evict={post_evict}",
        turmoil::elapsed().as_millis(),
    ));
}

async fn verify_singleflight_coalescing_and_cancellation(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
) {
    let single_replica = Profile::new("bulk", ["r0"])
        .expect("single-replica profile")
        .with_backend("bulk")
        .expect("bulk backend")
        .with_priority(Priority::Normal);

    // 12 concurrent fetches for a cold key coalesce onto a single backend read.
    let expected = state.objects["coalesce-ok"].clone();
    let digest = xxh3_64(&expected);
    state.set_object_delay_ms("coalesce-ok", 120);
    let mut tasks = JoinSet::new();
    for _ in 0..12 {
        let client = Arc::clone(client);
        let profile = single_replica.clone();
        let expected = expected.clone();
        tasks.spawn(async move {
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "coalesce-ok",
                    0..expected.len() as u64,
                    &digest,
                    FetchHints::default(),
                )
                .await
                .expect("coalesced fetch");
            assert_eq!(got, expected);
        });
    }
    while let Some(res) = tasks.join_next().await {
        res.expect("coalesce worker");
    }
    assert_eq!(
        state.object_read_count("coalesce-ok"),
        1,
        "12 concurrent fetches for same cold key must coalesce to 1 backend read"
    );

    // Leader disconnects mid-fill while 6 coalesced waiters remain on cachey-0.
    let cancel_expected = state.objects["coalesce-cancel"].clone();
    let cancel_digest = xxh3_64(&cancel_expected);
    state.set_object_delay_ms("coalesce-cancel", 240);
    let (_tx, pod0_rx) = watch::channel(Arc::new(Endpoints::new([pod_endpoint(0)])));
    let pod0_client = Arc::new(build_client(pod0_rx, default_sim_load_bounds()));

    let leader_req = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{}:{POD_PORT}/fetch/bulk/coalesce-cancel",
            POD_NAMES[0]
        ))
        .header(RANGE, format!("bytes=0-{}", cancel_expected.len() - 1))
        .header(&C0_BACKEND, "bulk")
        .header(&C0_REPLICA, "r0")
        .body(Empty::new())
        .expect("leader request");
    let leader_task = tokio::spawn(async move {
        let _ = raw_h2_request(0, leader_req, None).await;
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    let mut waiters = JoinSet::new();
    for _ in 0..6 {
        let pod0_client = Arc::clone(&pod0_client);
        let profile = single_replica.clone();
        let cancel_expected = cancel_expected.clone();
        waiters.spawn(async move {
            let got = pod0_client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "coalesce-cancel",
                    0..cancel_expected.len() as u64,
                    &cancel_digest,
                    FetchHints::default(),
                )
                .await
                .expect("coalesced waiter after leader cancel");
            assert_eq!(got, cancel_expected);
        });
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    leader_task.abort();
    while let Some(res) = waiters.join_next().await {
        res.expect("waiter task");
    }
    assert_eq!(
        state.object_read_count("coalesce-cancel"),
        1,
        "leader cancellation must not restart or drop the shared fill"
    );

    verify_coalesced_conflict_no_poison(state, &pod0_client, &single_replica).await;

    state.clear_object_delays();
    drop(pod0_client);
}

async fn verify_coalesced_conflict_no_poison(
    state: &ClusterState,
    pod0_client: &Arc<CacheyClient>,
    bulk: &Profile,
) {
    let conflict_data = state.objects["coalesce-conflict"].clone();
    let good_crc = crc_checksum(CrcAlgorithm::Crc64Nvme, &conflict_data);
    state.set_object_delay_ms("coalesce-conflict", 120);
    let mut bad_tasks = JoinSet::new();
    for _ in 0..6 {
        let pod0_client = Arc::clone(pod0_client);
        let bulk = bulk.clone();
        let len = conflict_data.len() as u64;
        bad_tasks.spawn(async move {
            let err = pod0_client
                .fetch(
                    &bulk,
                    "coalesce-conflict",
                    0..len,
                    FetchHints {
                        object_size: Some(len),
                        checksum: Some(Checksum::Crc64Nvme(good_crc ^ 1)),
                        exact: false,
                    },
                )
                .await
                .expect_err("wrong checksum must conflict");
            assert!(matches!(err, ClientError::Conflict), "{err:?}");
        });
    }
    while let Some(res) = bad_tasks.join_next().await {
        res.expect("conflict task");
    }
    assert_eq!(state.object_read_count("coalesce-conflict"), 1);

    let got_valid = pod0_client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            "coalesce-conflict",
            0..conflict_data.len() as u64,
            &xxh3_64(&conflict_data),
            FetchHints {
                object_size: Some(conflict_data.len() as u64),
                checksum: Some(Checksum::Crc64Nvme(good_crc)),
                exact: false,
            },
        )
        .await
        .expect("valid checksum after coalesced conflict must succeed");
    assert_eq!(got_valid, conflict_data);
}

async fn verify_latency_skew_hedging(state: &ClusterState, bulk: &Profile) -> (u64, u64, u64) {
    let (_tx, pod0_rx) = watch::channel(Arc::new(Endpoints::new([pod_endpoint(0)])));
    let pod0_client = build_client(pod0_rx, default_sim_load_bounds());

    // Slow down r0 (below replica_timeout=600ms) while r1/r2 stay fast (4ms).
    state.set_replica_fault(0, ReplicaFault::Healthy { latency_ms: 280 });
    state.set_replica_fault(1, ReplicaFault::Healthy { latency_ms: 4 });
    state.set_replica_fault(2, ReplicaFault::Healthy { latency_ms: 4 });

    let before = state.pod_replica_reads_by_replica(0);
    let hedges_before = state.pod_hedge_reads_total(0);
    let overlapped_before = state.pod_overlapped_hedges(0);
    let hedge_wins_before = state.pod_hedge_completions_total(0);
    for idx in 0..18 {
        let key = format!("skew-{idx:02}");
        let expected = deterministic_bytes(xxh3_64(key.as_bytes()), 8 * 1024, 0x55aa);
        let got = pod0_client
            .fetch_verified::<_, Xxh3Digest>(
                bulk,
                &key,
                0..expected.len() as u64,
                &xxh3_64(&expected),
                FetchHints::default(),
            )
            .await
            .expect("latency-skew fetch");
        assert_eq!(got, expected);
    }
    let after_skew = state.pod_replica_reads_by_replica(0);
    let peer_reads = (after_skew[1] - before[1]) + (after_skew[2] - before[2]);
    let hedge_reads = state.pod_hedge_reads_total(0) - hedges_before;
    let overlapped_hedges = state.pod_overlapped_hedges(0) - overlapped_before;
    let hedge_wins = state.pod_hedge_completions_total(0) - hedge_wins_before;
    assert!(
        peer_reads >= 8,
        "latency skew on r0 must shift/hedge reads to fast peers r1/r2 (deltas={:?})",
        [
            after_skew[0] - before[0],
            after_skew[1] - before[1],
            after_skew[2] - before[2],
        ]
    );
    assert!(
        hedge_reads > 0 && overlapped_hedges > 0 && hedge_wins > 0,
        "latency skew must fire overlapping hedges that win (hedges={hedge_reads}, overlapped={overlapped_hedges}, wins={hedge_wins})"
    );

    let rec_r0 = verify_replica_failure_recovery(state, &pod0_client, bulk).await;
    drop(pod0_client);
    (peer_reads, hedge_wins, rec_r0)
}

async fn verify_replica_failure_recovery(
    state: &ClusterState,
    pod0_client: &CacheyClient,
    bulk: &Profile,
) -> u64 {
    // Force explicit failures on r0 so it enters the 24..36s failure recovery backoff.
    let only_r0 = Profile::new("bulk", ["r0"])
        .expect("r0-only profile")
        .with_backend("bulk")
        .expect("bulk backend")
        .with_priority(Priority::Normal);
    state.set_replica_fault(0, ReplicaFault::Overloaded);
    state.set_replica_fault(1, ReplicaFault::Healthy { latency_ms: 4 });
    state.set_replica_fault(2, ReplicaFault::Healthy { latency_ms: 4 });
    for idx in 0..2 {
        let key = format!("skew-fail-{idx:02}");
        let res = pod0_client
            .fetch(&only_r0, &key, 0..1024, FetchHints::default())
            .await;
        assert!(res.is_err(), "overloaded r0-only fetch must fail");
    }

    // Restore r0, verify it is still held back before the 24..36s recovery delay elapses.
    state.reset_replica_faults();
    let r0_before_backoff = state.pod_replica_completions_for(0, 0);
    for idx in 0..4 {
        let key = format!("skew-backoff-{idx:02}");
        let expected = deterministic_bytes(xxh3_64(key.as_bytes()), 8 * 1024, 0x55aa);
        let got = pod0_client
            .fetch_verified::<_, Xxh3Digest>(
                bulk,
                &key,
                0..expected.len() as u64,
                &xxh3_64(&expected),
                FetchHints::default(),
            )
            .await
            .expect("backoff fetch served by peers");
        assert_eq!(got, expected);
    }
    assert_eq!(
        state.pod_replica_completions_for(0, 0),
        r0_before_backoff,
        "failed r0 must remain in backoff before the 24..36s recovery delay elapses"
    );

    // Advance past the 24..36s recovery delay and verify r0 actually completes reads again.
    tokio::time::sleep(Duration::from_secs(40)).await;
    let r0_completed_before = state.pod_replica_completions_for(0, 0);
    for idx in 0..12 {
        let key = format!("skew-rec-{idx:02}");
        let expected = deterministic_bytes(xxh3_64(key.as_bytes()), 8 * 1024, 0x55aa);
        let got = pod0_client
            .fetch_verified::<_, Xxh3Digest>(
                bulk,
                &key,
                0..expected.len() as u64,
                &xxh3_64(&expected),
                FetchHints::default(),
            )
            .await
            .expect("post-recovery fetch");
        assert_eq!(got, expected);
    }
    let rec_r0 = state.pod_replica_completions_for(0, 0) - r0_completed_before;
    assert!(
        rec_r0 > 0,
        "restored r0 must probe and complete reads after the 24..36s recovery delay"
    );
    rec_r0
}

async fn verify_download_admission_priority_reserve(
    state: &ClusterState,
    bulk: &Profile,
    fast: &Profile,
) {
    let gate = Arc::new(Notify::new());
    state.download_gate_entered.store(0, Ordering::Release);
    *state.download_gate.lock() = Some(Arc::clone(&gate));

    // Park 2 unsized Normal downloads on cachey-0 (2 * PAGE_SIZE = 100% of normal_max_bytes).
    let mut parked = JoinSet::new();
    for idx in 0..2 {
        parked.spawn(async move {
            let req = Request::builder()
                .method(Method::GET)
                .version(Version::HTTP_2)
                .uri(format!(
                    "http://{}:{POD_PORT}/fetch/bulk/dl-hold-{idx}",
                    POD_NAMES[0]
                ))
                .header(RANGE, "bytes=0-1023")
                .header(&C0_BACKEND, "bulk")
                .header(&C0_REPLICA, "r0")
                .body(Empty::new())
                .expect("dl-hold request");
            let (resp, driver) = raw_h2_request(0, req, None).await;
            let _ = resp.into_body().collect().await;
            driver.abort();
        });
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while state.download_gate_entered.load(Ordering::Acquire) < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "parked normal downloads did not reach SimBackend"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // While Normal download memory is 100% full, a cold Priority::High fill still completes
    // promptly using the reserved high-priority download partition.
    let (_tx, pod0_rx) = watch::channel(Arc::new(Endpoints::new([pod_endpoint(0)])));
    let pod0_client = build_client(pod0_rx, default_sim_load_bounds());
    let fast_expected = state.objects["dl-fast-ok"].clone();
    let start = turmoil::elapsed();
    let got_fast = pod0_client
        .fetch_verified::<_, Xxh3Digest>(
            fast,
            "dl-fast-ok",
            0..fast_expected.len() as u64,
            &xxh3_64(&fast_expected),
            FetchHints::default(),
        )
        .await
        .expect("high-priority fill must use reserved download memory");
    assert_eq!(got_fast, fast_expected);
    assert!(
        turmoil::elapsed().saturating_sub(start) < Duration::from_millis(200),
        "high-priority fill must not queue behind saturated normal download admission"
    );

    // A 3rd unsized Normal download cannot enter while normal download memory is full.
    let short_bulk = Profile::new("bulk", REPLICAS)
        .expect("bulk profile")
        .with_backend("bulk")
        .expect("bulk backend")
        .with_fetch_timeout(Duration::from_millis(180))
        .expect("short fetch timeout");
    let blocked = pod0_client
        .fetch(&short_bulk, "dl-hold-2", 0..1024, FetchHints::default())
        .await;
    assert!(
        blocked.is_err(),
        "3rd unsized normal download must be blocked while normal download budget is saturated"
    );
    assert_eq!(
        state.download_gate_entered.load(Ordering::Acquire),
        2,
        "only the first two downloads may enter the backend gate"
    );
    assert_eq!(
        state.object_read_count("dl-hold-2"),
        0,
        "3rd unsized normal download must be blocked by download admission before reaching backend"
    );

    *state.download_gate.lock() = None;
    gate.notify_waiters();
    while let Some(res) = parked.join_next().await {
        res.expect("parked download task");
    }

    let expected_third = deterministic_bytes(xxh3_64(b"dl-hold-2"), 8 * 1024, 0x55aa);
    let got_third = pod0_client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            "dl-hold-2",
            0..expected_third.len() as u64,
            &xxh3_64(&expected_third),
            FetchHints::default(),
        )
        .await
        .expect("3rd normal download must succeed once parked downloads release");
    assert_eq!(got_third, expected_third);
    assert!(
        state.object_read_count("dl-hold-2") >= 1,
        "3rd normal download must execute against backend after admission clears"
    );
    drop(pod0_client);
}

async fn verify_pool_pack_spill_and_idle_eviction(
    state: &ClusterState,
    bulk: &Profile,
) -> (usize, usize) {
    let (_tx, pod0_rx) = watch::channel(Arc::new(Endpoints::new([pod_endpoint(0)])));
    let spill_client = Arc::new(build_client_with_config(
        pod0_rx,
        ClientConfig {
            tls: TlsMode::Plaintext,
            timeouts: Timeouts {
                connect: Duration::from_millis(250),
                fetch: Duration::from_millis(1200),
                stats: Duration::from_millis(250),
            },
            normal_pool: spill_pool_config(),
            idle_conn_timeout: Duration::from_secs(4),
            load_bounds: LoadBounds {
                network_bps: None,
                normal_response_memory_utilization: 0.80,
                high_response_memory_utilization: 0.95,
                stats_freshness: Duration::from_secs(10),
                stats_poll_interval: Duration::from_secs(2),
            },
            ..ClientConfig::default()
        },
    ));

    tokio::time::sleep(Duration::from_millis(2200)).await;
    let warm_entry = &state.catalog[0];
    let warm_path = format!("/fetch/bulk/{}", warm_entry.key);
    let warm_got = spill_client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &warm_entry.key,
            0..warm_entry.data.len() as u64,
            &xxh3_64(&warm_entry.data),
            FetchHints::default(),
        )
        .await
        .expect("warm slot 0");
    assert_eq!(warm_got, warm_entry.data);
    let warm_conn_id = *state
        .conn_ids_for_path(0, &warm_path)
        .last()
        .expect("warm slot connection ID recorded");

    for idx in 0..5 {
        state.set_object_delay_ms(format!("spill-{idx}"), 400);
    }

    // Wave 1 saturates warm slot 0 (>= spill_streams=2) and triggers speculative dial of slot 1.
    let mut burst = JoinSet::new();
    for idx in 0..3 {
        spawn_spill_fetch(&mut burst, &spill_client, bulk, idx);
    }

    // Once slot 1 finishes handshaking while wave 1 is still in flight on slot 0, wave 2 must
    // route its traffic onto the newly spilled connection.
    tokio::time::sleep(Duration::from_millis(80)).await;
    for idx in 3..5 {
        spawn_spill_fetch(&mut burst, &spill_client, bulk, idx);
    }

    while let Some(res) = burst.join_next().await {
        res.expect("spill burst task");
    }
    state.clear_object_delays();

    let mut burst_conn_ids = BTreeSet::new();
    for idx in 0..5 {
        for id in state.conn_ids_for_path(0, &format!("/fetch/bulk/spill-{idx}")) {
            burst_conn_ids.insert(id);
        }
    }
    assert!(
        burst_conn_ids.len() >= 2 && burst_conn_ids.iter().any(|&id| id != warm_conn_id),
        "burst past spill_streams=2 must carry traffic on at least one spilled connection (warm={warm_conn_id}, burst={burst_conn_ids:?})"
    );

    // Wait past idle_conn_timeout (4s) + monitor sweep (2s); all idle normal connections evict.
    tokio::time::sleep(Duration::from_secs(7)).await;
    let active_after = state.active_conn_ids(0);
    assert!(
        !active_after.contains(&warm_conn_id)
            && burst_conn_ids.iter().all(|id| !active_after.contains(id)),
        "evict_idle must reap all normal connections used in warm+burst (warm={warm_conn_id}, burst={burst_conn_ids:?}, still_active={active_after:?})"
    );

    let spill_conns = burst_conn_ids.len();
    let post_evict = active_after.len();
    drop(spill_client);
    tokio::time::sleep(Duration::from_millis(100)).await;
    (spill_conns, post_evict)
}

fn spawn_spill_fetch(
    burst: &mut JoinSet<()>,
    spill_client: &Arc<CacheyClient>,
    bulk: &Profile,
    idx: usize,
) {
    let spill_client = Arc::clone(spill_client);
    let bulk = bulk.clone();
    burst.spawn(async move {
        let key = format!("spill-{idx}");
        let expected = deterministic_bytes(xxh3_64(key.as_bytes()), 8 * 1024, 0x55aa);
        let got = spill_client
            .fetch_verified::<_, Xxh3Digest>(
                &bulk,
                &key,
                0..expected.len() as u64,
                &xxh3_64(&expected),
                FetchHints::default(),
            )
            .await
            .expect("spill burst fetch");
        assert_eq!(got, expected);
    });
}

pub async fn phase4_partitions_holds_drain_and_bounce(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    endpoints_tx: &watch::Sender<Arc<Endpoints>>,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
) {
    let (part_peer, hold_peer) = verify_partitions_and_holds(state, client, bulk, keys).await;
    verify_oneway_partition_and_reverse_blackhole(state, client, bulk, keys).await;
    verify_graceful_goaway_drain(state, client, bulk, &keys.bulk[0]).await;
    verify_endpoint_churn_and_bounce(state, client, endpoints_tx, bulk, fast, keys).await;

    state.log(format!(
        "phase4: ok t={}ms part_peer={} hold_peer={} cachey0_boots={}",
        turmoil::elapsed().as_millis(),
        POD_NAMES[part_peer],
        POD_NAMES[hold_peer],
        state.boot_count(0),
    ));
}

async fn verify_partitions_and_holds(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    keys: &PodKeySets,
) -> (usize, usize) {
    let poll_interval = Duration::from_secs(5);
    let entry0 = &state.catalog[keys.bulk[0][0]];
    let digest0 = xxh3_64(&entry0.data);

    turmoil::partition(CLIENT_NAMES[0], POD_NAMES[0]);
    let before_part = state.fetch_hits(Priority::Normal);
    let got = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("failover across partition");
    assert_eq!(got, entry0.data);
    let peer_pod = diff_single_pod(before_part, state.fetch_hits(Priority::Normal));
    assert_ne!(peer_pod, 0, "partitioned fetch must land on peer pod");

    tokio::time::sleep(Duration::from_secs(6)).await;
    let demoted_start = turmoil::elapsed();
    let got_demoted = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("demoted direct peer fetch");
    assert_eq!(got_demoted, entry0.data);
    assert!(
        turmoil::elapsed().saturating_sub(demoted_start) < Duration::from_millis(300),
        "demoted endpoint must bypass timeout on subsequent fetch"
    );

    turmoil::repair(CLIENT_NAMES[0], POD_NAMES[0]);
    wait_for_stats_polls(state, 0, 1, poll_interval).await;
    let before_repair = state.fetch_hits(Priority::Normal);
    let got_repaired = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("post-repair fetch");
    assert_eq!(got_repaired, entry0.data);
    assert_eq!(
        diff_single_pod(before_repair, state.fetch_hits(Priority::Normal)),
        0,
        "repaired pod must reclaim primary traffic"
    );

    let entry1 = &state.catalog[keys.bulk[1][0]];
    let digest1 = xxh3_64(&entry1.data);
    turmoil::hold(CLIENT_NAMES[0], POD_NAMES[1]);
    let before_hold = state.fetch_hits(Priority::Normal);
    let got_held = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry1.key,
            0..entry1.data.len() as u64,
            &digest1,
            FetchHints::default(),
        )
        .await
        .expect("failover across packet hold");
    assert_eq!(got_held, entry1.data);
    let hold_peer = diff_single_pod(before_hold, state.fetch_hits(Priority::Normal));
    assert_ne!(hold_peer, 1, "held fetch must fail over off cachey-1");

    turmoil::release(CLIENT_NAMES[0], POD_NAMES[1]);
    tokio::time::sleep(Duration::from_millis(150)).await;
    wait_for_stats_polls(state, 1, 1, poll_interval).await;
    let before_release = state.fetch_hits(Priority::Normal);
    let got_released = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry1.key,
            0..entry1.data.len() as u64,
            &digest1,
            FetchHints::default(),
        )
        .await
        .expect("post-release fetch");
    assert_eq!(got_released, entry1.data);
    assert_eq!(
        diff_single_pod(before_release, state.fetch_hits(Priority::Normal)),
        1,
        "released pod must reclaim primary traffic"
    );

    (peer_pod, hold_peer)
}

async fn verify_oneway_partition_and_reverse_blackhole(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    keys: &PodKeySets,
) {
    let poll_interval = Duration::from_secs(5);
    let entry0 = &state.catalog[keys.bulk[0][0]];
    let digest0 = xxh3_64(&entry0.data);

    // Asymmetric one-way drop (cachey-0 -> client-0): server receives the request, but responses
    // never arrive; client fails over to a peer, /stats demotes cachey-0, and repair_oneway heals.
    turmoil::partition_oneway(POD_NAMES[0], CLIENT_NAMES[0]);
    let pod0_before = state.fetch_hits(Priority::Normal)[0];
    let got = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("failover across one-way partition");
    assert_eq!(got, entry0.data);
    assert_eq!(
        state.fetch_hits(Priority::Normal)[0],
        pod0_before + 1,
        "one-way partition must still deliver client->pod request"
    );
    tokio::time::sleep(Duration::from_secs(6)).await;
    turmoil::repair_oneway(POD_NAMES[0], CLIENT_NAMES[0]);
    wait_for_stats_polls(state, 0, 1, poll_interval).await;

    let before_after_oneway = state.fetch_hits(Priority::Normal);
    let got_ok = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("post-oneway recovery fetch");
    assert_eq!(got_ok, entry0.data);
    assert_eq!(
        diff_single_pod(before_after_oneway, state.fetch_hits(Priority::Normal)),
        0
    );

    // Reverse-ordering blackhole (SlotHealth::ProbeFailed): start a 14s normal fetch on
    // partitioned cachey-0 so /stats times out FIRST, partition repairs, /stats RECOVERS on a
    // fresh high-priority socket while the 14s normal fetch is still waiting, and when the 14s
    // fetch finally times out its wedged normal slot retires immediately.
    let long_bulk = bulk
        .clone()
        .with_fetch_timeout(Duration::from_secs(14))
        .expect("14s timeout");
    turmoil::partition(CLIENT_NAMES[0], POD_NAMES[0]);
    let long_task = {
        let client = Arc::clone(client);
        let entry0 = entry0.clone();
        tokio::spawn(async move {
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    &long_bulk,
                    &entry0.key,
                    0..entry0.data.len() as u64,
                    &digest0,
                    FetchHints::default(),
                )
                .await
                .expect("reverse-ordering fetch fails over to peer");
            assert_eq!(got, entry0.data);
        })
    };

    tokio::time::sleep(Duration::from_millis(5500)).await;
    turmoil::repair(CLIENT_NAMES[0], POD_NAMES[0]);
    wait_for_stats_polls(state, 0, 1, poll_interval).await;
    assert!(
        !long_task.is_finished(),
        "14s fetch must still be waiting on blackholed normal socket when /stats recovers"
    );
    long_task.await.expect("long fetch task");

    let recover_start = turmoil::elapsed();
    let before_fast_recover = state.fetch_hits(Priority::Normal);
    let got_fresh = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &digest0,
            FetchHints::default(),
        )
        .await
        .expect("fresh normal dial right after SlotHealth::ProbeFailed retirement");
    assert_eq!(got_fresh, entry0.data);
    assert_eq!(
        diff_single_pod(before_fast_recover, state.fetch_hits(Priority::Normal)),
        0,
        "next normal fetch must immediately succeed on cachey-0 via fresh dial"
    );
    assert!(
        turmoil::elapsed().saturating_sub(recover_start) < Duration::from_millis(300),
        "wedged normal socket must have been retired rather than hitting another timeout"
    );
}

async fn verify_graceful_goaway_drain(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    bulk_on_0: &[usize],
) {
    let drains_before = state.graceful_drains(0);
    let accepts_before = state.accept_count(0);
    let mut tasks = JoinSet::new();
    for (offset, &idx) in bulk_on_0.iter().take(8).enumerate() {
        let client = Arc::clone(client);
        let bulk = bulk.clone();
        let entry = state.catalog[idx].clone();
        tasks.spawn(async move {
            tokio::time::sleep(Duration::from_millis((offset as u64) * 5)).await;
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    &bulk,
                    &entry.key,
                    0..entry.data.len() as u64,
                    &xxh3_64(&entry.data),
                    FetchHints::default(),
                )
                .await
                .expect("fetch during graceful GOAWAY drain");
            assert_eq!(got, entry.data);
        });
    }
    tokio::time::sleep(Duration::from_millis(10)).await;
    state.trigger_graceful_drain(0);
    while let Some(res) = tasks.join_next().await {
        res.expect("goaway fetch task");
    }

    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while state.graceful_drains(0) == drains_before && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        state.graceful_drains(0) > drains_before,
        "graceful GOAWAY drain must actually drain at least one active H2 connection on cachey-0"
    );

    // Graceful GOAWAY(NO_ERROR) must not demote cachey-0.
    let entry0 = &state.catalog[bulk_on_0[0]];
    let before = state.fetch_hits(Priority::Normal);
    let got = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &xxh3_64(&entry0.data),
            FetchHints::default(),
        )
        .await
        .expect("post-GOAWAY fetch");
    assert_eq!(got, entry0.data);
    assert_eq!(
        diff_single_pod(before, state.fetch_hits(Priority::Normal)),
        0,
        "graceful GOAWAY drain must not demote cachey-0"
    );
    assert!(
        state.accept_count(0) > accepts_before,
        "post-GOAWAY fetch must dial a replacement connection after drain"
    );
}

async fn verify_endpoint_churn_and_bounce(
    state: &ClusterState,
    client: &CacheyClient,
    endpoints_tx: &watch::Sender<Arc<Endpoints>>,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
) {
    let poll_interval = Duration::from_secs(5);
    let two_pods = Arc::new(Endpoints::new([pod_endpoint(0), pod_endpoint(1)]));
    endpoints_tx.send(two_pods).expect("update endpoints");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let pod2_fetch_before =
        state.fetch_hits(Priority::Normal)[2] + state.fetch_hits(Priority::High)[2];
    let pod2_stats_before = state.stats_hits(2);
    for entry in &state.catalog[..8] {
        let got = client
            .fetch_verified::<_, Xxh3Digest>(
                bulk,
                &entry.key,
                0..entry.data.len() as u64,
                &xxh3_64(&entry.data),
                FetchHints::default(),
            )
            .await
            .expect("fetch without cachey-2");
        assert_eq!(got, entry.data);
    }
    tokio::time::sleep(Duration::from_secs(6)).await;
    let pod2_fetch_after =
        state.fetch_hits(Priority::Normal)[2] + state.fetch_hits(Priority::High)[2];
    assert_eq!(
        pod2_fetch_after, pod2_fetch_before,
        "removed pod must receive no fetches"
    );
    assert_eq!(
        state.stats_hits(2),
        pod2_stats_before,
        "removed pod must receive no /stats polls"
    );

    endpoints_tx
        .send(all_endpoints())
        .expect("restore endpoints");
    wait_for_stats_polls(state, 2, 1, poll_interval).await;

    let expected_boot = state.boot_count(0) + 1;
    state.bounces.request(0);
    wait_for_boot(state, 0, expected_boot).await;
    let backend_reads_before = state.pod_replica_reads(0);

    let entry0 = &state.catalog[keys.bulk[0][0]];
    let fast0 = &state.catalog[keys.fast[0][0]];
    let got_bulk = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0.key,
            0..entry0.data.len() as u64,
            &xxh3_64(&entry0.data),
            FetchHints::default(),
        )
        .await
        .expect("bulk fetch immediately after bounce");
    assert_eq!(got_bulk, entry0.data);
    let got_fast = client
        .fetch_verified::<_, Xxh3Digest>(
            fast,
            &fast0.key,
            0..fast0.data.len() as u64,
            &xxh3_64(&fast0.data),
            FetchHints::default(),
        )
        .await
        .expect("fast fetch immediately after bounce");
    assert_eq!(got_fast, fast0.data);

    wait_for_stats_polls(state, 0, 1, poll_interval).await;
    let entry0_b = &state.catalog[keys.bulk[0][1]];
    let before_refill = state.fetch_hits(Priority::Normal);
    let got_refill = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry0_b.key,
            0..entry0_b.data.len() as u64,
            &xxh3_64(&entry0_b.data),
            FetchHints::default(),
        )
        .await
        .expect("refill on bounced cachey-0");
    assert_eq!(got_refill, entry0_b.data);
    assert_eq!(
        diff_single_pod(before_refill, state.fetch_hits(Priority::Normal)),
        0,
        "bounced cachey-0 must resume primary traffic"
    );
    assert!(
        state.pod_replica_reads(0) > backend_reads_before,
        "fresh cachey-0 incarnation must refill cache from backend"
    );
}

#[derive(Debug, Default)]
pub struct ChaosFaultCounts {
    pub partitions: u32,
    pub oneway_partitions: u32,
    pub holds: u32,
    pub drains: u32,
    pub bounces: u32,
    pub endpoint_churns: u32,
    pub replica_faults: u32,
    pub memory_holds: u32,
}

pub struct NemesisDoneGuard {
    state: Arc<ClusterState>,
    completed: bool,
}

impl NemesisDoneGuard {
    pub fn new(state: Arc<ClusterState>) -> Self {
        Self {
            state,
            completed: false,
        }
    }

    pub fn complete(mut self) {
        self.completed = true;
    }
}

impl Drop for NemesisDoneGuard {
    fn drop(&mut self) {
        let status = if self.completed {
            NemesisStatus::Completed
        } else {
            NemesisStatus::Failed
        };
        self.state.set_nemesis_status(status);
    }
}

pub async fn drive_nemesis_and_workload<T>(
    mut nemesis_task: tokio::task::JoinHandle<T>,
    workload: impl Future<Output = ()>,
) -> T {
    let mut workload = pin!(workload);
    tokio::select! {
        biased;
        nemesis_res = &mut nemesis_task => {
            let output = nemesis_res.expect("nemesis task");
            workload.await;
            output
        }
        () = &mut workload => {
            nemesis_task.await.expect("nemesis task")
        }
    }
}

pub async fn run_nemesis(
    seed: u64,
    rounds: usize,
    poll_interval: Duration,
    state: Arc<ClusterState>,
    endpoints_txs: [watch::Sender<Arc<Endpoints>>; 2],
) -> ChaosFaultCounts {
    let done_guard = NemesisDoneGuard::new(Arc::clone(&state));
    let mut rng = StdRng::seed_from_u64(seed ^ 0xdead_beef_baad_f00d);
    let mut counts = ChaosFaultCounts::default();

    for _round in 0..rounds {
        execute_nemesis_round(&mut rng, poll_interval, &state, &endpoints_txs, &mut counts).await;
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    heal_all_faults(&state, &endpoints_txs, poll_interval).await;
    done_guard.complete();
    counts
}

async fn execute_nemesis_round(
    rng: &mut StdRng,
    poll_interval: Duration,
    state: &ClusterState,
    endpoints_txs: &[watch::Sender<Arc<Endpoints>>; 2],
    counts: &mut ChaosFaultCounts,
) {
    let action = rng.random_range(0..8u8);
    let client_idx = rng.random_range(0..CLIENT_NAMES.len());
    let pod_idx = rng.random_range(0..POD_NAMES.len());
    let fault_duration = if rng.random_bool(0.35) {
        poll_interval + Duration::from_millis(rng.random_range(150..=450))
    } else {
        Duration::from_millis(rng.random_range(250..=550))
    };

    match action {
        0 => {
            counts.partitions += 1;
            turmoil::partition(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
            tokio::time::sleep(fault_duration).await;
            turmoil::repair(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
        }
        1 => {
            counts.oneway_partitions += 1;
            turmoil::partition_oneway(POD_NAMES[pod_idx], CLIENT_NAMES[client_idx]);
            tokio::time::sleep(fault_duration).await;
            turmoil::repair_oneway(POD_NAMES[pod_idx], CLIENT_NAMES[client_idx]);
        }
        2 => {
            counts.holds += 1;
            turmoil::hold(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
            tokio::time::sleep(fault_duration).await;
            turmoil::release(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
        }
        3 => {
            counts.drains += 1;
            state.trigger_graceful_drain(pod_idx);
            tokio::time::sleep(Duration::from_millis(rng.random_range(180..=340))).await;
        }
        4 => {
            counts.bounces += 1;
            let next_boot = state.boot_count(pod_idx) + 1;
            state.bounces.request(pod_idx);
            wait_for_boot(state, pod_idx, next_boot).await;
            tokio::time::sleep(Duration::from_millis(rng.random_range(220..=400))).await;
        }
        5 => {
            counts.endpoint_churns += 1;
            let kept: Vec<Endpoint> = (0..3).filter(|&i| i != pod_idx).map(pod_endpoint).collect();
            let _ = endpoints_txs[client_idx].send(Arc::new(Endpoints::new(kept)));
            tokio::time::sleep(fault_duration).await;
            let _ = endpoints_txs[client_idx].send(all_endpoints());
        }
        6 => {
            counts.replica_faults += 1;
            let replica_idx = rng.random_range(0..REPLICAS.len());
            let fault = match rng.random_range(0..4u8) {
                0 => ReplicaFault::Overloaded,
                1 => ReplicaFault::Missing,
                2 => ReplicaFault::Healthy { latency_ms: 260 },
                _ => ReplicaFault::Stall {
                    delay_ms: 750,
                    partial_bytes: 512 * 1024,
                },
            };
            state.set_replica_fault(replica_idx, fault);
            tokio::time::sleep(Duration::from_millis(rng.random_range(260..=480))).await;
            state.reset_replica_faults();
        }
        _ => {
            counts.memory_holds += 1;
            if let Some((resp, driver)) =
                try_hold_normal_response(pod_idx, HOLD_PAGE_OBJECT, PAGE_SIZE).await
            {
                tokio::time::sleep(poll_interval + Duration::from_millis(350)).await;
                drop(resp);
                driver.abort();
                wait_until_response_memory_clear(pod_idx).await;
            }
        }
    }
}

async fn heal_all_faults(
    state: &ClusterState,
    endpoints_txs: &[watch::Sender<Arc<Endpoints>>; 2],
    poll_interval: Duration,
) {
    for client_name in CLIENT_NAMES {
        for pod_name in POD_NAMES {
            turmoil::repair(client_name, pod_name);
            turmoil::release(client_name, pod_name);
        }
    }
    state.reset_replica_faults();
    for tx in endpoints_txs {
        let _ = tx.send(all_endpoints());
    }
    tokio::time::sleep(poll_interval.saturating_mul(2) + Duration::from_secs(1)).await;
}

pub async fn run_chaos_workload(
    seed: u64,
    client_idx: usize,
    state: Arc<ClusterState>,
    client: Arc<CacheyClient>,
    bulk: Profile,
    fast: Profile,
) {
    let mut workers = JoinSet::new();
    for worker_idx in 0..CHAOS_WORKERS {
        let state = Arc::clone(&state);
        let client = Arc::clone(&client);
        let bulk = bulk.clone();
        let fast = fast.clone();
        workers.spawn(async move {
            let salt = ((client_idx as u64 + 1) << 32) ^ (worker_idx as u64 + 1);
            let mut rng = StdRng::seed_from_u64(seed ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let mut summary = ChaosClientSummary::default();

            while !state.is_nemesis_done() {
                let entry = &state.catalog[rng.random_range(0..state.catalog.len())];
                let profile = if rng.random_bool(0.5) { &bulk } else { &fast };
                let len = entry.data.len() as u64;
                let mode = rng.random_range(0..4u8);

                let outcome = execute_chaos_op(&client, profile, entry, len, mode, &mut rng).await;
                match outcome {
                    Ok(()) => summary.ok += 1,
                    Err(err) => {
                        assert!(
                            matches!(err, ClientError::Transport(_) | ClientError::Unavailable(_)),
                            "unexpected non-transient error during chaos on {}: {err:?}",
                            CLIENT_NAMES[client_idx],
                        );
                        summary.transient_err += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(rng.random_range(25..=70))).await;
            }
            summary
        });
    }

    let mut total = ChaosClientSummary::default();
    while let Some(res) = workers.join_next().await {
        let part = res.expect("chaos worker did not panic");
        total.ok += part.ok;
        total.transient_err += part.transient_err;
    }
    if state.nemesis_status() == NemesisStatus::Completed {
        assert!(
            total.ok > 0,
            "client {} completed zero successful chaos fetches",
            CLIENT_NAMES[client_idx]
        );
    }
    state.client_chaos.lock()[client_idx] = total;
}

async fn execute_chaos_op(
    client: &CacheyClient,
    profile: &Profile,
    entry: &CatalogEntry,
    len: u64,
    mode: u8,
    rng: &mut StdRng,
) -> Result<(), ClientError> {
    match mode {
        0 => {
            let digest = xxh3_64(&entry.data);
            client
                .fetch_verified::<_, Xxh3Digest>(
                    profile,
                    &entry.key,
                    0..len,
                    &digest,
                    FetchHints {
                        object_size: Some(len),
                        checksum: Some(entry.crc),
                        exact: false,
                    },
                )
                .await
                .map(|got| assert_eq!(got, entry.data))
        }
        1 => {
            let start = rng.random_range(0..len - 64);
            let end = rng.random_range((start + 1)..=len);
            let expected = entry.data.slice(start as usize..end as usize);
            let digest = xxh3_64(&expected);
            client
                .fetch_verified::<_, Xxh3Digest>(
                    profile,
                    &entry.key,
                    start..end,
                    &digest,
                    FetchHints {
                        object_size: Some(len),
                        checksum: None,
                        exact: rng.random_bool(0.5),
                    },
                )
                .await
                .map(|got| assert_eq!(got, expected))
        }
        2 => {
            let tail = rng.random_range(16..=256).min(len);
            let start = len - tail;
            let expected = entry.data.slice(start as usize..);
            client
                .fetch(
                    profile,
                    &entry.key,
                    start..(len + 256),
                    FetchHints::default(),
                )
                .await
                .map(|got| assert_eq!(got, expected))
        }
        _ => {
            let digest = xxh3_64(&entry.data);
            client
                .fetch_verified::<_, Xxh3Digest>(
                    profile,
                    &entry.key,
                    0..len,
                    &digest,
                    FetchHints {
                        object_size: Some(len),
                        checksum: Some(entry.crc),
                        exact: true,
                    },
                )
                .await
                .map(|got| assert_eq!(got, entry.data))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_strict_convergence(
    client_idx: usize,
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
    max_conns: usize,
    initial_drain_wait: Duration,
) {
    // Allow the 10s sliding throughput window to clear before strict ownership checks.
    if !initial_drain_wait.is_zero() {
        tokio::time::sleep(initial_drain_wait).await;
    }

    let mut last_issue = String::new();
    for attempt in 0..20 {
        let max_allowed_slow = if attempt == 0 { 2 * max_conns } else { 0 };
        match check_strict_catalog_ownership(state, client, bulk, fast, keys, max_allowed_slow)
            .await
        {
            Ok(()) => return,
            Err((had_slow, issue)) => {
                assert!(
                    attempt == 0 || !had_slow,
                    "post-heal stall persisted on {} (attempt {attempt}): {issue}",
                    CLIENT_NAMES[client_idx],
                );
                last_issue = issue;
                if attempt + 1 < 20 {
                    let wait = if had_slow {
                        Duration::from_millis(200)
                    } else {
                        Duration::from_secs(15)
                    };
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }
    panic!(
        "strict convergence failed on {}: {last_issue}",
        CLIENT_NAMES[client_idx]
    );
}

async fn check_strict_catalog_ownership(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
    max_allowed_slow_per_bucket: usize,
) -> Result<(), (bool, String)> {
    let mut slow_counts = [[0usize; 2]; 3];
    let mut first_issue: Option<(bool, String)> = None;
    for (idx, entry) in state.catalog.iter().enumerate() {
        for (prio_idx, (profile, expected_pod)) in
            [(bulk, keys.bulk_owner[idx]), (fast, keys.fast_owner[idx])]
                .into_iter()
                .enumerate()
        {
            let len = entry.data.len() as u64;
            let digest = xxh3_64(&entry.data);
            let before = state.fetch_hits(profile.priority());
            let start = turmoil::elapsed();
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    profile,
                    &entry.key,
                    0..len,
                    &digest,
                    FetchHints {
                        object_size: Some(len),
                        checksum: Some(entry.crc),
                        exact: false,
                    },
                )
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "convergence fetch failed for {} ({:?}): {err:?}",
                        entry.key,
                        profile.priority()
                    )
                });
            assert_eq!(got, entry.data);
            let elapsed = turmoil::elapsed().saturating_sub(start);
            let after = state.fetch_hits(profile.priority());
            let deltas: [u64; 3] = std::array::from_fn(|p| after[p].saturating_sub(before[p]));
            let total_hits: u64 = deltas.iter().sum();

            if elapsed >= Duration::from_millis(300) {
                slow_counts[expected_pod][prio_idx] += 1;
                let count = slow_counts[expected_pod][prio_idx];
                let msg = format!(
                    "{} ({:?}) took {}ms (deltas={deltas:?}, expected pod {expected_pod}, slow_count={count})",
                    entry.key,
                    profile.priority(),
                    elapsed.as_millis(),
                );
                assert!(
                    count <= max_allowed_slow_per_bucket,
                    "wedged connection during convergence (limit {max_allowed_slow_per_bucket}): {msg}"
                );
                first_issue.get_or_insert((true, msg));
            } else if total_hits != 1 || deltas[expected_pod] != 1 {
                first_issue.get_or_insert_with(|| {
                    (
                        false,
                        format!(
                            "{} ({:?}) routed to deltas={deltas:?} instead of primary pod {expected_pod}",
                            entry.key,
                            profile.priority(),
                        ),
                    )
                });
            }
        }
    }
    match first_issue {
        Some(issue) => Err(issue),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, SystemTime},
    };

    use cachey_client::{Endpoints, Priority};
    use tokio::sync::{Notify, watch};

    use crate::{
        cluster::{
            CLIENT_NAMES, ClusterState, NemesisStatus, POD_NAMES, PodLimits, all_endpoints,
            build_client, default_sim_load_bounds, make_profiles, run_cachey_pod, wait_for_pods,
        },
        resilience::{
            ChaosFaultCounts, NemesisDoneGuard, drive_nemesis_and_workload, run_chaos_workload,
            run_nemesis,
        },
    };

    fn build_test_sim<'a>(
        seed: u64,
        simulation_duration: Duration,
        state: &Arc<ClusterState>,
    ) -> turmoil::Sim<'a> {
        let mut sim = turmoil::Builder::new()
            .rng_seed(seed)
            .tick_duration(Duration::from_millis(5))
            .simulation_duration(simulation_duration)
            .min_message_latency(Duration::from_millis(5))
            .max_message_latency(Duration::from_millis(15))
            .epoch(SystemTime::UNIX_EPOCH)
            .build();

        for (pod_idx, pod_name) in POD_NAMES.into_iter().enumerate() {
            let state = Arc::clone(state);
            sim.host(pod_name, move || {
                run_cachey_pod(pod_idx, Arc::clone(&state), PodLimits::default())
            });
        }
        sim
    }

    fn register_chaos_client0<T, F>(
        sim: &mut turmoil::Sim<'_>,
        seed: u64,
        state: &Arc<ClusterState>,
        ep0_rx: watch::Receiver<Arc<Endpoints>>,
        spawn_nemesis: F,
    ) where
        T: Send + 'static,
        F: FnOnce(Arc<ClusterState>) -> tokio::task::JoinHandle<T> + 'static,
    {
        let state_c0 = Arc::clone(state);
        sim.client(CLIENT_NAMES[0], async move {
            wait_for_pods(&state_c0).await;
            let client = Arc::new(build_client(ep0_rx, default_sim_load_bounds()));
            let (bulk, fast) = make_profiles();

            state_c0.chaos_started.store(true, Ordering::Release);
            state_c0.chaos_start.notify_waiters();

            let nemesis_task = spawn_nemesis(Arc::clone(&state_c0));
            let _ = drive_nemesis_and_workload(
                nemesis_task,
                run_chaos_workload(
                    seed,
                    0,
                    Arc::clone(&state_c0),
                    Arc::clone(&client),
                    bulk,
                    fast,
                ),
            )
            .await;
            Ok(())
        });
    }

    fn register_chaos_client1(
        sim: &mut turmoil::Sim<'_>,
        seed: u64,
        state: &Arc<ClusterState>,
        ep1_rx: watch::Receiver<Arc<Endpoints>>,
    ) {
        let state_c1 = Arc::clone(state);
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
                bulk,
                fast,
            )
            .await;

            if !state_c1.chaos_finished.load(Ordering::Acquire) {
                state_c1.chaos_done.notified().await;
            }
            Ok(())
        });
    }

    fn run_early_panic_sim(panic_delay: Duration) {
        let seed = 7;
        let state = Arc::new(ClusterState::new(seed));
        let (_ep0_tx, ep0_rx) = watch::channel(all_endpoints());
        let (_ep1_tx, ep1_rx) = watch::channel(all_endpoints());
        let mut sim = build_test_sim(seed, Duration::from_secs(60), &state);

        register_chaos_client0(&mut sim, seed, &state, ep0_rx, move |nemesis_state| {
            tokio::spawn(async move {
                let _done_guard = NemesisDoneGuard::new(nemesis_state);
                if !panic_delay.is_zero() {
                    tokio::time::sleep(panic_delay).await;
                }
                panic!("simulated early nemesis panic");
            })
        });
        register_chaos_client1(&mut sim, seed, &state, ep1_rx);

        let err = sim
            .run()
            .expect_err("early nemesis panic must fail simulation");
        let msg = format!("{err:?}");
        assert!(
            sim.elapsed() < Duration::from_secs(5),
            "early nemesis panic should fail immediately, elapsed={:?}, err={msg}",
            sim.elapsed()
        );
        assert_eq!(state.nemesis_status(), NemesisStatus::Failed);
        assert!(
            msg.contains("nemesis task") && msg.contains("simulated early nemesis panic"),
            "expected nemesis panic in simulation error, got: {msg}"
        );
        assert!(
            !msg.contains("without completing"),
            "nemesis panic must not be masked by sim-budget timeout: {msg}"
        );
        assert!(
            !msg.contains("completed zero successful chaos fetches"),
            "early nemesis panic must not be masked by zero-fetch assertion: {msg}"
        );
    }

    #[test]
    fn nemesis_early_panic_surfaces_immediately() {
        run_early_panic_sim(Duration::ZERO);
        run_early_panic_sim(Duration::from_millis(5));
    }

    #[test]
    fn nemesis_mid_run_panic_surfaces_immediately() {
        let seed = 11;
        let state = Arc::new(ClusterState::new(seed));
        let (ep0_tx, ep0_rx) = watch::channel(all_endpoints());
        let (ep1_tx, ep1_rx) = watch::channel(all_endpoints());
        let mut sim = build_test_sim(seed, Duration::from_secs(60), &state);

        register_chaos_client0(&mut sim, seed, &state, ep0_rx, move |nemesis_state| {
            tokio::spawn(run_nemesis(
                seed,
                24,
                Duration::from_secs(2),
                nemesis_state,
                [ep0_tx, ep1_tx],
            ))
        });
        register_chaos_client1(&mut sim, seed, &state, ep1_rx);

        let err = sim
            .run()
            .expect_err("mid-run bounce timeout in run_nemesis must fail simulation");
        let msg = format!("{err:?}");
        let total_fetches: u64 = state.fetch_hits(Priority::Normal).into_iter().sum::<u64>()
            + state.fetch_hits(Priority::High).into_iter().sum::<u64>();
        assert!(
            total_fetches > 0,
            "expected chaos workers to execute fetches before mid-run nemesis panic"
        );
        assert!(
            sim.elapsed() < Duration::from_secs(30),
            "mid-run nemesis panic should fail promptly instead of hitting 60s budget, elapsed={:?}, err={msg}",
            sim.elapsed()
        );
        assert_eq!(state.nemesis_status(), NemesisStatus::Failed);
        assert!(
            msg.contains("nemesis task") && msg.contains("timed out waiting for cachey-"),
            "expected run_nemesis wait_for_boot panic, got: {msg}"
        );
        assert!(
            !msg.contains("without completing"),
            "mid-run nemesis panic must not be masked by sim-budget timeout: {msg}"
        );
    }

    #[test]
    fn zero_fetch_assertion_depends_on_nemesis_status() {
        let seed = 13;

        let run_with_status = |client_idx: usize, status: NemesisStatus| {
            let state = Arc::new(ClusterState::new(seed));
            state.set_nemesis_status(status);
            let (_ep_tx, ep_rx) = watch::channel(all_endpoints());
            let mut sim = turmoil::Builder::new()
                .rng_seed(seed)
                .simulation_duration(Duration::from_secs(5))
                .build();
            let client_state = Arc::clone(&state);
            sim.client(CLIENT_NAMES[client_idx], async move {
                let client = Arc::new(build_client(ep_rx, default_sim_load_bounds()));
                let (bulk, fast) = make_profiles();
                run_chaos_workload(seed, client_idx, client_state, client, bulk, fast).await;
                Ok(())
            });
            (sim.run(), state)
        };

        let (res, _) = run_with_status(0, NemesisStatus::Completed);
        let err = res.expect_err("normal nemesis completion with zero fetches must fail assertion");
        assert!(
            format!("{err:?}").contains("completed zero successful chaos fetches"),
            "expected zero-fetch assertion on normal nemesis completion, got: {err:?}"
        );

        let (res, state) = run_with_status(1, NemesisStatus::Failed);
        res.expect("failed nemesis status must let workload exit without zero-fetch panic");
        assert_eq!(state.client_chaos.lock()[1].ok, 0);
    }

    #[tokio::test]
    async fn drive_nemesis_and_workload_handles_completion_and_cancellation() {
        let state = Arc::new(ClusterState::new(17));
        let workload_finished = Arc::new(AtomicBool::new(false));

        let nemesis_state = Arc::clone(&state);
        let nemesis_task = tokio::spawn(async move {
            let done_guard = NemesisDoneGuard::new(nemesis_state);
            tokio::task::yield_now().await;
            done_guard.complete();
            ChaosFaultCounts {
                partitions: 3,
                ..ChaosFaultCounts::default()
            }
        });

        let workload_state = Arc::clone(&state);
        let finished_flag = Arc::clone(&workload_finished);
        let faults = drive_nemesis_and_workload(nemesis_task, async move {
            while !workload_state.is_nemesis_done() {
                tokio::task::yield_now().await;
            }
            tokio::task::yield_now().await;
            finished_flag.store(true, Ordering::Release);
        })
        .await;

        assert_eq!(faults.partitions, 3);
        assert!(workload_finished.load(Ordering::Acquire));
        assert_eq!(state.nemesis_status(), NemesisStatus::Completed);

        let cancel_state = Arc::new(ClusterState::new(19));
        let entered = Arc::new(Notify::new());
        let nemesis_state = Arc::clone(&cancel_state);
        let entered_task = Arc::clone(&entered);
        let cancelled_nemesis = tokio::spawn(async move {
            let _done_guard = NemesisDoneGuard::new(nemesis_state);
            entered_task.notify_one();
            std::future::pending::<ChaosFaultCounts>().await
        });
        entered.notified().await;
        cancelled_nemesis.abort();

        let err = tokio::spawn(drive_nemesis_and_workload(
            cancelled_nemesis,
            std::future::pending::<()>(),
        ))
        .await
        .expect_err("cancelled nemesis must fail drive_nemesis_and_workload");
        assert_eq!(cancel_state.nemesis_status(), NemesisStatus::Failed);
        assert!(
            format!("{err:?}").contains("nemesis task"),
            "unexpected error for cancelled nemesis: {err:?}"
        );
    }
}
