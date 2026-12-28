use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use cachey::{
    common::headers::{C0_BACKEND, C0_REPLICA},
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
    CLIENT_NAMES, CatalogEntry, ChaosClientSummary, ClusterState, POD_NAMES, POD_PORT, PodKeySets,
    REPLICAS, ReplicaFault, Xxh3Digest, all_endpoints, build_client, build_client_with_config,
    default_sim_load_bounds, deterministic_bytes, diff_single_pod, pod_endpoint, raw_h2_request,
    spill_pool_config, wait_for_boot, wait_for_stats_polls,
};

pub const CHAOS_ROUNDS: usize = 12;
pub const CHAOS_WORKERS: usize = 4;
pub const CHAOS_OPS_PER_WORKER: usize = 16;

pub async fn phase3_coalescing_hedging_and_pool(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    fast: &Profile,
) {
    verify_singleflight_coalescing_and_cancellation(state, client).await;
    let (skew_peer_reads, rec_r0_reads) = verify_latency_skew_hedging(state, bulk).await;
    verify_download_admission_priority_reserve(state, fast).await;
    let (spill_peak, post_evict) = verify_pool_pack_spill_and_idle_eviction(state, bulk).await;

    state.log(format!(
        "phase3_core: ok t={}ms skew_peers={skew_peer_reads} rec_r0={rec_r0_reads} spill_peak={spill_peak} post_evict={post_evict}",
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

async fn verify_latency_skew_hedging(state: &ClusterState, bulk: &Profile) -> (u64, u64) {
    let (_tx, pod0_rx) = watch::channel(Arc::new(Endpoints::new([pod_endpoint(0)])));
    let pod0_client = build_client(pod0_rx, default_sim_load_bounds());

    // Slow down r0 (below replica_timeout=600ms) while r1/r2 stay fast (4ms).
    state.set_replica_fault(0, ReplicaFault::Healthy { latency_ms: 280 });
    state.set_replica_fault(1, ReplicaFault::Healthy { latency_ms: 4 });
    state.set_replica_fault(2, ReplicaFault::Healthy { latency_ms: 4 });

    let before = state.pod_replica_reads_by_replica(0);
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
    assert!(
        peer_reads >= 8,
        "latency skew on r0 must shift/hedge reads to fast peers r1/r2 (deltas={:?})",
        [
            after_skew[0] - before[0],
            after_skew[1] - before[1],
            after_skew[2] - before[2],
        ]
    );

    // Restore r0 to fast latency and verify recovery probing returns traffic to r0.
    state.reset_replica_faults();
    for idx in 0..24 {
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
            .expect("post-skew recovery fetch");
        assert_eq!(got, expected);
    }
    let after_rec = state.pod_replica_reads_by_replica(0);
    let rec_r0 = after_rec[0] - after_skew[0];
    assert!(
        rec_r0 > 0,
        "restored fast r0 must be probed and resume serving reads"
    );
    drop(pod0_client);
    (peer_reads, rec_r0)
}

async fn verify_download_admission_priority_reserve(state: &ClusterState, fast: &Profile) {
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

    *state.download_gate.lock() = None;
    gate.notify_waiters();
    while let Some(res) = parked.join_next().await {
        res.expect("parked download task");
    }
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
    let conns_warmed = state.active_conns(0);

    for idx in 0..5 {
        state.set_object_delay_ms(format!("spill-{idx}"), 260);
    }

    let mut burst = JoinSet::new();
    for idx in 0..5 {
        let spill_client = Arc::clone(&spill_client);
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

    tokio::time::sleep(Duration::from_millis(120)).await;
    let peak_conns = state.active_conns(0);
    assert!(
        peak_conns > conns_warmed,
        "burst past spill_streams=2 must spill onto an additional connection (warmed={conns_warmed}, peak={peak_conns})"
    );

    while let Some(res) = burst.join_next().await {
        res.expect("spill burst task");
    }
    state.clear_object_delays();

    // Wait past idle_conn_timeout (4s) + monitor sweep (2s); idle normal connections evict.
    tokio::time::sleep(Duration::from_secs(7)).await;
    let post_evict = state.active_conns(0);
    assert!(
        post_evict < conns_warmed,
        "evict_idle must reap all idle normal connections (warmed={conns_warmed}, peak={peak_conns}, post_evict={post_evict})"
    );

    drop(spill_client);
    tokio::time::sleep(Duration::from_millis(100)).await;
    (peak_conns, post_evict)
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

#[derive(Default)]
pub struct ChaosFaultCounts {
    pub partitions: u32,
    pub oneway_partitions: u32,
    pub holds: u32,
    pub drains: u32,
    pub bounces: u32,
    pub endpoint_churns: u32,
    pub replica_faults: u32,
}

pub async fn run_nemesis(
    seed: u64,
    state: Arc<ClusterState>,
    endpoints_txs: [watch::Sender<Arc<Endpoints>>; 2],
) -> ChaosFaultCounts {
    let mut rng = StdRng::seed_from_u64(seed ^ 0xdead_beef_baad_f00d);
    let mut counts = ChaosFaultCounts::default();

    for _round in 0..CHAOS_ROUNDS {
        let action = rng.random_range(0..7u8);
        let client_idx = rng.random_range(0..CLIENT_NAMES.len());
        let pod_idx = rng.random_range(0..POD_NAMES.len());

        match action {
            0 => {
                counts.partitions += 1;
                turmoil::partition(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                turmoil::repair(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
            }
            1 => {
                counts.oneway_partitions += 1;
                turmoil::partition_oneway(POD_NAMES[pod_idx], CLIENT_NAMES[client_idx]);
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                turmoil::repair_oneway(POD_NAMES[pod_idx], CLIENT_NAMES[client_idx]);
            }
            2 => {
                counts.holds += 1;
                turmoil::hold(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                turmoil::release(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
            }
            3 => {
                counts.drains += 1;
                state.trigger_graceful_drain(pod_idx);
                tokio::time::sleep(Duration::from_millis(rng.random_range(180..=320))).await;
            }
            4 => {
                counts.bounces += 1;
                let next_boot = state.boot_count(pod_idx) + 1;
                state.bounces.request(pod_idx);
                wait_for_boot(&state, pod_idx, next_boot).await;
                tokio::time::sleep(Duration::from_millis(rng.random_range(220..=380))).await;
            }
            5 => {
                counts.endpoint_churns += 1;
                let kept: Vec<Endpoint> =
                    (0..3).filter(|&i| i != pod_idx).map(pod_endpoint).collect();
                let _ = endpoints_txs[client_idx].send(Arc::new(Endpoints::new(kept)));
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                let _ = endpoints_txs[client_idx].send(all_endpoints());
            }
            _ => {
                counts.replica_faults += 1;
                let replica_idx = rng.random_range(0..REPLICAS.len());
                let fault = match rng.random_range(0..3u8) {
                    0 => ReplicaFault::Overloaded,
                    1 => ReplicaFault::Missing,
                    _ => ReplicaFault::Stall {
                        delay_ms: 850,
                        partial_bytes: 32 * 1024,
                    },
                };
                state.set_replica_fault(replica_idx, fault);
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                state.reset_replica_faults();
            }
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    heal_all_faults(&state, &endpoints_txs).await;
    counts
}

async fn heal_all_faults(state: &ClusterState, endpoints_txs: &[watch::Sender<Arc<Endpoints>>; 2]) {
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
    tokio::time::sleep(Duration::from_secs(6)).await;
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

            for _ in 0..CHAOS_OPS_PER_WORKER {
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
                tokio::time::sleep(Duration::from_millis(rng.random_range(10..=45))).await;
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
    assert!(
        total.ok > 0,
        "client {} completed zero successful chaos fetches",
        CLIENT_NAMES[client_idx]
    );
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

pub async fn verify_full_convergence(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
) {
    for (idx, entry) in state.catalog.iter().enumerate() {
        let len = entry.data.len() as u64;
        let digest = xxh3_64(&entry.data);
        let profile = if idx % 2 == 0 { bulk } else { fast };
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
            .unwrap_or_else(|err| panic!("convergence fetch failed for {}: {err:?}", entry.key));
        assert_eq!(got, entry.data);
    }
}
