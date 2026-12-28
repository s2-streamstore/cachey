use std::{sync::Arc, time::Duration};

use cachey::{
    common::{
        PAGE_SIZE,
        headers::{C0_BACKEND, C0_OBJECT_SIZE, C0_REPLICA, C0_STATUS},
    },
    service::Checksum,
};
use cachey_client::{CacheyClient, ClientError, FetchHints, LoadBounds, Priority, Profile};
use http::{HeaderValue, Method, Request, StatusCode, Version, header::RANGE};
use http_body_util::{BodyExt as _, Empty};
use tokio::{sync::watch, task::JoinSet};
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::{
    CLIENT_NAMES, ClusterState, HOLD_CAP_BYTES, HOLD_CAP_OBJECT, HOLD_PAGE_OBJECT,
    MULTI_PAGE_OBJECT, MULTI_PAGE_RESET_OBJECT, MULTI_PAGE_SIZE, POD_NAMES, POD_PORT, PodKeySets,
    ReplicaFault, Xxh3Digest, all_endpoints, build_client, count_hits_on_pod, diff_single_pod,
    discover_primary_key_sets, fetch_raw_stats, hold_normal_response, parse_c0_status_cached_at,
    raw_h2_request, wait_for_stats_polls, wait_until_response_memory_clear,
};

pub async fn phase1_steady_state_and_streaming_ingress(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
) -> PodKeySets {
    verify_unix_epoch_memory_hit(state).await;

    let keys = discover_primary_key_sets(state, client, bulk, fast).await;

    verify_ranges_and_conclusive_errors(state, client, bulk).await;
    verify_backend_replica_fallbacks_and_partial_ingress(state, client, bulk).await;
    verify_multi_page_streaming_and_midstream_reset(state, client, bulk, &keys).await;

    state.log(format!(
        "phase1: ok t={}ms bulk_counts=[{},{},{}] fast_counts=[{},{},{}]",
        turmoil::elapsed().as_millis(),
        keys.bulk[0].len(),
        keys.bulk[1].len(),
        keys.bulk[2].len(),
        keys.fast[0].len(),
        keys.fast[1].len(),
        keys.fast[2].len(),
    ));
    keys
}

async fn verify_unix_epoch_memory_hit(state: &ClusterState) {
    let entry = &state.catalog[0];
    let end = entry.data.len() as u64 - 1;
    let make_req = || {
        Request::builder()
            .method(Method::GET)
            .version(Version::HTTP_2)
            .uri(format!(
                "http://{}:{POD_PORT}/fetch/bulk/{}",
                POD_NAMES[0], entry.key
            ))
            .header(RANGE, format!("bytes=0-{end}"))
            .header(&C0_BACKEND, "bulk")
            .header(&C0_REPLICA, "r0")
            .body(Empty::new())
            .expect("raw fetch request")
    };

    let (miss_resp, miss_driver) = raw_h2_request(0, make_req(), None).await;
    assert_eq!(miss_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(parse_c0_status_cached_at(miss_resp.headers()), 0);
    let miss_body = miss_resp
        .into_body()
        .collect()
        .await
        .expect("miss body")
        .to_bytes();
    assert_eq!(miss_body, entry.data);
    miss_driver.abort();

    assert!(
        turmoil::elapsed() < Duration::from_secs(1),
        "must verify memory hit while t < 1s since UNIX_EPOCH"
    );
    let (hit_resp, hit_driver) = raw_h2_request(0, make_req(), None).await;
    assert_eq!(hit_resp.status(), StatusCode::PARTIAL_CONTENT);
    let cached_at = parse_c0_status_cached_at(hit_resp.headers());
    assert_eq!(
        cached_at, 1,
        "expected clamped cached_at == 1 at UNIX_EPOCH, got {cached_at}"
    );
    let hit_body = hit_resp
        .into_body()
        .collect()
        .await
        .expect("hit body")
        .to_bytes();
    assert_eq!(hit_body, entry.data);
    hit_driver.abort();
}

async fn verify_ranges_and_conclusive_errors(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
) {
    let entry1 = &state.catalog[1];
    let sub_range = 17..(entry1.data.len() as u64 - 29);
    let sub_expected = entry1
        .data
        .slice(sub_range.start as usize..sub_range.end as usize);
    let sub_digest = xxh3_64(&sub_expected);
    let got_sub = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &entry1.key,
            sub_range,
            &sub_digest,
            FetchHints::default(),
        )
        .await
        .expect("sub-range verified fetch");
    assert_eq!(got_sub, sub_expected);

    let eof_start = entry1.data.len() as u64 - 64;
    let got_eof = client
        .fetch(
            bulk,
            &entry1.key,
            eof_start..(eof_start + 512),
            FetchHints::default(),
        )
        .await
        .expect("EOF-clipped fetch");
    assert_eq!(got_eof, entry1.data.slice(eof_start as usize..));

    let Checksum::Crc64Nvme(bad_crc) = entry1.crc else {
        unreachable!("catalog uses Crc64Nvme");
    };
    let conflict = client
        .fetch(
            bulk,
            &entry1.key,
            0..64,
            FetchHints {
                object_size: Some(entry1.data.len() as u64),
                checksum: Some(Checksum::Crc64Nvme(bad_crc ^ 1)),
                exact: false,
            },
        )
        .await
        .expect_err("wrong checksum must conflict");
    assert!(matches!(conflict, ClientError::Conflict), "{conflict:?}");

    let not_found = client
        .fetch(bulk, "missing-object", 0..32, FetchHints::default())
        .await
        .expect_err("missing object must 404");
    assert!(matches!(not_found, ClientError::NotFound), "{not_found:?}");
}

async fn verify_backend_replica_fallbacks_and_partial_ingress(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
) {
    let r1_before = state.replica_reads_for(1);
    state.set_replica_fault(0, ReplicaFault::Overloaded);
    let overload_expected = state.objects["fault-overload"].clone();
    let got_overload = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            "fault-overload",
            0..overload_expected.len() as u64,
            &xxh3_64(&overload_expected),
            FetchHints::default(),
        )
        .await
        .expect("fallback past overloaded r0");
    assert_eq!(got_overload, overload_expected);
    assert!(state.replica_reads_for(1) > r1_before);

    // Drain the 10s sliding window so warm-up ingress cannot satisfy the stalled-ingress check.
    tokio::time::sleep(Duration::from_secs(11)).await;
    for (pod, pod_name) in POD_NAMES.iter().enumerate() {
        let stats = fetch_raw_stats(pod).await;
        assert_eq!(
            stats.ingress_throughput_10s_bps, 0.0,
            "expected cleared 10s ingress window on {pod_name}, got {stats:?}"
        );
    }

    let r2_before = state.replica_reads_for(2);
    let partial_bytes = 512 * 1024;
    state.set_replica_fault(0, ReplicaFault::Missing);
    state.set_replica_fault(
        1,
        ReplicaFault::Stall {
            delay_ms: 900,
            partial_bytes,
        },
    );
    let hits_before = state.fetch_hits(Priority::Normal);
    let stall_expected = state.objects["fault-stall"].clone();
    let got_stall = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            "fault-stall",
            0..stall_expected.len() as u64,
            &xxh3_64(&stall_expected),
            FetchHints::default(),
        )
        .await
        .expect("fallback past missing r0 and stalled r1");
    assert_eq!(got_stall, stall_expected);
    let stall_pod = diff_single_pod(hits_before, state.fetch_hits(Priority::Normal));
    assert!(state.replica_reads_for(2) > r2_before);
    state.reset_replica_faults();

    tokio::time::sleep(Duration::from_millis(1100)).await;
    let stats = fetch_raw_stats(stall_pod).await;
    let min_expected_bps = (partial_bytes as f64 / 10.0) * 0.9;
    assert!(
        stats.ingress_throughput_10s_bps >= min_expected_bps,
        "timed-out streaming ingress must appear in /stats on {}: {stats:?}",
        POD_NAMES[stall_pod]
    );
}

async fn verify_multi_page_streaming_and_midstream_reset(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    keys: &PodKeySets,
) {
    let half = 4096usize;
    let straddle = (PAGE_SIZE - half as u64)..(PAGE_SIZE + half as u64);
    let expected = state.multi_page_expected_straddle(half);
    let digest = xxh3_64(&expected);
    let hints = FetchHints {
        object_size: Some(MULTI_PAGE_SIZE),
        checksum: None,
        exact: false,
    };

    let got = client
        .fetch_verified::<_, Xxh3Digest>(bulk, MULTI_PAGE_OBJECT, straddle.clone(), &digest, hints)
        .await
        .expect("multi-page straddle verified fetch");
    assert_eq!(got, expected);

    // Confirm raw HTTP/2 multi-page StreamBody emits C0-Status trailers for page 1.
    let raw_req = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{}:{POD_PORT}/fetch/bulk/{MULTI_PAGE_OBJECT}",
            POD_NAMES[0]
        ))
        .header(
            RANGE,
            format!("bytes={}-{}", straddle.start, straddle.end - 1),
        )
        .header(&C0_BACKEND, "bulk")
        .header(&C0_REPLICA, "r0")
        .header(&C0_OBJECT_SIZE, HeaderValue::from(MULTI_PAGE_SIZE))
        .body(Empty::new())
        .expect("raw multi-page request");
    let (raw_resp, raw_driver) = raw_h2_request(0, raw_req, None).await;
    assert_eq!(raw_resp.status(), StatusCode::PARTIAL_CONTENT);
    let collected = raw_resp
        .into_body()
        .collect()
        .await
        .expect("collect multi-page body");
    assert!(
        collected
            .trailers()
            .is_some_and(|t| t.contains_key(&C0_STATUS)),
        "multi-page response must emit C0-Status trailer"
    );
    assert_eq!(collected.to_bytes(), expected);
    raw_driver.abort();

    verify_midstream_reset_keeps_connection(
        state, client, bulk, keys, straddle, &expected, digest, hints,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn verify_midstream_reset_keeps_connection(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    keys: &PodKeySets,
    straddle: std::ops::Range<u64>,
    expected: &bytes::Bytes,
    digest: u64,
    hints: FetchHints,
) {
    // Mid-stream page-1 failure after 206 headers + page 0 -> H2 per-stream RST_STREAM ->
    // client fails over to peer pod while leaving the primary pod's H2 connection alive.
    *state.fail_multi_page1_pod.lock() = Some(usize::MAX);
    let hits_before = state.fetch_hits(Priority::Normal);
    let got_failover = client
        .fetch_verified::<_, Xxh3Digest>(bulk, MULTI_PAGE_RESET_OBJECT, straddle, &digest, hints)
        .await
        .expect("mid-stream page-1 reset must fail over to peer pod");
    assert_eq!(got_failover, *expected);

    let failed_pod = state
        .fail_multi_page1_pod
        .lock()
        .take()
        .expect("primary pod must have triggered mid-stream page-1 failure");
    assert_ne!(failed_pod, usize::MAX);
    let hits_after = state.fetch_hits(Priority::Normal);
    let touched_pods: usize = (0..3).filter(|&i| hits_after[i] > hits_before[i]).count();
    assert_eq!(touched_pods, 2, "expected primary attempt + peer failover");

    let reset_path = format!("/fetch/bulk/{MULTI_PAGE_RESET_OBJECT}");
    let reset_conns = state.conn_ids_for_path(failed_pod, &reset_path);
    assert_eq!(
        reset_conns.len(),
        1,
        "expected exactly one primary attempt on {}",
        POD_NAMES[failed_pod]
    );
    let reset_conn_id = reset_conns[0];
    assert!(
        state.active_conn_ids(failed_pod).contains(&reset_conn_id),
        "per-stream mid-body RST_STREAM must keep primary H2 connection {reset_conn_id} alive"
    );

    let accepts_before = state.accept_count(failed_pod);
    let followup_entry = &state.catalog[keys.bulk[failed_pod][0]];
    let followup_path = format!("/fetch/bulk/{}", followup_entry.key);
    let prev_len = state.conn_ids_for_path(failed_pod, &followup_path).len();
    let got_followup = client
        .fetch_verified::<_, Xxh3Digest>(
            bulk,
            &followup_entry.key,
            0..followup_entry.data.len() as u64,
            &xxh3_64(&followup_entry.data),
            FetchHints::default(),
        )
        .await
        .expect("follow-up fetch on primary pod after mid-stream reset");
    assert_eq!(got_followup, followup_entry.data);
    assert_eq!(
        state.accept_count(failed_pod),
        accepts_before,
        "mid-stream RST_STREAM must reuse existing H2 connection without redialing"
    );
    let after_conns = state.conn_ids_for_path(failed_pod, &followup_path);
    assert_eq!(after_conns.len(), prev_len + 1);
    assert_eq!(
        after_conns.last().copied(),
        Some(reset_conn_id),
        "follow-up fetch must reuse exact H2 connection {reset_conn_id} (saw {after_conns:?})"
    );
}

pub async fn phase2a_damped_weighted_routing(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
) {
    let poll_interval = Duration::from_secs(5);
    let total_bulk0 = keys.bulk[0].len();
    assert_eq!(
        count_hits_on_pod(state, client, bulk, &keys.bulk[0], 0).await,
        total_bulk0,
        "healthy cachey-0 must serve 100% of its bulk keys"
    );

    let (hold_page, hold_page_driver) = hold_normal_response(0, HOLD_PAGE_OBJECT, PAGE_SIZE).await;
    let loaded = fetch_raw_stats(0).await;
    assert!(
        loaded.response_memory_utilization.normal > 0.95
            && loaded.response_memory_utilization.normal < 1.0,
        "expected heavy non-saturated normal utilization, got {loaded:?}"
    );
    assert!(
        loaded.response_memory_utilization.high < 0.55,
        "expected high-priority reserve intact, got {loaded:?}"
    );

    wait_for_stats_polls(state, 0, 1, poll_interval).await;
    let kept_early = count_hits_on_pod(state, client, bulk, &keys.bulk[0], 0).await;
    assert!(
        kept_early > 0,
        "damped weighted routing must not cliff to 0% after one poll"
    );

    wait_for_stats_polls(state, 0, 7, poll_interval).await;
    let kept_deep = count_hits_on_pod(state, client, bulk, &keys.bulk[0], 0).await;
    assert!(
        kept_deep > 0 && kept_deep < kept_early && kept_deep < total_bulk0,
        "sustained load must deepen partial shedding without cliff (early={kept_early}, deep={kept_deep}, total={total_bulk0})"
    );

    let fast_kept = count_hits_on_pod(state, client, fast, &keys.fast[0], 0).await;
    assert_eq!(
        fast_kept,
        keys.fast[0].len(),
        "high-priority keys must stay 100% on cachey-0 while high util < 0.76"
    );

    let (hold_cap, hold_cap_driver) =
        hold_normal_response(0, HOLD_CAP_OBJECT, HOLD_CAP_BYTES).await;
    let saturated = fetch_raw_stats(0).await;
    assert!(
        saturated.response_memory_utilization.normal >= 1.0,
        "expected full normal saturation (>= 1.0), got {saturated:?}"
    );
    wait_for_stats_polls(state, 0, 1, poll_interval).await;

    verify_retry_avoids_memory_saturated_peer(state, client, bulk, &keys.bulk[2]).await;

    turmoil::partition(CLIENT_NAMES[0], POD_NAMES[0]);
    tokio::time::sleep(Duration::from_secs(6)).await;
    turmoil::repair(CLIENT_NAMES[0], POD_NAMES[0]);

    drop(hold_cap);
    hold_cap_driver.abort();
    drop(hold_page);
    hold_page_driver.abort();
    wait_until_response_memory_clear(0).await;

    wait_for_stats_polls(state, 0, 1, poll_interval).await;
    let kept_after_transient_fail = count_hits_on_pod(state, client, bulk, &keys.bulk[0], 0).await;
    assert!(
        kept_after_transient_fail < total_bulk0,
        "transient failure must preserve damped weight instead of snapping to 1.0 (kept={kept_after_transient_fail}/{total_bulk0})"
    );

    let mut recovered = false;
    for _ in 0..16 {
        tokio::time::sleep(Duration::from_secs(15)).await;
        if count_hits_on_pod(state, client, bulk, &keys.bulk[0], 0).await == total_bulk0 {
            recovered = true;
            break;
        }
    }
    assert!(
        recovered,
        "cachey-0 must recover to 100% bulk ownership after pressure clears"
    );

    let uniform_preserved = verify_uniform_cluster_saturation_locality(state, bulk, keys).await;

    state.log(format!(
        "phase2a: ok t={}ms kept=(early={kept_early},deep={kept_deep},post_fail={kept_after_transient_fail})/{total_bulk0} fast_kept={fast_kept}/{} uniform={uniform_preserved}/{}",
        turmoil::elapsed().as_millis(),
        keys.fast[0].len(),
        state.catalog.len(),
    ));
}

async fn verify_uniform_cluster_saturation_locality(
    state: &ClusterState,
    bulk: &Profile,
    keys: &PodKeySets,
) -> usize {
    let poll_interval = Duration::from_secs(2);
    let (_tx, rx) = watch::channel(all_endpoints());
    let uniform_client = build_client(
        rx,
        LoadBounds {
            network_bps: None,
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(10),
            stats_poll_interval: poll_interval,
        },
    );

    let mut holds = Vec::with_capacity(3);
    for (pod, pod_name) in POD_NAMES.iter().enumerate() {
        holds.push(hold_normal_response(pod, HOLD_PAGE_OBJECT, PAGE_SIZE).await);
        let stats = fetch_raw_stats(pod).await;
        assert!(
            stats.response_memory_utilization.normal > 0.95
                && stats.response_memory_utilization.normal < 1.0,
            "uniform load expected on {pod_name}: {stats:?}"
        );
    }

    wait_for_stats_polls(state, 0, 4, poll_interval).await;

    let mut preserved = 0;
    for (pod, pod_keys) in keys.bulk.iter().enumerate() {
        preserved += count_hits_on_pod(state, &uniform_client, bulk, pod_keys, pod).await;
    }
    assert!(
        preserved >= state.catalog.len() - 2,
        "uniformly loaded cluster must preserve unweighted rendezvous locality ({preserved}/{})",
        state.catalog.len()
    );

    drop(uniform_client);
    for (resp, driver) in holds {
        drop(resp);
        driver.abort();
    }
    for pod in 0..3 {
        wait_until_response_memory_clear(pod).await;
    }
    preserved
}

async fn verify_retry_avoids_memory_saturated_peer(
    state: &ClusterState,
    client: &Arc<CacheyClient>,
    bulk: &Profile,
    bulk_on_2: &[usize],
) {
    let poll_interval = Duration::from_secs(5);
    turmoil::partition(CLIENT_NAMES[0], POD_NAMES[2]);
    let hits_before = state.fetch_hits(Priority::Normal);

    let mut retries = JoinSet::new();
    for &idx in bulk_on_2 {
        let entry = state.catalog[idx].clone();
        let client = Arc::clone(client);
        let bulk = bulk.clone();
        retries.spawn(async move {
            let digest = xxh3_64(&entry.data);
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    &bulk,
                    &entry.key,
                    0..entry.data.len() as u64,
                    &digest,
                    FetchHints::default(),
                )
                .await
                .expect("retry failover off partitioned cachey-2");
            assert_eq!(got, entry.data);
        });
    }
    while let Some(res) = retries.join_next().await {
        res.expect("retry task did not panic");
    }

    let hits_after = state.fetch_hits(Priority::Normal);
    assert_eq!(
        hits_after[0], hits_before[0],
        "failover retries must avoid memory-saturated cachey-0"
    );
    assert_eq!(
        hits_after[1] - hits_before[1],
        bulk_on_2.len() as u64,
        "failover retries must all land on healthy cachey-1"
    );

    turmoil::repair(CLIENT_NAMES[0], POD_NAMES[2]);
    wait_for_stats_polls(state, 2, 1, poll_interval).await;
}

pub async fn phase2b_streaming_ingress_and_closed_loop_network_bps(
    state: &ClusterState,
    bulk: &Profile,
    fast: &Profile,
    keys: &PodKeySets,
) {
    let (_tx, rx) = watch::channel(all_endpoints());
    let poll_interval = Duration::from_secs(2);
    let net_client = build_client(
        rx,
        LoadBounds {
            network_bps: Some(50_000.0),
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(10),
            stats_poll_interval: poll_interval,
        },
    );

    let trigger_ingress_spike = |seq: usize| async move {
        for r in 0..3 {
            state.set_replica_fault(
                r,
                ReplicaFault::Stall {
                    delay_ms: 800,
                    partial_bytes: 512 * 1024,
                },
            );
        }
        let req = Request::builder()
            .method(Method::GET)
            .version(Version::HTTP_2)
            .uri(format!(
                "http://{}:{POD_PORT}/fetch/bulk/ingress-spike-{seq}",
                POD_NAMES[0]
            ))
            .header(RANGE, "bytes=0-1023")
            .header(&C0_BACKEND, "bulk")
            .header(&C0_REPLICA, "r0")
            .header(&C0_REPLICA, "r1")
            .header(&C0_REPLICA, "r2")
            .body(Empty::new())
            .expect("ingress spike request");
        let (resp, driver) = raw_h2_request(0, req, None).await;
        assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
        driver.abort();
        state.reset_replica_faults();
    };

    trigger_ingress_spike(0).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let stats = fetch_raw_stats(0).await;
    assert!(
        stats.ingress_throughput_10s_bps >= 100_000.0
            && stats.response_memory_utilization.normal == 0.0
            && stats.response_memory_utilization.high == 0.0,
        "expected pure ingress throughput spike on cachey-0, got {stats:?}"
    );

    wait_for_stats_polls(state, 0, 2, poll_interval).await;
    trigger_ingress_spike(1).await;
    wait_for_stats_polls(state, 0, 3, poll_interval).await;

    let bulk_kept = count_hits_on_pod(state, &net_client, bulk, &keys.bulk[0], 0).await;
    let fast_kept = count_hits_on_pod(state, &net_client, fast, &keys.fast[0], 0).await;
    assert!(
        bulk_kept < keys.bulk[0].len() && fast_kept < keys.fast[0].len(),
        "network_bps ingress shedding must reduce both priorities (bulk={bulk_kept}/{}, fast={fast_kept}/{})",
        keys.bulk[0].len(),
        keys.fast[0].len(),
    );
    drop(net_client);

    // Wait for the 10s ingress spike window to clear, then run a closed-loop egress feedback check.
    tokio::time::sleep(Duration::from_secs(11)).await;
    let loop_shares = verify_closed_loop_anti_oscillation(state, bulk, &keys.bulk[0]).await;

    state.log(format!(
        "phase2b: ok t={}ms net_shed bulk={bulk_kept}/{} fast={fast_kept}/{} loop_kept={loop_shares:?}",
        turmoil::elapsed().as_millis(),
        keys.bulk[0].len(),
        keys.fast[0].len(),
    ));
}

async fn verify_closed_loop_anti_oscillation(
    state: &ClusterState,
    bulk: &Profile,
    bulk_on_0: &[usize],
) -> Vec<usize> {
    let poll_interval = Duration::from_secs(2);
    let (_tx, rx) = watch::channel(all_endpoints());
    let loop_client = build_client(
        rx,
        LoadBounds {
            network_bps: Some(60_000.0),
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(10),
            stats_poll_interval: poll_interval,
        },
    );

    let mut shares = Vec::with_capacity(6);
    for _round in 0..6 {
        let mut kept = 0;
        for sweep in 0..4 {
            let hits = count_hits_on_pod(state, &loop_client, bulk, bulk_on_0, 0).await;
            if sweep == 0 {
                kept = hits;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        shares.push(kept);
    }

    let total = bulk_on_0.len();
    let min_share = *shares.iter().min().expect("non-empty shares");
    let last_share = *shares.last().expect("non-empty shares");
    assert!(
        min_share > 0,
        "overdamped closed-loop shedding must never cliff to 0%: {shares:?}"
    );
    assert!(
        last_share < total,
        "sustained egress load above network_bps must shed keys off cachey-0: {shares:?}"
    );
    let max_step = shares
        .windows(2)
        .map(|w| w[0].abs_diff(w[1]))
        .max()
        .unwrap_or(0);
    assert!(
        max_step * 2 <= total,
        "closed-loop shedding swung too sharply between adjacent rounds (max_step={max_step}, total={total}): {shares:?}"
    );

    drop(loop_client);
    shares
}
