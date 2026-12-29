use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    convert::Infallible,
    future::Future,
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use bytesize::ByteSize;
use cachey::{
    cache::CacheConfig,
    common::{
        MAX_CONCURRENT_STREAMS, PAGE_SIZE, STATS_PATH, Stats,
        headers::{C0_BACKEND, C0_OBJECT_SIZE, C0_REPLICA, C0_STATUS},
    },
    object_store::{
        Backend, DownloadError, DownloadLimits, ObjectPiece, PrepareRequest, ReadRequest,
    },
    service::{CacheyService, Checksum, RegisteredBackend, ResponseLimits, ServiceConfig},
    types::ReplicaName,
};
use cachey_client::{
    CacheyClient, ClientConfig, Digest, Endpoint, Endpoints, FetchHints, LoadBounds, PoolConfig,
    Priority, Profile, Timeouts, TlsMode,
};
use crc_turbo::{CrcAlgorithm, checksum as crc_checksum};
use http::{HeaderValue, Method, Request, StatusCode, Version, header::RANGE};
use http_body_util::{BodyExt as _, Empty};
use hyper::{
    client::conn::http2 as client_h2, server::conn::http2 as server_h2, service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use parking_lot::Mutex;
use rand::{RngExt as _, SeedableRng as _, rngs::StdRng};
use tokio::sync::{Notify, watch};
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

pub const POD_NAMES: [&str; 3] = ["cachey-0", "cachey-1", "cachey-2"];
pub const CLIENT_NAMES: [&str; 2] = ["client-0", "client-1"];
pub const REPLICAS: [&str; 3] = ["r0", "r1", "r2"];
pub const POD_PORT: u16 = 4242;
pub const HOLD_PAGE_OBJECT: &str = "hold-page";
pub const HOLD_CAP_OBJECT: &str = "hold-cap";
pub const HOLD_CAP_BYTES: u64 = 256 * 1024;
pub const MULTI_PAGE_OBJECT: &str = "multi-page";
pub const MULTI_PAGE_RESET_OBJECT: &str = "multi-page-reset";
pub const MULTI_PAGE_TAIL_BYTES: u64 = 8 * 1024;
pub const MULTI_PAGE_SIZE: u64 = PAGE_SIZE + MULTI_PAGE_TAIL_BYTES;
pub const OBJECT_COUNT: usize = 60;

#[derive(Debug, Clone)]
pub struct PodLimits {
    pub download: DownloadLimits,
    pub response: ResponseLimits,
}

impl Default for PodLimits {
    fn default() -> Self {
        Self {
            download: DownloadLimits {
                replica_timeout: Duration::from_millis(600),
                download_timeout: Duration::from_millis(1800),
                hedge_budget_percent: 25,
                max_inflight_requests: 64,
                max_inflight_bytes: 4 * PAGE_SIZE,
                high_priority_reserve_percent: 50,
            },
            response: ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE + 2 * HOLD_CAP_BYTES,
                admission_timeout: Duration::from_millis(500),
                high_priority_reserve_percent: 50,
            },
        }
    }
}

#[derive(Debug, Clone)]
pub struct ChaosSimParams {
    pub min_latency_ms: u64,
    pub max_latency_ms: u64,
    pub pod_limits: PodLimits,
    pub client_config: ClientConfig,
    pub poll_interval: Duration,
}

impl ChaosSimParams {
    pub fn from_seed(seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed ^ 0xc0ff_ee12_3456_789a);
        let min_latency_ms = rng.random_range(2..=8);
        let max_latency_ms = min_latency_ms + rng.random_range(6..=22);

        let poll_secs = rng.random_range(2..=5u64);
        let poll_interval = Duration::from_secs(poll_secs);
        let stats_timeout = Duration::from_millis(rng.random_range(180..=350));
        let stats_freshness = Duration::from_secs(poll_secs * rng.random_range(3..=4));
        let network_bps = if rng.random_bool(0.5) {
            Some(f64::from(rng.random_range(200..=360u32)) * 1024.0)
        } else {
            None
        };
        let normal_mem = f64::from(rng.random_range(70..=86u32)) / 100.0;
        let high_mem = f64::from(rng.random_range(90..=98u32)) / 100.0;

        let max_conns = rng.random_range(2..=4usize);
        let spill_streams = rng.random_range(2..=6usize);
        let idle_conn_timeout = Duration::from_secs(rng.random_range(6..=25));
        let connect_timeout = Duration::from_millis(rng.random_range(180..=400));
        let fetch_timeout = Duration::from_millis(rng.random_range(900..=1800));

        let hedge_budget_percent = rng.random_range(0..=30u8);
        let response_extra = u64::from(rng.random_range(1..=3u32)) * HOLD_CAP_BYTES;

        let pod_limits = PodLimits {
            download: DownloadLimits {
                replica_timeout: Duration::from_millis(rng.random_range(450..=750)),
                download_timeout: Duration::from_millis(rng.random_range(1400..=2200)),
                hedge_budget_percent,
                max_inflight_requests: 64,
                max_inflight_bytes: 4 * PAGE_SIZE,
                high_priority_reserve_percent: 50,
            },
            response: ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE + response_extra,
                admission_timeout: Duration::from_millis(rng.random_range(350..=650)),
                high_priority_reserve_percent: 50,
            },
        };

        let client_config = ClientConfig {
            tls: TlsMode::Plaintext,
            timeouts: Timeouts {
                connect: connect_timeout,
                fetch: fetch_timeout,
                stats: stats_timeout,
            },
            normal_pool: PoolConfig {
                max_conns,
                spill_streams,
                ..PoolConfig::normal()
            },
            high_priority_pool: PoolConfig {
                max_conns,
                spill_streams,
                ..PoolConfig::high_priority()
            },
            idle_conn_timeout,
            load_bounds: LoadBounds {
                network_bps,
                normal_response_memory_utilization: normal_mem,
                high_response_memory_utilization: high_mem,
                stats_freshness,
                stats_poll_interval: poll_interval,
            },
        };

        Self {
            min_latency_ms,
            max_latency_ms,
            pod_limits,
            client_config,
            poll_interval,
        }
    }

    pub fn summary(&self) -> String {
        format!(
            "lat={}..{}ms poll={}s net_bps={:?} mem=({:.2},{:.2}) pool=({},{}) idle={}s fetch={}ms hedge={}%",
            self.min_latency_ms,
            self.max_latency_ms,
            self.poll_interval.as_secs(),
            self.client_config
                .load_bounds
                .network_bps
                .map(|bps| bps as u64),
            self.client_config
                .load_bounds
                .normal_response_memory_utilization,
            self.client_config
                .load_bounds
                .high_response_memory_utilization,
            self.client_config.normal_pool.max_conns,
            self.client_config.normal_pool.spill_streams,
            self.client_config.idle_conn_timeout.as_secs(),
            self.client_config.timeouts.fetch.as_millis(),
            self.pod_limits.download.hedge_budget_percent,
        )
    }
}

#[derive(Default)]
pub struct Xxh3Digest(Xxh3);

impl Digest for Xxh3Digest {
    type Output = u64;

    fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    fn finalize(self) -> u64 {
        self.0.digest()
    }

    fn oneshot(data: &[u8]) -> u64 {
        xxh3_64(data)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaFault {
    Healthy { latency_ms: u64 },
    Overloaded,
    Missing,
    Stall { delay_ms: u64, partial_bytes: usize },
}

#[derive(Debug, Clone)]
pub struct CatalogEntry {
    pub key: String,
    pub data: Bytes,
    pub crc: Checksum,
}

#[derive(Debug, Default)]
pub struct BounceQueue {
    pending: Mutex<VecDeque<usize>>,
}

impl BounceQueue {
    pub fn request(&self, pod_idx: usize) {
        self.pending.lock().push_back(pod_idx);
    }

    pub fn pop(&self) -> Option<usize> {
        self.pending.lock().pop_front()
    }
}

#[derive(Debug, Default)]
pub struct ChaosClientSummary {
    pub ok: u64,
    pub transient_err: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum NemesisStatus {
    Running = 0,
    Completed = 1,
    Failed = 2,
}

#[derive(Debug)]
pub struct ClusterState {
    pub catalog: Vec<CatalogEntry>,
    pub objects: BTreeMap<String, Bytes>,
    pub multi_page_p0: Bytes,
    pub multi_page_p1: Bytes,
    pub pod_boots: [AtomicU64; 3],
    pub pod_next_conn_id: [AtomicU64; 3],
    pub pod_accepts: [AtomicU64; 3],
    pub pod_active_conn_ids: [Mutex<BTreeSet<u64>>; 3],
    pub pod_graceful_drains: [AtomicU64; 3],
    pub pod_path_conns: [Mutex<BTreeMap<String, Vec<u64>>>; 3],
    pub pod_fetch_hits: [[AtomicU64; 2]; 3],
    pub pod_stats_hits: [AtomicU64; 3],
    pub replica_reads: [[AtomicU64; 3]; 3],
    pub replica_hedge_reads: [[AtomicU64; 3]; 3],
    pub replica_hedge_completions: [[AtomicU64; 3]; 3],
    pub replica_overlapped_hedges: [AtomicU64; 3],
    pub replica_completions: [[AtomicU64; 3]; 3],
    pub inflight_object_reads: [Mutex<BTreeMap<String, usize>>; 3],
    pub object_reads: Mutex<BTreeMap<String, u64>>,
    pub object_delays_ms: Mutex<BTreeMap<String, u64>>,
    pub fail_multi_page1_pod: Mutex<Option<usize>>,
    pub download_gate: Mutex<Option<Arc<Notify>>>,
    pub download_gate_entered: AtomicUsize,
    pub replica_faults: Mutex<[ReplicaFault; 3]>,
    pub drain_notifies: [Notify; 3],
    pub bounces: BounceQueue,
    pub chaos_start: Notify,
    pub chaos_started: AtomicBool,
    nemesis_status: AtomicU8,
    pub chaos_done: Notify,
    pub chaos_finished: AtomicBool,
    pub client0_converged_notify: Notify,
    pub client0_converged: AtomicBool,
    pub client_chaos: Mutex<[ChaosClientSummary; 2]>,
    pub transcript: Mutex<Vec<String>>,
}

impl ClusterState {
    pub fn new(seed: u64) -> Self {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x51a7_c0de_f00d_cafe);
        let mut catalog = Vec::with_capacity(OBJECT_COUNT);
        let mut objects = BTreeMap::new();

        for idx in 0..OBJECT_COUNT {
            let key = format!("obj-{idx:02}");
            let len = match idx {
                0 => 4 * 1024,
                1 => 128 * 1024,
                _ => rng.random_range(2048..=8192),
            };
            let data = deterministic_bytes(idx as u64, len, seed);
            let crc = Checksum::Crc64Nvme(crc_checksum(CrcAlgorithm::Crc64Nvme, &data));
            objects.insert(key.clone(), data.clone());
            catalog.push(CatalogEntry { key, data, crc });
        }

        for extra in [
            "fault-overload",
            "fault-stall",
            "coalesce-ok",
            "coalesce-cancel",
            "coalesce-conflict",
            "dl-fast-ok",
        ] {
            let salt = xxh3_64(extra.as_bytes());
            objects.insert(extra.to_owned(), deterministic_bytes(salt, 16 * 1024, seed));
        }
        objects.insert(
            HOLD_PAGE_OBJECT.to_owned(),
            Bytes::from(vec![0x5au8; PAGE_SIZE as usize]),
        );
        objects.insert(
            HOLD_CAP_OBJECT.to_owned(),
            Bytes::from(vec![0xa5u8; HOLD_CAP_BYTES as usize]),
        );

        let mut p0 = vec![0x3cu8; PAGE_SIZE as usize];
        let tail_start = PAGE_SIZE as usize - 8192;
        for (offset, byte) in p0[tail_start..].iter_mut().enumerate() {
            let mix = (offset as u64).wrapping_mul(17).wrapping_add(seed);
            *byte = (mix ^ (mix >> 8)) as u8;
        }
        let multi_page_p0 = Bytes::from(p0);
        let multi_page_p1 = deterministic_bytes(0xface_b00c, MULTI_PAGE_TAIL_BYTES as usize, seed);

        Self {
            catalog,
            objects,
            multi_page_p0,
            multi_page_p1,
            pod_boots: std::array::from_fn(|_| AtomicU64::new(0)),
            pod_next_conn_id: std::array::from_fn(|_| AtomicU64::new(1)),
            pod_accepts: std::array::from_fn(|_| AtomicU64::new(0)),
            pod_active_conn_ids: std::array::from_fn(|_| Mutex::new(BTreeSet::new())),
            pod_graceful_drains: std::array::from_fn(|_| AtomicU64::new(0)),
            pod_path_conns: std::array::from_fn(|_| Mutex::new(BTreeMap::new())),
            pod_fetch_hits: std::array::from_fn(|_| [AtomicU64::new(0), AtomicU64::new(0)]),
            pod_stats_hits: std::array::from_fn(|_| AtomicU64::new(0)),
            replica_reads: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            replica_hedge_reads: std::array::from_fn(|_| {
                std::array::from_fn(|_| AtomicU64::new(0))
            }),
            replica_hedge_completions: std::array::from_fn(|_| {
                std::array::from_fn(|_| AtomicU64::new(0))
            }),
            replica_overlapped_hedges: std::array::from_fn(|_| AtomicU64::new(0)),
            replica_completions: std::array::from_fn(|_| {
                std::array::from_fn(|_| AtomicU64::new(0))
            }),
            inflight_object_reads: std::array::from_fn(|_| Mutex::new(BTreeMap::new())),
            object_reads: Mutex::new(BTreeMap::new()),
            object_delays_ms: Mutex::new(BTreeMap::new()),
            fail_multi_page1_pod: Mutex::new(None),
            download_gate: Mutex::new(None),
            download_gate_entered: AtomicUsize::new(0),
            replica_faults: Mutex::new([ReplicaFault::Healthy { latency_ms: 4 }; 3]),
            drain_notifies: std::array::from_fn(|_| Notify::new()),
            bounces: BounceQueue::default(),
            chaos_start: Notify::new(),
            chaos_started: AtomicBool::new(false),
            nemesis_status: AtomicU8::new(NemesisStatus::Running as u8),
            chaos_done: Notify::new(),
            chaos_finished: AtomicBool::new(false),
            client0_converged_notify: Notify::new(),
            client0_converged: AtomicBool::new(false),
            client_chaos: Mutex::new([
                ChaosClientSummary::default(),
                ChaosClientSummary::default(),
            ]),
            transcript: Mutex::new(Vec::new()),
        }
    }

    pub fn log(&self, line: impl Into<String>) {
        self.transcript.lock().push(line.into());
    }

    pub fn all_pods_booted(&self) -> bool {
        self.pod_boots
            .iter()
            .all(|b| b.load(Ordering::Acquire) >= 1)
    }

    pub fn boot_count(&self, pod_idx: usize) -> u64 {
        self.pod_boots[pod_idx].load(Ordering::Acquire)
    }

    pub fn accept_count(&self, pod_idx: usize) -> u64 {
        self.pod_accepts[pod_idx].load(Ordering::Relaxed)
    }

    pub fn active_conn_ids(&self, pod_idx: usize) -> BTreeSet<u64> {
        self.pod_active_conn_ids[pod_idx].lock().clone()
    }

    pub fn graceful_drains(&self, pod_idx: usize) -> u64 {
        self.pod_graceful_drains[pod_idx].load(Ordering::Relaxed)
    }

    pub fn conn_ids_for_path(&self, pod_idx: usize, path: &str) -> Vec<u64> {
        self.pod_path_conns[pod_idx]
            .lock()
            .get(path)
            .cloned()
            .unwrap_or_default()
    }

    pub fn record_http_request(&self, pod_idx: usize, conn_id: u64, path: &str) {
        if path == STATS_PATH {
            self.pod_stats_hits[pod_idx].fetch_add(1, Ordering::Relaxed);
        } else if path.starts_with("/fetch/bulk/") {
            self.pod_fetch_hits[pod_idx][0].fetch_add(1, Ordering::Relaxed);
            self.pod_path_conns[pod_idx]
                .lock()
                .entry(path.to_owned())
                .or_default()
                .push(conn_id);
        } else if path.starts_with("/fetch/fast/") {
            self.pod_fetch_hits[pod_idx][1].fetch_add(1, Ordering::Relaxed);
            self.pod_path_conns[pod_idx]
                .lock()
                .entry(path.to_owned())
                .or_default()
                .push(conn_id);
        }
    }

    pub fn fetch_hits(&self, priority: Priority) -> [u64; 3] {
        let p = usize::from(matches!(priority, Priority::High));
        std::array::from_fn(|i| self.pod_fetch_hits[i][p].load(Ordering::Relaxed))
    }

    pub fn stats_hits(&self, pod_idx: usize) -> u64 {
        self.pod_stats_hits[pod_idx].load(Ordering::Relaxed)
    }

    pub fn replica_reads_for(&self, replica_idx: usize) -> u64 {
        (0..3)
            .map(|pod| self.replica_reads[pod][replica_idx].load(Ordering::Relaxed))
            .sum()
    }

    pub fn pod_replica_reads(&self, pod_idx: usize) -> u64 {
        (0..3)
            .map(|r| self.replica_reads[pod_idx][r].load(Ordering::Relaxed))
            .sum()
    }

    pub fn pod_replica_reads_by_replica(&self, pod_idx: usize) -> [u64; 3] {
        std::array::from_fn(|r| self.replica_reads[pod_idx][r].load(Ordering::Relaxed))
    }

    pub fn pod_hedge_reads_total(&self, pod_idx: usize) -> u64 {
        (0..3)
            .map(|r| self.replica_hedge_reads[pod_idx][r].load(Ordering::Relaxed))
            .sum()
    }

    pub fn pod_hedge_completions_total(&self, pod_idx: usize) -> u64 {
        (0..3)
            .map(|r| self.replica_hedge_completions[pod_idx][r].load(Ordering::Relaxed))
            .sum()
    }

    pub fn pod_overlapped_hedges(&self, pod_idx: usize) -> u64 {
        self.replica_overlapped_hedges[pod_idx].load(Ordering::Relaxed)
    }

    pub fn pod_replica_completions_for(&self, pod_idx: usize, replica_idx: usize) -> u64 {
        self.replica_completions[pod_idx][replica_idx].load(Ordering::Relaxed)
    }

    pub fn object_read_count(&self, key: &str) -> u64 {
        self.object_reads.lock().get(key).copied().unwrap_or(0)
    }

    pub fn set_object_delay_ms(&self, key: impl Into<String>, delay_ms: u64) {
        self.object_delays_ms.lock().insert(key.into(), delay_ms);
    }

    pub fn clear_object_delays(&self) {
        self.object_delays_ms.lock().clear();
    }

    pub fn set_replica_fault(&self, replica_idx: usize, fault: ReplicaFault) {
        self.replica_faults.lock()[replica_idx] = fault;
    }

    pub fn reset_replica_faults(&self) {
        *self.replica_faults.lock() = [ReplicaFault::Healthy { latency_ms: 4 }; 3];
    }

    pub fn replica_fault(&self, replica_idx: usize) -> ReplicaFault {
        self.replica_faults.lock()[replica_idx]
    }

    pub fn trigger_graceful_drain(&self, pod_idx: usize) {
        self.drain_notifies[pod_idx].notify_waiters();
    }

    pub fn nemesis_status(&self) -> NemesisStatus {
        match self.nemesis_status.load(Ordering::Acquire) {
            0 => NemesisStatus::Running,
            1 => NemesisStatus::Completed,
            2 => NemesisStatus::Failed,
            other => unreachable!("invalid NemesisStatus discriminant: {other}"),
        }
    }

    pub fn set_nemesis_status(&self, status: NemesisStatus) {
        self.nemesis_status.store(status as u8, Ordering::Release);
    }

    pub fn is_nemesis_done(&self) -> bool {
        self.nemesis_status() != NemesisStatus::Running
    }

    pub fn multi_page_expected_straddle(&self, half_window: usize) -> Bytes {
        let mut out = Vec::with_capacity(half_window * 2);
        let p0_start = PAGE_SIZE as usize - half_window;
        out.extend_from_slice(&self.multi_page_p0[p0_start..]);
        out.extend_from_slice(&self.multi_page_p1[..half_window]);
        Bytes::from(out)
    }
}

pub fn deterministic_bytes(salt: u64, len: usize, seed: u64) -> Bytes {
    let mut buf = vec![0u8; len];
    for (offset, byte) in buf.iter_mut().enumerate() {
        let mix = salt
            .wrapping_mul(31)
            .wrapping_add(offset as u64)
            .wrapping_add(seed);
        *byte = (mix ^ (mix >> 8)) as u8;
    }
    Bytes::from(buf)
}

#[derive(Debug, Clone)]
struct SimBackend {
    pod_idx: usize,
    state: Arc<ClusterState>,
}

impl SimBackend {
    fn resolve_object(&self, object: &str, range: &std::ops::Range<u64>) -> Option<(Bytes, u64)> {
        if object == MULTI_PAGE_OBJECT || object == MULTI_PAGE_RESET_OBJECT {
            let data = if range.start < PAGE_SIZE {
                let end = range.end.min(PAGE_SIZE);
                self.state
                    .multi_page_p0
                    .slice(range.start as usize..end as usize)
            } else {
                let local_start = (range.start - PAGE_SIZE) as usize;
                let local_end = (range.end.min(MULTI_PAGE_SIZE) - PAGE_SIZE) as usize;
                self.state.multi_page_p1.slice(local_start..local_end)
            };
            return Some((data, MULTI_PAGE_SIZE));
        }

        if let Some(data) = self.state.objects.get(object) {
            let object_size = data.len() as u64;
            let end = range.end.min(object_size);
            if range.start >= end {
                return Some((Bytes::new(), object_size));
            }
            return Some((data.slice(range.start as usize..end as usize), object_size));
        }

        if object.starts_with("skew-")
            || object.starts_with("spill-")
            || object.starts_with("dl-hold-")
            || object.starts_with("net-load-")
        {
            let size = if object.starts_with("net-load-") {
                64 * 1024
            } else {
                8 * 1024
            };
            let data = deterministic_bytes(xxh3_64(object.as_bytes()), size, 0x55aa);
            let object_size = data.len() as u64;
            let end = range.end.min(object_size);
            if range.start >= end {
                return Some((Bytes::new(), object_size));
            }
            return Some((data.slice(range.start as usize..end as usize), object_size));
        }

        None
    }
}

impl Backend for SimBackend {
    type Config = ();
    type Replica = usize;
    type Request = ();

    fn resolve_replica(&self, name: &ReplicaName) -> Option<usize> {
        REPLICAS.iter().position(|&r| r == name.as_ref())
    }

    fn prepare_request(&self, _request: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        Ok(())
    }

    fn read(
        &self,
        request: ReadRequest<'_, Self>,
    ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send {
        let pod_idx = self.pod_idx;
        let replica_idx = *request.replica;
        let object = request.object.as_ref().to_owned();
        let range = request.range.clone();
        let is_hedge = request.is_hedge;
        let backend = self.clone();

        async move {
            let state = &backend.state;
            let _inflight_guard =
                InflightReadGuard::enter(state, pod_idx, object.clone(), is_hedge);
            state.replica_reads[pod_idx][replica_idx].fetch_add(1, Ordering::Relaxed);
            if is_hedge {
                state.replica_hedge_reads[pod_idx][replica_idx].fetch_add(1, Ordering::Relaxed);
            } else {
                *state.object_reads.lock().entry(object.clone()).or_insert(0) += 1;
            }

            if object == "dl-hold-0" || object == "dl-hold-1" {
                let gate = state.download_gate.lock().clone();
                if let Some(notify) = gate {
                    state.download_gate_entered.fetch_add(1, Ordering::Release);
                    notify.notified().await;
                }
            }

            if object == MULTI_PAGE_RESET_OBJECT && range.start >= PAGE_SIZE {
                let fail_this_pod = {
                    let mut guard = state.fail_multi_page1_pod.lock();
                    if *guard == Some(usize::MAX) {
                        *guard = Some(pod_idx);
                    }
                    *guard == Some(pod_idx)
                };
                if fail_this_pod {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                    return Err(DownloadError::Overloaded(
                        "simulated mid-stream page-1 failure".to_owned(),
                    ));
                }
            }

            let extra_delay = state.object_delays_ms.lock().get(&object).copied();
            if let Some(delay_ms) = extra_delay {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }

            match state.replica_fault(replica_idx) {
                ReplicaFault::Healthy { latency_ms } => {
                    if latency_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(latency_ms)).await;
                    }
                }
                ReplicaFault::Overloaded => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    return Err(DownloadError::Overloaded(
                        "simulated replica overload".to_owned(),
                    ));
                }
                ReplicaFault::Missing => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    return Err(DownloadError::NoSuchKey);
                }
                ReplicaFault::Stall {
                    delay_ms,
                    partial_bytes,
                } => {
                    if partial_bytes > 0 {
                        request.received_headers(partial_bytes as u64);
                        request.received_bytes(partial_bytes);
                    }
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    return Err(DownloadError::Overloaded(
                        "simulated replica stall".to_owned(),
                    ));
                }
            }

            let Some((slice, object_size)) = backend.resolve_object(&object, &range) else {
                return Err(DownloadError::NoSuchKey);
            };
            if slice.is_empty() {
                return Err(DownloadError::RangeNotSatisfied {
                    requested: range,
                    object_size: Some(object_size),
                });
            }
            if object != HOLD_PAGE_OBJECT
                && object != HOLD_CAP_OBJECT
                && object != MULTI_PAGE_OBJECT
                && object != MULTI_PAGE_RESET_OBJECT
            {
                let len = slice.len();
                request.received_headers(len as u64);
                let first_chunk = len / 2;
                request.received_bytes(first_chunk);
                request.received_bytes(len - first_chunk);
            }
            state.replica_completions[pod_idx][replica_idx].fetch_add(1, Ordering::Relaxed);
            if is_hedge {
                state.replica_hedge_completions[pod_idx][replica_idx]
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(ObjectPiece::new(1_700_000_000, slice, object_size))
        }
    }
}

struct InflightReadGuard {
    state: Arc<ClusterState>,
    pod_idx: usize,
    object: String,
}

impl InflightReadGuard {
    fn enter(state: &Arc<ClusterState>, pod_idx: usize, object: String, is_hedge: bool) -> Self {
        let mut inflight = state.inflight_object_reads[pod_idx].lock();
        let entry = inflight.entry(object.clone()).or_insert(0);
        if is_hedge && *entry >= 1 {
            state.replica_overlapped_hedges[pod_idx].fetch_add(1, Ordering::Relaxed);
        }
        *entry += 1;
        Self {
            state: Arc::clone(state),
            pod_idx,
            object,
        }
    }
}

impl Drop for InflightReadGuard {
    fn drop(&mut self) {
        let mut inflight = self.state.inflight_object_reads[self.pod_idx].lock();
        if let Some(count) = inflight.get_mut(&self.object) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inflight.remove(&self.object);
            }
        }
    }
}

struct ConnGuard {
    pod_conns: Arc<AtomicUsize>,
    state: Arc<ClusterState>,
    pod_idx: usize,
    conn_id: u64,
}

impl ConnGuard {
    fn new(
        pod_conns: Arc<AtomicUsize>,
        state: Arc<ClusterState>,
        pod_idx: usize,
        conn_id: u64,
    ) -> Self {
        pod_conns.fetch_add(1, Ordering::Relaxed);
        state.pod_active_conn_ids[pod_idx].lock().insert(conn_id);
        Self {
            pod_conns,
            state,
            pod_idx,
            conn_id,
        }
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.pod_conns.fetch_sub(1, Ordering::Relaxed);
        self.state.pod_active_conn_ids[self.pod_idx]
            .lock()
            .remove(&self.conn_id);
    }
}

async fn call_router<S>(
    router: &mut S,
    req: Request<axum::body::Body>,
) -> Result<axum::response::Response, Infallible>
where
    S: axum::ServiceExt<
            Request<axum::body::Body>,
            Response = axum::response::Response,
            Error = Infallible,
        >,
{
    std::future::poll_fn(|cx| router.poll_ready(cx)).await?;
    router.call(req).await
}

pub async fn run_cachey_pod(
    pod_idx: usize,
    state: Arc<ClusterState>,
    limits: PodLimits,
) -> turmoil::Result {
    let active_conns = Arc::new(AtomicUsize::new(0));
    state.pod_active_conn_ids[pod_idx].lock().clear();
    let backend = SimBackend {
        pod_idx,
        state: Arc::clone(&state),
    };
    let service = CacheyService::from_config(ServiceConfig {
        cache: CacheConfig {
            memory_size: ByteSize::mib(96),
            high_priority_memory_percent: 50,
            disk_cache: None,
            ttl: None,
        },
        download_limits: limits.download,
        response_limits: limits.response,
        backends: vec![
            RegisteredBackend::new("bulk", backend.clone()).with_priority(Priority::Normal),
            RegisteredBackend::new("fast", backend).with_priority(Priority::High),
        ],
    })
    .expect("valid CacheyService config")
    .with_connection_counter({
        let counter = Arc::clone(&active_conns);
        move || counter.load(Ordering::Relaxed)
    });
    let router = service.into_router();

    let listener = turmoil::net::TcpListener::bind(("0.0.0.0", POD_PORT)).await?;
    state.pod_boots[pod_idx].fetch_add(1, Ordering::Release);

    loop {
        let (stream, _peer) = listener.accept().await?;
        let conn_id = state.pod_next_conn_id[pod_idx].fetch_add(1, Ordering::Relaxed);
        state.pod_accepts[pod_idx].fetch_add(1, Ordering::Relaxed);
        let router = router.clone();
        let state = Arc::clone(&state);
        let active_conns = Arc::clone(&active_conns);
        tokio::spawn(async move {
            let _guard = ConnGuard::new(active_conns, Arc::clone(&state), pod_idx, conn_id);
            let svc_state = Arc::clone(&state);
            let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                let mut router = router.clone();
                let state = Arc::clone(&svc_state);
                async move {
                    state.record_http_request(pod_idx, conn_id, req.uri().path());
                    call_router(&mut router, req.map(axum::body::Body::new)).await
                }
            });
            let drain = state.drain_notifies[pod_idx].notified();
            let mut conn = pin!(
                server_h2::Builder::new(TokioExecutor::new())
                    .timer(TokioTimer::new())
                    .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
                    .serve_connection(TokioIo::new(stream), svc)
            );
            tokio::select! {
                biased;
                _ = &mut conn => {}
                () = drain => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                    state.pod_graceful_drains[pod_idx].fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }
}

pub fn pod_endpoint(pod_idx: usize) -> Endpoint {
    format!("{}:{POD_PORT}", POD_NAMES[pod_idx])
        .parse()
        .expect("valid pod endpoint")
}

pub fn all_endpoints() -> Arc<Endpoints> {
    Arc::new(Endpoints::new((0..3).map(pod_endpoint)))
}

pub async fn turmoil_connector(endpoint: Endpoint) -> io::Result<turmoil::net::TcpStream> {
    turmoil::net::TcpStream::connect(endpoint.as_str()).await
}

pub fn build_client(
    endpoints_rx: watch::Receiver<Arc<Endpoints>>,
    load_bounds: LoadBounds,
) -> CacheyClient {
    build_client_with_config(
        endpoints_rx,
        ClientConfig {
            tls: TlsMode::Plaintext,
            timeouts: Timeouts {
                connect: Duration::from_millis(250),
                fetch: Duration::from_millis(1200),
                stats: Duration::from_millis(250),
            },
            load_bounds,
            idle_conn_timeout: Duration::from_secs(30),
            ..ClientConfig::default()
        },
    )
}

pub fn build_client_with_config(
    endpoints_rx: watch::Receiver<Arc<Endpoints>>,
    config: ClientConfig,
) -> CacheyClient {
    CacheyClient::new_with_connector(config, endpoints_rx, turmoil_connector)
        .expect("valid CacheyClient config")
}

pub fn default_sim_load_bounds() -> LoadBounds {
    LoadBounds {
        network_bps: None,
        normal_response_memory_utilization: 0.80,
        high_response_memory_utilization: 0.95,
        stats_freshness: Duration::from_secs(20),
        stats_poll_interval: Duration::from_secs(5),
    }
}

pub fn make_profiles() -> (Profile, Profile) {
    let bulk = Profile::new("bulk", REPLICAS)
        .expect("bulk profile")
        .with_backend("bulk")
        .expect("bulk backend")
        .with_priority(Priority::Normal);
    let fast = Profile::new("fast", REPLICAS)
        .expect("fast profile")
        .with_backend("fast")
        .expect("fast backend")
        .with_priority(Priority::High);
    (bulk, fast)
}

pub fn spill_pool_config() -> PoolConfig {
    PoolConfig {
        max_conns: 3,
        spill_streams: 2,
        ..PoolConfig::normal()
    }
}

pub async fn wait_for_pods(state: &ClusterState) {
    while !state.all_pods_booted() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub async fn wait_for_stats_polls(
    state: &ClusterState,
    pod_idx: usize,
    count: u64,
    poll_interval: Duration,
) {
    tokio::time::sleep(Duration::from_millis(80)).await;
    let target = state.stats_hits(pod_idx) + count;
    let deadline = tokio::time::Instant::now() + poll_interval.saturating_mul(count as u32 + 2);
    while state.stats_hits(pod_idx) < target {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {count} /stats polls on {}",
            POD_NAMES[pod_idx]
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
}

pub async fn wait_for_boot(state: &ClusterState, pod_idx: usize, expected_boot: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while state.boot_count(pod_idx) < expected_boot {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {} boot {expected_boot}",
            POD_NAMES[pod_idx]
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub async fn raw_h2_request(
    pod_idx: usize,
    req: Request<Empty<Bytes>>,
    stream_window: Option<u32>,
) -> (
    http::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    let addr = format!("{}:{POD_PORT}", POD_NAMES[pod_idx]);
    let stream = turmoil::net::TcpStream::connect(addr)
        .await
        .expect("raw h2 tcp connect");
    let mut builder = client_h2::Builder::new(TokioExecutor::new());
    builder.timer(TokioTimer::new());
    if let Some(window) = stream_window {
        builder
            .initial_stream_window_size(window)
            .initial_connection_window_size(window);
    }
    let (mut sender, conn) = builder
        .handshake(TokioIo::new(stream))
        .await
        .expect("raw h2 handshake");
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.expect("raw h2 request");
    (resp, driver)
}

pub async fn fetch_raw_stats(pod_idx: usize) -> Stats {
    let req = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{}:{POD_PORT}{STATS_PATH}",
            POD_NAMES[pod_idx]
        ))
        .body(Empty::new())
        .expect("stats request");
    let (resp, driver) = raw_h2_request(pod_idx, req, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("stats body")
        .to_bytes();
    driver.abort();
    serde_json::from_slice(&body).expect("valid Stats JSON")
}

pub async fn try_hold_normal_response(
    pod_idx: usize,
    object: &str,
    size: u64,
) -> Option<(
    http::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
)> {
    let addr = format!("{}:{POD_PORT}", POD_NAMES[pod_idx]);
    let stream = turmoil::net::TcpStream::connect(addr).await.ok()?;
    let mut builder = client_h2::Builder::new(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .initial_stream_window_size(4096)
        .initial_connection_window_size(4096);
    let (mut sender, conn) = builder.handshake(TokioIo::new(stream)).await.ok()?;
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{}:{POD_PORT}/fetch/bulk/{object}",
            POD_NAMES[pod_idx]
        ))
        .header(RANGE, format!("bytes=0-{}", size - 1))
        .header(&C0_BACKEND, "bulk")
        .header(&C0_REPLICA, "r0")
        .header(&C0_OBJECT_SIZE, HeaderValue::from(size))
        .body(Empty::<Bytes>::new())
        .expect("hold request");
    let resp = sender.send_request(req).await.ok()?;
    if resp.status() != StatusCode::PARTIAL_CONTENT {
        driver.abort();
        return None;
    }
    Some((resp, driver))
}

pub async fn hold_normal_response(
    pod_idx: usize,
    object: &str,
    size: u64,
) -> (
    http::Response<hyper::body::Incoming>,
    tokio::task::JoinHandle<()>,
) {
    let req = Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_2)
        .uri(format!(
            "http://{}:{POD_PORT}/fetch/bulk/{object}",
            POD_NAMES[pod_idx]
        ))
        .header(RANGE, format!("bytes=0-{}", size - 1))
        .header(&C0_BACKEND, "bulk")
        .header(&C0_REPLICA, "r0")
        .header(&C0_OBJECT_SIZE, HeaderValue::from(size))
        .body(Empty::new())
        .expect("hold request");
    let (resp, driver) = raw_h2_request(pod_idx, req, Some(4096)).await;
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    (resp, driver)
}

pub async fn wait_until_response_memory_clear(pod_idx: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let stats = fetch_raw_stats(pod_idx).await;
        if stats.response_memory_utilization.normal == 0.0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} response memory did not clear: {stats:?}",
            POD_NAMES[pod_idx]
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

pub fn parse_c0_status_cached_at(headers: &http::HeaderMap) -> u32 {
    let raw = headers
        .get(&C0_STATUS)
        .expect("C0-Status header present")
        .to_str()
        .expect("valid C0-Status header");
    raw.rsplit(';')
        .next()
        .expect("cached_at segment")
        .trim()
        .parse()
        .expect("numeric cached_at")
}

#[derive(Debug, Clone)]
pub struct PodKeySets {
    pub bulk: [Vec<usize>; 3],
    pub fast: [Vec<usize>; 3],
    pub bulk_owner: Vec<usize>,
    pub fast_owner: Vec<usize>,
}

pub async fn discover_primary_key_sets(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
) -> PodKeySets {
    let mut bulk_sets: [Vec<usize>; 3] = Default::default();
    let mut fast_sets: [Vec<usize>; 3] = Default::default();
    let mut bulk_owner = Vec::with_capacity(state.catalog.len());
    let mut fast_owner = Vec::with_capacity(state.catalog.len());

    for (idx, entry) in state.catalog.iter().enumerate() {
        let len = entry.data.len() as u64;
        let digest = xxh3_64(&entry.data);
        let hints = FetchHints {
            object_size: Some(len),
            checksum: Some(entry.crc),
            exact: idx % 3 == 0,
        };

        let before_bulk = state.fetch_hits(Priority::Normal);
        let got = client
            .fetch_verified::<_, Xxh3Digest>(bulk, &entry.key, 0..len, &digest, hints)
            .await
            .expect("warmup bulk fetch");
        assert_eq!(got, entry.data);
        let pod_b = diff_single_pod(before_bulk, state.fetch_hits(Priority::Normal));
        bulk_sets[pod_b].push(idx);
        bulk_owner.push(pod_b);

        let before_fast = state.fetch_hits(Priority::High);
        let got_fast = client
            .fetch_verified::<_, Xxh3Digest>(fast, &entry.key, 0..len, &digest, hints)
            .await
            .expect("warmup fast fetch");
        assert_eq!(got_fast, entry.data);
        let pod_f = diff_single_pod(before_fast, state.fetch_hits(Priority::High));
        fast_sets[pod_f].push(idx);
        fast_owner.push(pod_f);
    }

    for pod in 0..3 {
        assert!(bulk_sets[pod].len() >= 10, "pod {pod} bulk keys too few");
        assert!(fast_sets[pod].len() >= 10, "pod {pod} fast keys too few");
    }

    PodKeySets {
        bulk: bulk_sets,
        fast: fast_sets,
        bulk_owner,
        fast_owner,
    }
}

pub fn diff_single_pod(before: [u64; 3], after: [u64; 3]) -> usize {
    let mut matched = None;
    for i in 0..3 {
        let delta = after[i].saturating_sub(before[i]);
        if delta > 0 {
            assert_eq!(delta, 1, "expected 1 hit on pod {i}, got {delta}");
            assert!(matched.is_none(), "expected single pod hit, got multiple");
            matched = Some(i);
        }
    }
    matched.expect("expected exactly one pod hit")
}

pub async fn count_hits_on_pod(
    state: &ClusterState,
    client: &CacheyClient,
    profile: &Profile,
    key_indices: &[usize],
    target_pod: usize,
) -> usize {
    let mut on_target = 0;
    for &idx in key_indices {
        let entry = &state.catalog[idx];
        let before = state.fetch_hits(profile.priority());
        let got = client
            .fetch_verified::<_, Xxh3Digest>(
                profile,
                &entry.key,
                0..entry.data.len() as u64,
                &xxh3_64(&entry.data),
                FetchHints::default(),
            )
            .await
            .expect("probe fetch");
        assert_eq!(got, entry.data);
        if diff_single_pod(before, state.fetch_hits(profile.priority())) == target_pod {
            on_target += 1;
        }
    }
    on_target
}
