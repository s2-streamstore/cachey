use std::{
    collections::{BTreeMap, VecDeque},
    convert::Infallible,
    fmt::Write as _,
    future::Future,
    io,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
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
    CacheyClient, ClientConfig, ClientError, Digest, Endpoint, Endpoints, FetchHints, LoadBounds,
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
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
};
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

const SEED_ENV: &str = "CACHEY_DST_SEED";
const POD_NAMES: [&str; 3] = ["cachey-0", "cachey-1", "cachey-2"];
const CLIENT_NAMES: [&str; 2] = ["client-0", "client-1"];
const REPLICAS: [&str; 3] = ["r0", "r1", "r2"];
const POD_PORT: u16 = 4242;
const HOLD_PAGE_OBJECT: &str = "hold-page";
const HOLD_CAP_OBJECT: &str = "hold-cap";
const HOLD_CAP_BYTES: u64 = 256 * 1024;
const OBJECT_COUNT: usize = 60;
const CHAOS_ROUNDS: usize = 12;
const CHAOS_WORKERS: usize = 4;
const CHAOS_OPS_PER_WORKER: usize = 16;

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

#[derive(Default)]
struct Xxh3Digest(Xxh3);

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
enum ReplicaFault {
    Healthy { latency_ms: u64 },
    Overloaded,
    Missing,
    Stall { delay_ms: u64, partial_bytes: usize },
}

#[derive(Debug, Clone)]
struct CatalogEntry {
    key: String,
    data: Bytes,
    crc: Checksum,
}

#[derive(Debug, Default)]
struct BounceQueue {
    pending: Mutex<VecDeque<usize>>,
}

impl BounceQueue {
    fn request(&self, pod_idx: usize) {
        self.pending.lock().push_back(pod_idx);
    }

    fn pop(&self) -> Option<usize> {
        self.pending.lock().pop_front()
    }
}

#[derive(Debug, Default)]
struct ChaosClientSummary {
    ok: u64,
    transient_err: u64,
}

#[derive(Debug)]
struct ClusterState {
    catalog: Vec<CatalogEntry>,
    objects: BTreeMap<String, Bytes>,
    pod_boots: [AtomicU64; 3],
    pod_active_conns: [AtomicUsize; 3],
    pod_fetch_hits: [[AtomicU64; 2]; 3],
    pod_stats_hits: [AtomicU64; 3],
    replica_reads: [[AtomicU64; 3]; 3],
    replica_faults: Mutex<[ReplicaFault; 3]>,
    bounces: BounceQueue,
    chaos_start: Notify,
    chaos_started: AtomicBool,
    chaos_done: Notify,
    chaos_finished: AtomicBool,
    client_chaos: Mutex<[ChaosClientSummary; 2]>,
    transcript: Mutex<Vec<String>>,
}

impl ClusterState {
    fn new(seed: u64) -> Self {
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
            let mut buf = vec![0u8; len];
            for (offset, byte) in buf.iter_mut().enumerate() {
                let mix = (idx as u64)
                    .wrapping_mul(31)
                    .wrapping_add(offset as u64)
                    .wrapping_add(seed);
                *byte = (mix ^ (mix >> 8)) as u8;
            }
            let data = Bytes::from(buf);
            let crc = Checksum::Crc64Nvme(crc_checksum(CrcAlgorithm::Crc64Nvme, &data));
            objects.insert(key.clone(), data.clone());
            catalog.push(CatalogEntry { key, data, crc });
        }

        for extra in ["fault-overload", "fault-stall"] {
            let data = Bytes::from(vec![extra.as_bytes()[6]; 12 * 1024]);
            objects.insert(extra.to_owned(), data);
        }
        objects.insert(
            HOLD_PAGE_OBJECT.to_owned(),
            Bytes::from(vec![0x5au8; PAGE_SIZE as usize]),
        );
        objects.insert(
            HOLD_CAP_OBJECT.to_owned(),
            Bytes::from(vec![0xa5u8; HOLD_CAP_BYTES as usize]),
        );

        Self {
            catalog,
            objects,
            pod_boots: std::array::from_fn(|_| AtomicU64::new(0)),
            pod_active_conns: std::array::from_fn(|_| AtomicUsize::new(0)),
            pod_fetch_hits: std::array::from_fn(|_| [AtomicU64::new(0), AtomicU64::new(0)]),
            pod_stats_hits: std::array::from_fn(|_| AtomicU64::new(0)),
            replica_reads: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            replica_faults: Mutex::new([ReplicaFault::Healthy { latency_ms: 4 }; 3]),
            bounces: BounceQueue::default(),
            chaos_start: Notify::new(),
            chaos_started: AtomicBool::new(false),
            chaos_done: Notify::new(),
            chaos_finished: AtomicBool::new(false),
            client_chaos: Mutex::new([
                ChaosClientSummary::default(),
                ChaosClientSummary::default(),
            ]),
            transcript: Mutex::new(Vec::new()),
        }
    }

    fn log(&self, line: impl Into<String>) {
        self.transcript.lock().push(line.into());
    }

    fn all_pods_booted(&self) -> bool {
        self.pod_boots
            .iter()
            .all(|b| b.load(Ordering::Acquire) >= 1)
    }

    fn boot_count(&self, pod_idx: usize) -> u64 {
        self.pod_boots[pod_idx].load(Ordering::Acquire)
    }

    fn record_http_request(&self, pod_idx: usize, path: &str) {
        if path == STATS_PATH {
            self.pod_stats_hits[pod_idx].fetch_add(1, Ordering::Relaxed);
        } else if path.starts_with("/fetch/bulk/") {
            self.pod_fetch_hits[pod_idx][0].fetch_add(1, Ordering::Relaxed);
        } else if path.starts_with("/fetch/fast/") {
            self.pod_fetch_hits[pod_idx][1].fetch_add(1, Ordering::Relaxed);
        }
    }

    fn fetch_hits(&self, priority: Priority) -> [u64; 3] {
        let p = usize::from(matches!(priority, Priority::High));
        std::array::from_fn(|i| self.pod_fetch_hits[i][p].load(Ordering::Relaxed))
    }

    fn stats_hits(&self, pod_idx: usize) -> u64 {
        self.pod_stats_hits[pod_idx].load(Ordering::Relaxed)
    }

    fn replica_reads_for(&self, replica_idx: usize) -> u64 {
        (0..3)
            .map(|pod| self.replica_reads[pod][replica_idx].load(Ordering::Relaxed))
            .sum()
    }

    fn pod_replica_reads(&self, pod_idx: usize) -> u64 {
        (0..3)
            .map(|r| self.replica_reads[pod_idx][r].load(Ordering::Relaxed))
            .sum()
    }

    fn set_replica_fault(&self, replica_idx: usize, fault: ReplicaFault) {
        self.replica_faults.lock()[replica_idx] = fault;
    }

    fn reset_replica_faults(&self) {
        *self.replica_faults.lock() = [ReplicaFault::Healthy { latency_ms: 4 }; 3];
    }

    fn replica_fault(&self, replica_idx: usize) -> ReplicaFault {
        self.replica_faults.lock()[replica_idx]
    }
}

#[derive(Debug, Clone)]
struct SimBackend {
    pod_idx: usize,
    state: Arc<ClusterState>,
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
        let state = Arc::clone(&self.state);

        async move {
            state.replica_reads[pod_idx][replica_idx].fetch_add(1, Ordering::Relaxed);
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
                        let half = partial_bytes / 2;
                        request.received_bytes(half);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        request.received_bytes(partial_bytes - half);
                    }
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    return Err(DownloadError::Overloaded(
                        "simulated replica stall".to_owned(),
                    ));
                }
            }

            let Some(data) = state.objects.get(&object) else {
                return Err(DownloadError::NoSuchKey);
            };
            let object_size = data.len() as u64;
            let end = range.end.min(object_size);
            if range.start >= end {
                return Err(DownloadError::RangeNotSatisfied {
                    requested: range,
                    object_size: Some(object_size),
                });
            }
            let slice = data.slice(range.start as usize..end as usize);
            if object != HOLD_PAGE_OBJECT && object != HOLD_CAP_OBJECT {
                let len = slice.len();
                request.received_headers(len as u64);
                let first_chunk = len / 2;
                request.received_bytes(first_chunk);
                request.received_bytes(len - first_chunk);
            }
            Ok(ObjectPiece::new(1_700_000_000, slice, object_size))
        }
    }
}

struct ConnGuard {
    pod_conns: Arc<AtomicUsize>,
    state: Arc<ClusterState>,
    pod_idx: usize,
}

impl ConnGuard {
    fn new(pod_conns: Arc<AtomicUsize>, state: Arc<ClusterState>, pod_idx: usize) -> Self {
        let count = pod_conns.fetch_add(1, Ordering::Relaxed) + 1;
        state.pod_active_conns[pod_idx].store(count, Ordering::Relaxed);
        Self {
            pod_conns,
            state,
            pod_idx,
        }
    }
}

impl Drop for ConnGuard {
    fn drop(&mut self) {
        let prev = self.pod_conns.fetch_sub(1, Ordering::Relaxed);
        self.state.pod_active_conns[self.pod_idx].store(prev.saturating_sub(1), Ordering::Relaxed);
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

async fn run_cachey_pod(pod_idx: usize, state: Arc<ClusterState>) -> turmoil::Result {
    let active_conns = Arc::new(AtomicUsize::new(0));
    state.pod_active_conns[pod_idx].store(0, Ordering::Relaxed);
    let backend = SimBackend {
        pod_idx,
        state: Arc::clone(&state),
    };
    let service = CacheyService::from_config(ServiceConfig {
        cache: CacheConfig {
            memory_size: ByteSize::mib(64),
            high_priority_memory_percent: 50,
            disk_cache: None,
            ttl: None,
        },
        download_limits: DownloadLimits {
            replica_timeout: Duration::from_millis(600),
            download_timeout: Duration::from_millis(1800),
            hedge_budget_percent: 25,
            max_inflight_requests: 64,
            max_inflight_bytes: 4 * PAGE_SIZE,
            high_priority_reserve_percent: 50,
        },
        response_limits: ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE + 2 * HOLD_CAP_BYTES,
            admission_timeout: Duration::from_millis(500),
            high_priority_reserve_percent: 50,
        },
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
        let router = router.clone();
        let state = Arc::clone(&state);
        let active_conns = Arc::clone(&active_conns);
        tokio::spawn(async move {
            let _guard = ConnGuard::new(active_conns, Arc::clone(&state), pod_idx);
            let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                let mut router = router.clone();
                let state = Arc::clone(&state);
                async move {
                    state.record_http_request(pod_idx, req.uri().path());
                    call_router(&mut router, req.map(axum::body::Body::new)).await
                }
            });
            let _ = server_h2::Builder::new(TokioExecutor::new())
                .timer(TokioTimer::new())
                .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
                .serve_connection(TokioIo::new(stream), svc)
                .await;
        });
    }
}

fn pod_endpoint(pod_idx: usize) -> Endpoint {
    format!("{}:{POD_PORT}", POD_NAMES[pod_idx])
        .parse()
        .expect("valid pod endpoint")
}

fn all_endpoints() -> Arc<Endpoints> {
    Arc::new(Endpoints::new((0..3).map(pod_endpoint)))
}

async fn turmoil_connector(endpoint: Endpoint) -> io::Result<turmoil::net::TcpStream> {
    turmoil::net::TcpStream::connect(endpoint.as_str()).await
}

fn build_client(
    endpoints_rx: watch::Receiver<Arc<Endpoints>>,
    load_bounds: LoadBounds,
) -> CacheyClient {
    CacheyClient::new_with_connector(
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
        endpoints_rx,
        turmoil_connector,
    )
    .expect("valid CacheyClient config")
}

fn default_sim_load_bounds() -> LoadBounds {
    LoadBounds {
        network_bps: None,
        normal_response_memory_utilization: 0.80,
        high_response_memory_utilization: 0.95,
        stats_freshness: Duration::from_secs(20),
        stats_poll_interval: Duration::from_secs(5),
    }
}

fn make_profiles() -> (Profile, Profile) {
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

async fn wait_for_pods(state: &ClusterState) {
    while !state.all_pods_booted() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_stats_polls(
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

async fn wait_for_boot(state: &ClusterState, pod_idx: usize, expected_boot: u64) {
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

async fn raw_h2_request(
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

async fn fetch_raw_stats(pod_idx: usize) -> Stats {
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

async fn hold_normal_response(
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

fn parse_c0_status_cached_at(headers: &http::HeaderMap) -> u32 {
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

struct PodKeySets {
    bulk: [Vec<usize>; 3],
    fast: [Vec<usize>; 3],
}

fn diff_single_pod(before: [u64; 3], after: [u64; 3]) -> usize {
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

async fn count_hits_on_pod(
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

async fn phase1_steady_state_and_streaming_ingress(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    fast: &Profile,
) -> PodKeySets {
    verify_unix_epoch_memory_hit(state).await;

    let mut bulk_sets: [Vec<usize>; 3] = Default::default();
    let mut fast_sets: [Vec<usize>; 3] = Default::default();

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
            .expect("phase1 bulk fetch");
        assert_eq!(got, entry.data);
        bulk_sets[diff_single_pod(before_bulk, state.fetch_hits(Priority::Normal))].push(idx);

        let before_fast = state.fetch_hits(Priority::High);
        let got_fast = client
            .fetch_verified::<_, Xxh3Digest>(fast, &entry.key, 0..len, &digest, hints)
            .await
            .expect("phase1 fast fetch");
        assert_eq!(got_fast, entry.data);
        fast_sets[diff_single_pod(before_fast, state.fetch_hits(Priority::High))].push(idx);
    }

    for pod in 0..3 {
        assert!(bulk_sets[pod].len() >= 10, "pod {pod} bulk keys too few");
        assert!(fast_sets[pod].len() >= 10, "pod {pod} fast keys too few");
    }

    verify_ranges_and_conclusive_errors(state, client, bulk).await;
    verify_backend_replica_fallbacks_and_partial_ingress(state, client, bulk).await;

    state.log(format!(
        "phase1: ok t={}ms bulk_counts=[{},{},{}] fast_counts=[{},{},{}]",
        turmoil::elapsed().as_millis(),
        bulk_sets[0].len(),
        bulk_sets[1].len(),
        bulk_sets[2].len(),
        fast_sets[0].len(),
        fast_sets[1].len(),
        fast_sets[2].len(),
    ));
    PodKeySets {
        bulk: bulk_sets,
        fast: fast_sets,
    }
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
    assert!(
        cached_at >= 1,
        "expected clamped cached_at >= 1 at UNIX_EPOCH, got {cached_at}"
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

    let r2_before = state.replica_reads_for(2);
    let partial_bytes = 256 * 1024;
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

async fn phase2a_damped_weighted_routing(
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

    state.log(format!(
        "phase2a: ok t={}ms kept=(early={kept_early},deep={kept_deep},post_fail={kept_after_transient_fail})/{total_bulk0} fast_kept={fast_kept}/{}",
        turmoil::elapsed().as_millis(),
        keys.fast[0].len(),
    ));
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

async fn wait_until_response_memory_clear(pod_idx: usize) {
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

async fn phase2b_streaming_ingress_network_bps_shedding(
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

    state.log(format!(
        "phase2b: ok t={}ms net_shed bulk={bulk_kept}/{} fast={fast_kept}/{}",
        turmoil::elapsed().as_millis(),
        keys.bulk[0].len(),
        keys.fast[0].len(),
    ));
}

async fn phase3_partitions_and_packet_holds(
    state: &ClusterState,
    client: &CacheyClient,
    bulk: &Profile,
    keys: &PodKeySets,
) {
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

    state.log(format!(
        "phase3: ok t={}ms part_peer={} hold_peer={}",
        turmoil::elapsed().as_millis(),
        POD_NAMES[peer_pod],
        POD_NAMES[hold_peer],
    ));
}

async fn phase4_bounce_and_endpoint_churn(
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

    state.log(format!(
        "phase4: ok t={}ms cachey0_boots={}",
        turmoil::elapsed().as_millis(),
        state.boot_count(0),
    ));
}

#[derive(Default)]
struct ChaosFaultCounts {
    partitions: u32,
    holds: u32,
    bounces: u32,
    endpoint_churns: u32,
    replica_faults: u32,
}

async fn run_nemesis(
    seed: u64,
    state: Arc<ClusterState>,
    endpoints_txs: [watch::Sender<Arc<Endpoints>>; 2],
) -> ChaosFaultCounts {
    let mut rng = StdRng::seed_from_u64(seed ^ 0xdead_beef_baad_f00d);
    let mut counts = ChaosFaultCounts::default();

    for _round in 0..CHAOS_ROUNDS {
        let action = rng.random_range(0..5u8);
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
                counts.holds += 1;
                turmoil::hold(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
                tokio::time::sleep(Duration::from_millis(rng.random_range(260..=420))).await;
                turmoil::release(CLIENT_NAMES[client_idx], POD_NAMES[pod_idx]);
            }
            2 => {
                counts.bounces += 1;
                let next_boot = state.boot_count(pod_idx) + 1;
                state.bounces.request(pod_idx);
                wait_for_boot(&state, pod_idx, next_boot).await;
                tokio::time::sleep(Duration::from_millis(rng.random_range(220..=380))).await;
            }
            3 => {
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

async fn run_chaos_workload(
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

async fn verify_full_convergence(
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
        "phase5: chaos c0=(ok={},err={}) c1=(ok={},err={}) faults=(part={},hold={},bounce={},churn={},replica={})",
        chaos[0].ok,
        chaos[0].transient_err,
        chaos[1].ok,
        chaos[1].transient_err,
        faults.partitions,
        faults.holds,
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
        phase2b_streaming_ingress_network_bps_shedding(&state_c0, &bulk, &fast, &keys).await;
        phase3_partitions_and_packet_holds(&state_c0, &client, &bulk, &keys).await;
        phase4_bounce_and_endpoint_churn(&state_c0, &client, &ep0_tx, &bulk, &fast, &keys).await;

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
