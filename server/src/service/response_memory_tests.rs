use std::{
    collections::HashMap,
    future::ready,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::http::StatusCode;
use bytes::Bytes;
use bytesize::ByteSize;
use http_body_util::BodyExt as _;

use super::{
    CacheTier, CacheyService, PAGE_SIZE, Priority, RegisteredBackend, ResponseLimits, ServiceConfig,
};
use crate::{
    cache::{CacheConfig, DiskCacheConfig, DiskCapacity},
    object_store::{
        Backend, DownloadError, DownloadLimits, ObjectPiece, PrepareRequest, ReadRequest,
    },
    types::ReplicaName,
};

#[derive(Debug)]
struct MapBackend {
    objects: HashMap<String, Bytes>,
    calls: Arc<AtomicUsize>,
}

impl MapBackend {
    fn new(objects: impl IntoIterator<Item = (String, Bytes)>) -> (Self, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                objects: objects.into_iter().collect(),
                calls: Arc::clone(&calls),
            },
            calls,
        )
    }
}

impl Backend for MapBackend {
    type Config = ();
    type Replica = ();
    type Request = ();

    fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
        Some(())
    }

    fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        Ok(())
    }

    fn read(
        &self,
        request: ReadRequest<'_, Self>,
    ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let Some(object) = self.objects.get(&**request.object) else {
            return ready(Err(DownloadError::NoSuchKey));
        };
        let object_size = object.len() as u64;
        let end = request.range.end.min(object_size);
        if request.range.start >= end {
            return ready(Err(DownloadError::RangeNotSatisfied {
                requested: request.range.clone(),
                object_size: Some(object_size),
            }));
        }
        ready(Ok(ObjectPiece::new(
            1_700_000_000,
            object.slice(request.range.start as usize..end as usize),
            object_size,
        )))
    }
}

#[derive(Debug)]
struct GatedMapBackend {
    objects: HashMap<String, Bytes>,
    gate_key: Option<String>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    calls: Arc<AtomicUsize>,
}

impl Backend for GatedMapBackend {
    type Config = ();
    type Replica = ();
    type Request = ();

    fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
        Some(())
    }

    fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        Ok(())
    }

    async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let data = self.objects.get(&**request.object).unwrap().clone();
        if self
            .gate_key
            .as_deref()
            .is_none_or(|gate| &**request.object == gate)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        let end = request.range.end.min(data.len() as u64);
        Ok(ObjectPiece::new(
            1_700_000_000,
            data.slice(request.range.start as usize..end as usize),
            data.len() as u64,
        ))
    }
}

#[derive(Debug)]
struct Page1GatedBackend {
    objects: HashMap<String, Bytes>,
    release_p1: Arc<tokio::sync::Notify>,
    p1_released: Arc<AtomicBool>,
    p1_calls: Arc<AtomicUsize>,
}

impl Backend for Page1GatedBackend {
    type Config = ();
    type Replica = ();
    type Request = ();

    fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
        Some(())
    }

    fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        Ok(())
    }

    async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
        let data = self.objects.get(&**request.object).unwrap().clone();
        if request.range.start >= PAGE_SIZE {
            self.p1_calls.fetch_add(1, Ordering::Relaxed);
            while !self.p1_released.load(Ordering::Acquire) {
                let notified = self.release_p1.notified();
                if self.p1_released.load(Ordering::Acquire) {
                    break;
                }
                notified.await;
            }
        }
        let end = request.range.end.min(data.len() as u64);
        Ok(ObjectPiece::new(
            1_700_000_000,
            data.slice(request.range.start as usize..end as usize),
            data.len() as u64,
        ))
    }
}

async fn spawn_http2_service_with_config(
    config: ServiceConfig,
) -> (CacheyService, SocketAddr, axum_server::Handle<SocketAddr>) {
    let server_handle = axum_server::Handle::<SocketAddr>::new();
    let service = CacheyService::new(config, server_handle.clone()).unwrap();
    let app = service.clone().into_router();
    let serve_handle = server_handle.clone();
    tokio::spawn(async move {
        let mut server =
            axum_server::bind(SocketAddr::from(([127, 0, 0, 1], 0))).handle(serve_handle);
        server
            .http_builder()
            .http2()
            .max_concurrent_streams(1024)
            .max_pending_accept_reset_streams(1024);
        server
            .acceptor(axum_server::accept::TcpConfigAcceptor::new(
                axum_server::accept::TcpSocketConfig::new().nodelay(true),
            ))
            .serve(app.into_make_service())
            .await
            .unwrap();
    });
    let addr = server_handle.listening().await.unwrap();
    (service, addr, server_handle)
}

async fn spawn_http2_backend_service<B: Backend>(
    backend: B,
    memory_size: ByteSize,
    response_limits: ResponseLimits,
) -> (CacheyService, SocketAddr, axum_server::Handle<SocketAddr>) {
    spawn_http2_service_with_config(ServiceConfig {
        backends: vec![RegisteredBackend::new("s3", backend)],
        cache: CacheConfig {
            memory_size,
            ..CacheConfig::default()
        },
        download_limits: DownloadLimits {
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        },
        response_limits,
    })
    .await
}

fn h2_req(
    method: http::Method,
    addr: SocketAddr,
    kind: &str,
    key: &str,
    start: usize,
    end_inclusive: usize,
    object_size: Option<usize>,
) -> http::Request<http_body_util::Empty<Bytes>> {
    let mut builder = http::Request::builder()
        .method(method)
        .uri(format!("http://{addr}/fetch/{kind}/{key}"))
        .version(http::Version::HTTP_2)
        .header(
            http::header::RANGE,
            format!("bytes={start}-{end_inclusive}"),
        )
        .header("c0-replica", "bucket");
    if let Some(size) = object_size {
        builder = builder.header("c0-object-size", size.to_string());
    }
    builder.body(http_body_util::Empty::new()).unwrap()
}

fn h2_get_req(
    addr: SocketAddr,
    kind: &str,
    key: &str,
    start: usize,
    end_inclusive: usize,
    object_size: Option<usize>,
) -> http::Request<http_body_util::Empty<Bytes>> {
    h2_req(
        http::Method::GET,
        addr,
        kind,
        key,
        start,
        end_inclusive,
        object_size,
    )
}

async fn spawn_http2_map_service(
    objects: impl IntoIterator<Item = (String, Bytes)>,
    memory_size: ByteSize,
    response_limits: ResponseLimits,
) -> (
    CacheyService,
    SocketAddr,
    axum_server::Handle<SocketAddr>,
    Arc<AtomicUsize>,
) {
    let (backend, calls) = MapBackend::new(objects);
    let (service, addr, server_handle) =
        spawn_http2_backend_service(backend, memory_size, response_limits).await;
    (service, addr, server_handle, calls)
}

async fn connect_http2_client(
    addr: SocketAddr,
    stream_window: u32,
    conn_window: u32,
) -> (
    hyper::client::conn::http2::SendRequest<http_body_util::Empty<Bytes>>,
    tokio::task::JoinHandle<()>,
) {
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (sender, conn) =
        hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
            .adaptive_window(false)
            .initial_stream_window_size(stream_window)
            .initial_connection_window_size(conn_window)
            .handshake(hyper_util::rt::TokioIo::new(stream))
            .await
            .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    (sender, driver)
}

async fn wait_for_reserved_bytes(service: &CacheyService, expected: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let total = || {
        service.response_admission.reserved_bytes(Priority::Normal)
            + service.response_admission.reserved_bytes(Priority::High)
    };
    while total() != expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for reserved_bytes == {expected}, got {}",
            total()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn entry_request_metric(kind: &str, typ: &str) -> u64 {
    let snapshot = crate::metrics::render();
    let text = std::str::from_utf8(&snapshot).unwrap();
    let prefix = format!("cachey_entry_requests_total{{kind=\"{kind}\",type=\"{typ}\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or("0")
        .parse()
        .unwrap()
}

async fn wait_for_entry_access(kind: &str, expected: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while entry_request_metric(kind, "access") < expected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for access >= {expected} on {kind}, got {}",
            entry_request_metric(kind, "access")
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn response_memory_waits(service: &CacheyService, priority: Priority) -> u64 {
    let snapshot = service.metrics_text();
    let prefix = format!(
        "cachey_response_memory_waits_total{{priority=\"{}\"}} ",
        priority.as_label()
    );
    std::str::from_utf8(&snapshot)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap()
        .parse()
        .unwrap()
}

async fn fetch_stats_json(addr: SocketAddr) -> serde_json::Value {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("http://{addr}/stats"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn http2_slow_pipelined_clients_bound_response_memory_and_return_503() {
    crate::metrics::ensure_installed();
    let seg_size = 8 * 1024 * 1024usize;
    let objects: Vec<(String, Bytes)> = (0u8..4)
        .map(|idx| (format!("seg-{idx}"), Bytes::from(vec![idx + 1; seg_size])))
        .collect();
    let (service, addr, server_handle, calls) = spawn_http2_map_service(
        objects.clone(),
        ByteSize::mib(16),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let make_req = |method: http::Method, key: &str| {
        h2_req(
            method,
            addr,
            "h2-slow-bound",
            key,
            0,
            seg_size - 1,
            Some(seg_size),
        )
    };

    let r0 = client
        .send_request(make_req(http::Method::GET, "seg-0"))
        .await
        .unwrap();
    let r1 = client
        .send_request(make_req(http::Method::GET, "seg-1"))
        .await
        .unwrap();
    assert_eq!(r0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let (r2, r3) = tokio::join!(
        client.send_request(make_req(http::Method::GET, "seg-2")),
        client.send_request(make_req(http::Method::GET, "seg-3")),
    );
    assert_eq!(r2.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(r3.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let metrics_bytes = service.metrics_text();
    let metrics_text = std::str::from_utf8(&metrics_bytes).unwrap();
    for expected in [
        format!("cachey_response_memory_bytes{{priority=\"normal\"}} {PAGE_SIZE}\n"),
        format!("cachey_response_memory_limit_bytes{{priority=\"normal\"}} {PAGE_SIZE}\n"),
        "cachey_response_memory_waits_total{priority=\"normal\"} ".to_owned(),
        "cachey_download_memory_bytes{priority=\"normal\"} 0\n".to_owned(),
        format!(
            "cachey_download_memory_limit_bytes{{priority=\"normal\"}} {}\n",
            DownloadLimits::default().max_inflight_bytes
        ),
        "cachey_fetch_requests_total{kind=\"h2-slow-bound\",method=\"GET\",status=\"failed:init:response_overloaded\"} 2\n".to_owned(),
    ] {
        assert!(
            metrics_text.contains(&expected),
            "missing {expected:?} in:\n{metrics_text}"
        );
    }

    let stats = fetch_stats_json(addr).await;
    assert_eq!(stats["response_memory_utilization"]["normal"], 1.0);
    assert_eq!(stats["response_memory_utilization"]["high"], 1.0);

    let head = client
        .send_request(make_req(http::Method::HEAD, "seg-2"))
        .await
        .unwrap();
    assert_eq!(head.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE
    );

    let b0 = r0.into_body().collect().await.unwrap().to_bytes();
    let b1 = r1.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(b0, objects[0].1);
    assert_eq!(b1, objects[1].1);
    wait_for_reserved_bytes(&service, 0).await;

    let stats = fetch_stats_json(addr).await;
    assert_eq!(stats["response_memory_utilization"]["normal"], 0.0);
    assert_eq!(stats["response_memory_utilization"]["high"], 0.0);

    for idx in [2usize, 3] {
        let resp = client
            .send_request(make_req(http::Method::GET, &objects[idx].0))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.into_body().collect().await.unwrap().to_bytes(),
            objects[idx].1
        );
    }
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_client_reset_releases_response_memory() {
    let seg_size = 8 * 1024 * 1024usize;
    let objects: Vec<(String, Bytes)> = (0u8..3)
        .map(|idx| (format!("seg-{idx}"), Bytes::from(vec![idx + 1; seg_size])))
        .collect();
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        objects.clone(),
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let make_req = |key: &str| h2_get_req(addr, "h2-reset", key, 0, seg_size - 1, Some(seg_size));

    let r0 = client.send_request(make_req("seg-0")).await.unwrap();
    let r1 = client.send_request(make_req("seg-1")).await.unwrap();
    assert_eq!(r0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    drop((r0, r1));
    wait_for_reserved_bytes(&service, 0).await;

    let r2 = client.send_request(make_req("seg-2")).await.unwrap();
    assert_eq!(r2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        r2.into_body().collect().await.unwrap().to_bytes(),
        objects[2].1
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_shared_hot_entry_deduplicates_response_memory() {
    let seg_size = 8 * 1024 * 1024usize;
    let data0 = Bytes::from(vec![0x11; seg_size]);
    let data1 = Bytes::from(vec![0x22; seg_size]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("hot".to_owned(), data0.clone()),
            ("other".to_owned(), data1.clone()),
        ],
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let make_req = |key: &str| h2_get_req(addr, "h2-shared", key, 0, seg_size - 1, Some(seg_size));

    let hot_0 = client.send_request(make_req("hot")).await.unwrap();
    let other = client.send_request(make_req("other")).await.unwrap();
    assert_eq!(hot_0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(other.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let hot_1 = client.send_request(make_req("hot")).await.unwrap();
    let hot_2 = client.send_request(make_req("hot")).await.unwrap();
    assert_eq!(hot_1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(hot_2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE
    );

    service.cache.evict_all_memory();
    assert_eq!(hot_0.into_body().collect().await.unwrap().to_bytes(), data0);
    assert_eq!(hot_1.into_body().collect().await.unwrap().to_bytes(), data0);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE
    );

    assert_eq!(hot_2.into_body().collect().await.unwrap().to_bytes(), data0);
    wait_for_reserved_bytes(&service, seg_size as u64).await;

    assert_eq!(other.into_body().collect().await.unwrap().to_bytes(), data1);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_small_slice_detaches_from_large_page_and_charges_slice_size() {
    let full_page = Bytes::from(vec![0xaa; PAGE_SIZE as usize]);
    let other_seg = Bytes::from(vec![0xbb; 8 * 1024 * 1024]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("big".to_owned(), full_page.clone()),
            ("other".to_owned(), other_seg.clone()),
        ],
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    // Tiny stream window keeps even a 4 KiB response stalled in h2 until read.
    let (mut client, driver) = connect_http2_client(addr, 1024, 65_535).await;

    let slice_resp = client
        .send_request(h2_get_req(addr, "h2-slice", "big", 0, 4095, None))
        .await
        .unwrap();
    assert_eq!(slice_resp.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 4096).await;

    let other_resp = client
        .send_request(h2_get_req(
            addr,
            "h2-slice",
            "other",
            0,
            other_seg.len() - 1,
            Some(other_seg.len()),
        ))
        .await
        .unwrap();
    assert_eq!(other_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        other_resp.into_body().collect().await.unwrap().to_bytes(),
        other_seg
    );
    wait_for_reserved_bytes(&service, 4096).await;

    assert_eq!(
        slice_resp.into_body().collect().await.unwrap().to_bytes(),
        full_page.slice(0..4096)
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_saturated_small_slice_falls_back_to_existing_entry_lease() {
    let full_page = Bytes::from(vec![0x55; PAGE_SIZE as usize]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [("hot".to_owned(), full_page.clone())],
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let make_req =
        |end_inclusive: usize| h2_get_req(addr, "h2-sat-slice", "hot", 0, end_inclusive, None);

    let first = client
        .send_request(make_req(PAGE_SIZE as usize - 1))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let full_dup = client
        .send_request(make_req(PAGE_SIZE as usize - 1))
        .await
        .unwrap();
    let med_slice = client
        .send_request(make_req(1024 * 1024 - 1))
        .await
        .unwrap();
    let small_slice = client.send_request(make_req(4095)).await.unwrap();
    assert_eq!(full_dup.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(med_slice.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(small_slice.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE
    );

    assert_eq!(
        small_slice.into_body().collect().await.unwrap().to_bytes(),
        full_page.slice(0..4096)
    );
    assert_eq!(
        med_slice.into_body().collect().await.unwrap().to_bytes(),
        full_page.slice(0..1024 * 1024)
    );
    assert_eq!(
        full_dup.into_body().collect().await.unwrap().to_bytes(),
        full_page
    );
    assert_eq!(
        first.into_body().collect().await.unwrap().to_bytes(),
        full_page
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_multi_page_stream_completes_within_single_page_response_budget() {
    let total_size = 2 * PAGE_SIZE as usize + 1024;
    let data = Bytes::from(
        (0..total_size)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [("multi".to_owned(), data.clone())],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(60),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 65_535, 65_535).await;

    let resp = client
        .send_request(h2_get_req(
            addr,
            "h2-multi",
            "multi",
            0,
            total_size - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);

    // Hold page 0 unread past admission_timeout so page 1 exercises StreamBudget's local slot.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(service.response_admission.reserved_bytes(Priority::Normal) <= PAGE_SIZE);

    let collected = resp.into_body().collect().await.unwrap();
    let trailers = collected
        .trailers()
        .cloned()
        .expect("multi-page HTTP/2 response includes trailers");
    assert_eq!(collected.to_bytes(), data);
    assert_eq!(trailers.get_all("c0-status").iter().count(), 2);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_multi_page_queued_request_does_not_enqueue_follow_up_page() {
    let single_page = Bytes::from(vec![0x11; PAGE_SIZE as usize]);
    let multi_page = Bytes::from(vec![0x22; 2 * PAGE_SIZE as usize]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("blocker".to_owned(), single_page),
            ("multi".to_owned(), multi_page.clone()),
        ],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(250),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let blocker = client
        .send_request(h2_get_req(
            addr,
            "h2-multi-gate",
            "blocker",
            0,
            PAGE_SIZE as usize - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let multi_fut = client.send_request(h2_get_req(
        addr,
        "h2-multi-gate",
        "multi",
        0,
        multi_page.len() - 1,
        None,
    ));
    let (multi_resp, observed_waiting) = tokio::join!(multi_fut, async {
        let enter_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while service.response_admission.waiting(Priority::Normal) == 0 {
            assert!(tokio::time::Instant::now() < enter_deadline);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let mut max_waiting = service.response_admission.waiting(Priority::Normal);
        let sample_deadline = tokio::time::Instant::now() + Duration::from_millis(80);
        while tokio::time::Instant::now() < sample_deadline {
            max_waiting = max_waiting.max(service.response_admission.waiting(Priority::Normal));
            if max_waiting > 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        max_waiting
    });
    assert_eq!(
        multi_resp.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(observed_waiting, 1);
    assert_eq!(service.response_admission.waiting(Priority::Normal), 0);

    drop(blocker);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_multi_page_stream_does_not_hang_behind_stalled_streams() {
    let obj_len = PAGE_SIZE as usize + 1024 * 1024;
    let obj_x = Bytes::from(vec![0x11; obj_len]);
    let obj_y = Bytes::from(vec![0x22; obj_len]);

    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("x".to_owned(), obj_x.clone()),
            ("y".to_owned(), obj_y.clone()),
        ],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 65_535, 1024 * 1024).await;

    let req = |key: &str, end_inclusive: usize| {
        h2_get_req(addr, "h2-liveness", key, 0, end_inclusive, None)
    };

    let stream_b = client
        .send_request(req("x", PAGE_SIZE as usize - 1))
        .await
        .unwrap();
    let stream_y = client.send_request(req("y", obj_len - 1)).await.unwrap();
    assert_eq!(stream_b.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(stream_y.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;
    assert_eq!(service.response_admission.waiting(Priority::Normal), 0);

    let stream_x = client.send_request(req("x", obj_len - 1)).await.unwrap();
    assert_eq!(stream_x.status(), StatusCode::SERVICE_UNAVAILABLE);

    drop((stream_b, stream_y));
    wait_for_reserved_bytes(&service, 0).await;
    driver.abort();
    server_handle.shutdown();

    let tail_len = 1024 * 1024u64;
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("x".to_owned(), obj_x.clone()),
            ("y".to_owned(), obj_y.clone()),
        ],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: 3 * PAGE_SIZE + tail_len,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 65_535, 1024 * 1024).await;

    let req = |key: &str, end_inclusive: usize| {
        h2_get_req(addr, "h2-liveness-3p", key, 0, end_inclusive, None)
    };

    let stream_b = client
        .send_request(req("x", PAGE_SIZE as usize - 1))
        .await
        .unwrap();
    let stream_y = client.send_request(req("y", obj_len - 1)).await.unwrap();
    assert_eq!(stream_b.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(stream_y.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 2 * PAGE_SIZE + tail_len).await;

    let stream_x = client.send_request(req("x", obj_len - 1)).await.unwrap();
    assert_eq!(stream_x.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 3 * PAGE_SIZE + tail_len).await;

    let x_body = tokio::time::timeout(Duration::from_secs(3), stream_x.into_body().collect())
        .await
        .expect("stream X must complete without stalling behind stream Y")
        .unwrap()
        .to_bytes();
    assert_eq!(x_body, obj_x);

    drop((stream_b, stream_y));
    wait_for_reserved_bytes(&service, 0).await;
    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_small_cross_page_slice_copies_instead_of_pinning_existing_page_lease() {
    let total_len = 2 * PAGE_SIZE as usize;
    let data = Bytes::from(
        (0..total_len)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let half = 1024usize;
    let cross_start = PAGE_SIZE as usize - half;
    let cross_end = PAGE_SIZE as usize + half;
    let budget_extra = (half * 2) as u64;
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [("obj".to_owned(), data.clone())],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE + budget_extra,
            admission_timeout: Duration::from_millis(200),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 512, 65_535).await;

    let kind = "h2-cross-copy";
    let full_p0 = client
        .send_request(h2_get_req(
            addr,
            kind,
            "obj",
            0,
            PAGE_SIZE as usize - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(full_p0.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let cross = client
        .send_request(h2_get_req(
            addr,
            kind,
            "obj",
            cross_start,
            cross_end - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(cross.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE + budget_extra).await;

    drop(full_p0);
    wait_for_reserved_bytes(&service, budget_extra).await;

    assert_eq!(
        cross.into_body().collect().await.unwrap().to_bytes(),
        data.slice(cross_start..cross_end)
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_stalled_small_cross_page_reads_bound_prefetched_backing_pages() {
    let total_len = 2 * PAGE_SIZE as usize;
    let objects: Vec<(String, Bytes)> = (0u8..5)
        .map(|idx| {
            let mut buf = vec![idx + 1; total_len];
            buf[PAGE_SIZE as usize - 2] = 0x90 + idx;
            buf[PAGE_SIZE as usize - 1] = 0xa0 + idx;
            buf[PAGE_SIZE as usize] = 0xb0 + idx;
            buf[PAGE_SIZE as usize + 1] = 0xc0 + idx;
            (format!("cross-{idx}"), Bytes::from(buf))
        })
        .collect();
    let release_p1 = Arc::new(tokio::sync::Notify::new());
    let p1_released = Arc::new(AtomicBool::new(false));
    let p1_calls = Arc::new(AtomicUsize::new(0));
    let (service, addr, server_handle) = spawn_http2_backend_service(
        Page1GatedBackend {
            objects: objects.iter().cloned().collect(),
            release_p1: Arc::clone(&release_p1),
            p1_released: Arc::clone(&p1_released),
            p1_calls: Arc::clone(&p1_calls),
        },
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE,
            admission_timeout: Duration::from_millis(200),
            ..ResponseLimits::default()
        },
    )
    .await;
    // A 1-byte stream window lets the first byte arrive while stalling page 0's second byte
    // until the client drains the body.
    let (mut client, driver) = connect_http2_client(addr, 1, 256 * 1024).await;

    let start = PAGE_SIZE as usize - 2;
    let end = PAGE_SIZE as usize + 1;
    let mut responses = Vec::new();
    for (key, _) in &objects {
        let resp = client
            .send_request(h2_get_req(addr, "h2-cross-stall", key, start, end, None))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        responses.push(resp);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while p1_calls.load(Ordering::Relaxed) < 1 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(p1_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE + 5 * 4
    );

    p1_released.store(true, Ordering::Release);
    release_p1.notify_waiters();
    wait_for_reserved_bytes(&service, 5 * 4 + 2).await;
    assert_eq!(p1_calls.load(Ordering::Relaxed), 1);

    for (resp, (_, data)) in responses.into_iter().zip(&objects) {
        assert_eq!(
            resp.into_body().collect().await.unwrap().to_bytes(),
            data.slice(start..=end)
        );
    }
    assert_eq!(p1_calls.load(Ordering::Relaxed), 5);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_coalesced_misses_share_single_exact_lease_without_holding_response_budget() {
    crate::metrics::ensure_installed();
    let blocker_data = Bytes::from(vec![0x11; PAGE_SIZE as usize]);
    let shared_page = Bytes::from(vec![0x33; PAGE_SIZE as usize]);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let (service, addr, server_handle) = spawn_http2_backend_service(
        GatedMapBackend {
            objects: [
                ("blocker".to_owned(), blocker_data),
                ("shared".to_owned(), shared_page.clone()),
            ]
            .into_iter()
            .collect(),
            gate_key: Some("shared".to_owned()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        },
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

    let kind = "h2-coalesced";
    let full_end = PAGE_SIZE as usize - 1;
    let blocker = client
        .send_request(h2_get_req(addr, kind, "blocker", 0, full_end, None))
        .await
        .unwrap();
    assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let (mut c0, mut c1, mut c2, mut c3) = (
        client.clone(),
        client.clone(),
        client.clone(),
        client.clone(),
    );
    let make_req = || h2_get_req(addr, kind, "shared", 0, full_end, None);
    let (r0, r1, r2, r3, ()) = tokio::join!(
        c0.send_request(make_req()),
        c1.send_request(make_req()),
        c2.send_request(make_req()),
        c3.send_request(make_req()),
        async {
            entered.notified().await;
            wait_for_entry_access(kind, 5).await;
            // Hold the backend past admission_timeout so coalesced misses prove zero response
            // bytes are reserved during downloads.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                service.response_admission.reserved_bytes(Priority::Normal),
                PAGE_SIZE
            );
            let active_metrics = service.metrics_text();
            let active_text = std::str::from_utf8(&active_metrics).unwrap();
            assert!(
                active_text.contains(&format!(
                    "cachey_download_memory_bytes{{priority=\"normal\"}} {PAGE_SIZE}\n"
                )),
                "{active_text}"
            );
            assert!(
                active_text.contains(&format!(
                    "cachey_download_memory_limit_bytes{{priority=\"normal\"}} {}\n",
                    DownloadLimits::default().max_inflight_bytes
                )),
                "{active_text}"
            );
            release.notify_one();
        }
    );

    let responses = [r0.unwrap(), r1.unwrap(), r2.unwrap(), r3.unwrap()];
    for resp in &responses {
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;

    let settled_metrics = service.metrics_text();
    let settled_text = std::str::from_utf8(&settled_metrics).unwrap();
    assert!(
        settled_text.contains("cachey_download_memory_bytes{priority=\"normal\"} 0\n"),
        "{settled_text}"
    );

    for resp in responses {
        assert_eq!(
            resp.into_body().collect().await.unwrap().to_bytes(),
            shared_page
        );
    }
    drop(blocker);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_cancelled_leader_hands_off_to_follower_without_leak() {
    let seg_size = 4 * 1024 * 1024usize;
    let data = Bytes::from(vec![0x88; seg_size]);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let (service, addr, server_handle) = spawn_http2_backend_service(
        GatedMapBackend {
            objects: [("obj".to_owned(), data.clone())].into_iter().collect(),
            gate_key: None,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        },
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_secs(2),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client_leader, driver_leader) = connect_http2_client(addr, 16 * 1024, 65_535).await;
    let (mut client_follower, driver_follower) =
        connect_http2_client(addr, 16 * 1024, 65_535).await;

    let leader_req = h2_get_req(addr, "h2-cancel", "obj", 0, seg_size - 1, Some(seg_size));
    let leader_task = tokio::spawn(async move { client_leader.send_request(leader_req).await });
    entered.notified().await;
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        0
    );

    let follower_fut = client_follower.send_request(h2_get_req(
        addr,
        "h2-cancel",
        "obj",
        0,
        seg_size - 1,
        Some(seg_size),
    ));
    let (follower_resp, ()) = tokio::join!(follower_fut, async {
        tokio::time::sleep(Duration::from_millis(25)).await;
        leader_task.abort();
        driver_leader.abort();
        tokio::time::sleep(Duration::from_millis(25)).await;
        release.notify_one();
    });

    let follower_resp = follower_resp.unwrap();
    assert_eq!(follower_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    wait_for_reserved_bytes(&service, seg_size as u64).await;
    assert_eq!(
        follower_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
        data
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver_follower.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_conflicting_object_size_between_leader_and_follower() {
    let seg_size = 4 * 1024 * 1024usize;
    let data = Bytes::from(vec![0x7a; seg_size]);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let (service, addr, server_handle) = spawn_http2_backend_service(
        GatedMapBackend {
            objects: [
                ("order-a".to_owned(), data.clone()),
                ("order-b".to_owned(), data.clone()),
            ]
            .into_iter()
            .collect(),
            gate_key: None,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        },
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_secs(2),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;
    let mut f_client = client.clone();

    let leader_bad = client.send_request(h2_get_req(
        addr,
        "h2-conflict",
        "order-a",
        0,
        1023,
        Some(1024),
    ));
    let (r_bad, r_good) = tokio::join!(leader_bad, async {
        entered.notified().await;
        let good_fut = f_client.send_request(h2_get_req(
            addr,
            "h2-conflict",
            "order-a",
            0,
            seg_size - 1,
            None,
        ));
        let (good_resp, ()) = tokio::join!(good_fut, async {
            tokio::time::sleep(Duration::from_millis(25)).await;
            release.notify_one();
        });
        good_resp
    });
    assert_eq!(r_bad.unwrap().status(), StatusCode::CONFLICT);
    let r_good = r_good.unwrap();
    assert_eq!(r_good.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r_good.into_body().collect().await.unwrap().to_bytes(), data);
    wait_for_reserved_bytes(&service, 0).await;

    let leader_good = client.send_request(h2_get_req(
        addr,
        "h2-conflict",
        "order-b",
        0,
        seg_size - 1,
        Some(seg_size),
    ));
    let (r_good, r_bad) = tokio::join!(leader_good, async {
        entered.notified().await;
        let bad_fut = f_client.send_request(h2_get_req(
            addr,
            "h2-conflict",
            "order-b",
            0,
            1023,
            Some(1024),
        ));
        let (bad_resp, ()) = tokio::join!(bad_fut, async {
            tokio::time::sleep(Duration::from_millis(25)).await;
            release.notify_one();
        });
        bad_resp
    });
    assert_eq!(r_bad.unwrap().status(), StatusCode::CONFLICT);
    let r_good = r_good.unwrap();
    assert_eq!(r_good.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r_good.into_body().collect().await.unwrap().to_bytes(), data);
    wait_for_reserved_bytes(&service, 0).await;
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_disk_cache_hit_reserves_and_releases_response_memory() {
    let dir = tempfile::tempdir().unwrap();
    let seg_size = 4 * 1024 * 1024usize;
    let seg_a = Bytes::from(vec![0xaa; seg_size]);
    let (backend, calls) = MapBackend::new([("a".to_owned(), seg_a.clone())]);
    let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
        backends: vec![RegisteredBackend::new("s3", backend)],
        cache: CacheConfig {
            memory_size: ByteSize::mib(32),
            disk_cache: Some(DiskCacheConfig {
                path: dir.path().to_path_buf(),
                capacity: DiskCapacity::Bytes(ByteSize::mib(256)),
                index_memory: None,
            }),
            ..CacheConfig::default()
        },
        download_limits: DownloadLimits {
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        },
        response_limits: ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_secs(1),
            ..ResponseLimits::default()
        },
    })
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let make_req = || h2_get_req(addr, "h2-disk", "a", 0, seg_size - 1, None);

    let initial = client.send_request(make_req()).await.unwrap();
    assert_eq!(initial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        initial.into_body().collect().await.unwrap().to_bytes(),
        seg_a
    );
    wait_for_reserved_bytes(&service, 0).await;
    service.cache.evict_all_memory();
    service.cache.flush_disk().await;
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let disk_resp = client.send_request(make_req()).await.unwrap();
    assert_eq!(disk_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    wait_for_reserved_bytes(&service, seg_size as u64).await;

    assert_eq!(
        disk_resp.into_body().collect().await.unwrap().to_bytes(),
        seg_a
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_error_responses_never_leak_response_memory() {
    let seg_size = 8 * 1024 * 1024usize;
    let data = Bytes::from(vec![0x42; seg_size]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("warm".to_owned(), data.clone()),
            ("cold".to_owned(), data.clone()),
            (
                "blocker".to_owned(),
                Bytes::from(vec![0x99; PAGE_SIZE as usize]),
            ),
        ],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_millis(80),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    assert_eq!(
        client
            .send_request(h2_get_req(addr, "h2-err", "cold", 0, 1023, Some(1024)))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    wait_for_reserved_bytes(&service, 0).await;

    assert_eq!(
        client
            .send_request(h2_req(
                http::Method::HEAD,
                addr,
                "h2-err",
                "warm",
                0,
                seg_size - 1,
                None,
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::PARTIAL_CONTENT
    );

    let blocker = client
        .send_request(h2_get_req(
            addr,
            "h2-err",
            "blocker",
            0,
            PAGE_SIZE as usize - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    assert_eq!(
        client
            .send_request(h2_get_req(
                addr,
                "h2-err",
                "warm",
                seg_size,
                seg_size + 1023,
                None,
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    assert_eq!(
        client
            .send_request(h2_get_req(addr, "h2-err", "warm", 0, 1023, Some(1024)))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        PAGE_SIZE
    );

    drop(blocker);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http1_and_exact_reads_reserve_and_release_response_memory() {
    let data = Bytes::from(vec![0x66; 4 * 1024 * 1024]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [("obj".to_owned(), data.clone())],
        ByteSize::mib(32),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_secs(1),
            ..ResponseLimits::default()
        },
    )
    .await;

    let (mut h2_client, h2_driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;
    let exact_len = 128 * 1024usize;
    let exact_req = http::Request::builder()
        .uri(format!("http://{addr}/fetch/h2-exact/obj"))
        .version(http::Version::HTTP_2)
        .header(http::header::RANGE, format!("bytes=0-{}", exact_len - 1))
        .header("c0-exact", "true")
        .header("c0-replica", "bucket")
        .body(http_body_util::Empty::new())
        .unwrap();
    let exact_resp = h2_client.send_request(exact_req).await.unwrap();
    assert_eq!(exact_resp.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, exact_len as u64).await;
    assert_eq!(
        exact_resp.into_body().collect().await.unwrap().to_bytes(),
        data.slice(0..exact_len)
    );
    wait_for_reserved_bytes(&service, 0).await;
    h2_driver.abort();

    let h1_client = reqwest::Client::builder().http1_only().build().unwrap();
    let h1_resp = h1_client
        .get(format!("http://{addr}/fetch/h1-exact/obj"))
        .header(http::header::RANGE, format!("bytes=0-{}", data.len() - 1))
        .header("c0-replica", "bucket")
        .send()
        .await
        .unwrap();
    assert_eq!(h1_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(h1_resp.bytes().await.unwrap(), data);
    wait_for_reserved_bytes(&service, 0).await;

    server_handle.shutdown();
}

#[tokio::test]
async fn http2_evicted_while_waiting_refetches_and_releases_response_memory() {
    let target_size = 8 * 1024 * 1024usize;
    let target_data = Bytes::from(vec![0x4e; target_size]);
    let (service, addr, server_handle, calls) = spawn_http2_map_service(
        [
            ("target".to_owned(), target_data.clone()),
            (
                "blocker".to_owned(),
                Bytes::from(vec![0x91; PAGE_SIZE as usize]),
            ),
        ],
        ByteSize::mib(64),
        ResponseLimits {
            max_inflight_bytes: PAGE_SIZE,
            admission_timeout: Duration::from_secs(2),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

    let kind = "h2-evict-refetch";
    assert_eq!(
        client
            .send_request(h2_req(
                http::Method::HEAD,
                addr,
                kind,
                "target",
                0,
                target_size - 1,
                None,
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::PARTIAL_CONTENT
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let blocker = client
        .send_request(h2_get_req(
            addr,
            kind,
            "blocker",
            0,
            PAGE_SIZE as usize - 1,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, PAGE_SIZE).await;

    let mut c2 = client.clone();
    let waiting_get = c2.send_request(h2_get_req(addr, kind, "target", 0, target_size - 1, None));
    let (resp, ()) = tokio::join!(waiting_get, async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.response_admission.waiting(Priority::Normal) == 0 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        service.cache.evict_all_memory();
        drop(blocker);
    });

    let resp = resp.unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(
        resp.into_body().collect().await.unwrap().to_bytes(),
        target_data
    );
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_queued_waiters_wake_when_sibling_attaches_shared_lease() {
    crate::metrics::ensure_installed();
    let full_page = Bytes::from(vec![0x6e; PAGE_SIZE as usize]);
    let (service, addr, server_handle, _) = spawn_http2_map_service(
        [
            ("b0".to_owned(), full_page.clone()),
            ("b1".to_owned(), full_page.clone()),
            ("hot".to_owned(), full_page.clone()),
        ],
        ByteSize::gib(1),
        ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE,
            admission_timeout: Duration::from_secs(2),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

    let kind = "h2-wake-sibling";
    let end = PAGE_SIZE as usize - 1;
    assert_eq!(
        client
            .send_request(h2_req(http::Method::HEAD, addr, kind, "hot", 0, end, None))
            .await
            .unwrap()
            .status(),
        StatusCode::PARTIAL_CONTENT
    );

    let b0 = client
        .send_request(h2_get_req(addr, kind, "b0", 0, end, None))
        .await
        .unwrap();
    let b1 = client
        .send_request(h2_get_req(addr, kind, "b1", 0, end, None))
        .await
        .unwrap();
    assert_eq!(b0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(b1.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;

    let waits_before = response_memory_waits(&service, Priority::Normal);

    let (mut c1, mut c2) = (client.clone(), client);
    let h1_fut = c1.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
    let h2_fut = c2.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
    let (h1, h2, ()) = tokio::join!(h1_fut, h2_fut, async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.response_admission.waiting(Priority::Normal) < 2 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(service.response_admission.waiting(Priority::Normal), 2);
        drop(b0);
    });

    let h1 = h1.unwrap();
    let h2 = h2.unwrap();
    assert_eq!(h1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(h2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(service.response_admission.waiting(Priority::Normal), 0);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        2 * PAGE_SIZE
    );
    assert!(response_memory_waits(&service, Priority::Normal) >= waits_before + 2);

    for resp in [h1, h2] {
        assert_eq!(
            resp.into_body().collect().await.unwrap().to_bytes(),
            full_page
        );
    }
    drop(b1);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_evicted_queued_waiters_wake_when_sibling_refetches_and_attaches_lease() {
    let full_page = Bytes::from(vec![0x7c; PAGE_SIZE as usize]);
    let (service, addr, server_handle, calls) = spawn_http2_map_service(
        [
            ("b0".to_owned(), full_page.clone()),
            ("b1".to_owned(), full_page.clone()),
            ("hot".to_owned(), full_page.clone()),
        ],
        ByteSize::gib(1),
        ResponseLimits {
            max_inflight_bytes: 2 * PAGE_SIZE,
            admission_timeout: Duration::from_secs(2),
            ..ResponseLimits::default()
        },
    )
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

    let kind = "h2-evict-wake-sibling";
    let end = PAGE_SIZE as usize - 1;
    assert_eq!(
        client
            .send_request(h2_req(http::Method::HEAD, addr, kind, "hot", 0, end, None))
            .await
            .unwrap()
            .status(),
        StatusCode::PARTIAL_CONTENT
    );

    let b0 = client
        .send_request(h2_get_req(addr, kind, "b0", 0, end, None))
        .await
        .unwrap();
    let b1 = client
        .send_request(h2_get_req(addr, kind, "b1", 0, end, None))
        .await
        .unwrap();
    assert_eq!(b0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(b1.status(), StatusCode::PARTIAL_CONTENT);
    wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;

    let (mut c1, mut c2) = (client.clone(), client);
    let h1_fut = c1.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
    let h2_fut = c2.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
    let (h1, h2, ()) = tokio::join!(h1_fut, h2_fut, async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.response_admission.waiting(Priority::Normal) < 2 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        service.cache.evict_all_memory();
        drop(b0);
    });

    let h1 = h1.unwrap();
    let h2 = h2.unwrap();
    assert_eq!(h1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(h2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    assert_eq!(service.response_admission.waiting(Priority::Normal), 0);
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::Normal),
        2 * PAGE_SIZE
    );

    for resp in [h1, h2] {
        assert_eq!(
            resp.into_body().collect().await.unwrap().to_bytes(),
            full_page
        );
    }
    drop(b1);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}

#[tokio::test]
async fn http2_high_priority_backend_isolated_from_normal_saturation_and_reports_stats_and_metrics()
{
    crate::metrics::ensure_installed();
    let page_len = PAGE_SIZE as usize;
    let page = |byte: u8| Bytes::from(vec![byte; page_len]);
    let (s3, s3_calls) = MapBackend::new((0u8..4).map(|i| (format!("bulk-{i}"), page(i + 1))));
    let (native, native_calls) =
        MapBackend::new((0u8..5).map(|i| (format!("ll-{i}"), page(i + 10))));
    let (n_cap, h_cap) = (3 * PAGE_SIZE, 4 * PAGE_SIZE);
    let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
        backends: vec![
            RegisteredBackend::new("s3", s3),
            RegisteredBackend::new("native", native)
                .with_cache_tier(CacheTier::MemoryOnly)
                .with_priority(Priority::High),
        ],
        cache: CacheConfig {
            memory_size: ByteSize::gib(1),
            ..CacheConfig::default()
        },
        download_limits: DownloadLimits {
            hedge_budget_percent: 0,
            max_inflight_bytes: h_cap,
            high_priority_reserve_percent: 25,
            ..DownloadLimits::default()
        },
        response_limits: ResponseLimits {
            max_inflight_bytes: h_cap,
            admission_timeout: Duration::from_millis(80),
            high_priority_reserve_percent: 25,
        },
    })
    .await;
    let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;
    let req = |backend: &str, key: &str| {
        let mut r = h2_get_req(addr, "prio-test", key, 0, page_len - 1, Some(page_len));
        r.headers_mut()
            .insert("c0-backend", backend.parse().unwrap());
        r
    };
    let util = || async { fetch_stats_json(addr).await["response_memory_utilization"].clone() };
    let full = serde_json::json!({ "normal": 1.0, "high": 1.0 });

    let mut bulk = Vec::new();
    for i in 0..3 {
        let resp = client
            .send_request(req("s3", &format!("bulk-{i}")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        bulk.push(resp);
    }
    wait_for_reserved_bytes(&service, n_cap).await;
    assert_eq!(s3_calls.load(Ordering::Relaxed), 3);
    let rej = client.send_request(req("s3", "bulk-3")).await.unwrap();
    assert_eq!(rej.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        util().await,
        serde_json::json!({ "normal": 1.0, "high": 0.75 })
    );

    let m = service.metrics_text();
    let text = std::str::from_utf8(&m).unwrap();
    for expected in [
        format!("cachey_response_memory_bytes{{priority=\"normal\"}} {n_cap}\n"),
        format!("cachey_response_memory_limit_bytes{{priority=\"normal\"}} {n_cap}\n"),
        "cachey_response_memory_bytes{priority=\"high\"} 0\n".to_owned(),
        format!("cachey_response_memory_limit_bytes{{priority=\"high\"}} {h_cap}\n"),
        format!("cachey_download_memory_limit_bytes{{priority=\"normal\"}} {n_cap}\n"),
        format!("cachey_download_memory_limit_bytes{{priority=\"high\"}} {h_cap}\n"),
    ] {
        assert!(text.contains(&expected), "missing {expected:?}");
    }

    let ll0 = client.send_request(req("native", "ll-0")).await.unwrap();
    assert_eq!(ll0.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(native_calls.load(Ordering::Relaxed), 1);
    assert_eq!(util().await, full);

    drop((bulk, ll0));
    wait_for_reserved_bytes(&service, 0).await;

    let mut ll_burst = Vec::new();
    for i in 1..=4 {
        let resp = client
            .send_request(req("native", &format!("ll-{i}")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        ll_burst.push(resp);
    }
    assert_eq!(
        service.response_admission.reserved_bytes(Priority::High),
        h_cap
    );
    let waits_before = response_memory_waits(&service, Priority::High);
    // `ll-0` is cached in RAM with no active lease, so it enters the High wait queue and times out.
    let rej_h = client.send_request(req("native", "ll-0")).await.unwrap();
    assert_eq!(rej_h.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response_memory_waits(&service, Priority::High) > waits_before);
    assert_eq!(util().await, full);
    drop(ll_burst);
    wait_for_reserved_bytes(&service, 0).await;

    driver.abort();
    server_handle.shutdown();
}
