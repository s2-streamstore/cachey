use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    ops::{Range, RangeInclusive},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use eyre::Result;
use foyer::Source;
use futures::{Stream, StreamExt, future::Either};
use parking_lot::Mutex;

mod metrics;
mod throughput;
pub use metrics::EntryRequestType;
pub use throughput::SlidingThroughput;
mod routes;

use crate::{
    cache::{CacheConfig, CacheKey, CacheValue, build_cache},
    object_store::{DownloadError, DownloadLimits, Downloader, RequestConfig},
    types::{BucketName, BucketNameSet, ObjectKey, ObjectKind, PageId},
};

pub const PAGE_SIZE: u64 = 16 * 1024 * 1024;

pub const MAX_RANGE_END: u64 = PAGE_SIZE * (PageId::MAX as u64 + 1);

/// Largest object size supported by the disk cache header (40-bit unsigned).
pub const MAX_OBJECT_SIZE: u64 = MAX_RANGE_END - 1;

fn page_id_for_byte_offset(byte_offset: u64) -> PageId {
    (byte_offset / PAGE_SIZE) as PageId
}

fn pagerange(byterange: &Range<u64>) -> RangeInclusive<PageId> {
    let first_page = page_id_for_byte_offset(byterange.start);
    let last_page = page_id_for_byte_offset(byterange.end - 1);
    first_page..=last_page
}

fn page_byterange(page_id: PageId) -> Range<u64> {
    let start = u64::from(page_id) * PAGE_SIZE;
    start..start + PAGE_SIZE
}

fn slice_entry_data(
    entry_start: u64,
    byterange: &Range<u64>,
    value: &CacheValue,
) -> Result<(Bytes, Range<u64>), ServiceError> {
    let range =
        byterange.start.max(entry_start)..byterange.end.min(entry_start + value.data.len() as u64);
    if range.is_empty() {
        return Err(ServiceError::Download(DownloadError::RangeNotSatisfied {
            requested: byterange.clone(),
            object_size: Some(value.object_size),
        }));
    }
    let start_offset = (range.start - entry_start) as usize;
    let end_offset = (range.end - entry_start) as usize;
    let data = value.data.slice(start_offset..end_offset);
    Ok((data, range))
}

#[derive(Debug)]
pub struct ServiceConfig {
    pub cache: CacheConfig,
    pub download_limits: DownloadLimits,
}

#[derive(Debug, Clone)]
pub struct Chunk {
    pub bucket: BucketName,
    pub mtime: u32,
    pub data: Bytes,
    pub range: Range<u64>,
    pub object_size: u64,
    pub cached_at: Option<NonZeroU32>,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ServiceError {
    #[error("Cache error: {0}")]
    Cache(#[from] foyer::Error),
    #[error("Object store: {0}")]
    Download(#[from] DownloadError),
    #[error("Object size {new} is inconsistent with {prev}")]
    ObjectSizeInconsistency { prev: u64, new: u64 },
}

/// A read of a byte range of one object.
#[derive(Debug, Clone)]
pub struct FetchRequest {
    pub kind: ObjectKind,
    pub object: ObjectKey,
    pub buckets: BucketNameSet,
    pub byterange: Range<u64>,
    /// When known, reads are admitted and timed at the bytes the object holds, and every
    /// response must report this size.
    pub object_size: Option<u64>,
    /// Fetch and cache the byte range as one entry instead of as the pages it spans.
    pub exact: bool,
    pub config: RequestConfig,
}

#[derive(Clone)]
pub struct CacheyService {
    cache: foyer::HybridCache<CacheKey, CacheValue>,
    downloader: Downloader,
    ingress_throughput: Arc<Mutex<SlidingThroughput>>,
    egress_throughput: Arc<Mutex<SlidingThroughput>>,
    server_handle: axum_server::Handle<SocketAddr>,
}

pub(crate) struct SingleEntryFetch {
    request: FetchRequest,
    entry_range: Range<u64>,
}

impl SingleEntryFetch {
    pub(crate) async fn execute(self, service: CacheyService) -> Result<Chunk, ServiceError> {
        let Self {
            request,
            entry_range,
        } = self;
        let cache_key = CacheKey {
            kind: request.kind.clone(),
            object: request.object.clone(),
            range: entry_range.clone(),
        };
        let byterange = request.byterange.clone();
        let mut expected_size = request.object_size;
        let downloader = service.downloader;
        let (entry_start, value) =
            fetch_cached_entry(&service.cache, cache_key, move || async move {
                download_entry(&downloader, &request, &entry_range).await
            })
            .await?;
        chunk_from_entry(entry_start, &byterange, &mut expected_size, value)
    }
}

pub(crate) struct MultiPageFetch {
    request: FetchRequest,
    pages: RangeInclusive<PageId>,
}

impl MultiPageFetch {
    pub(crate) fn stream(
        self,
        service: CacheyService,
        concurrency: NonZeroUsize,
    ) -> impl Stream<Item = Result<Chunk, ServiceError>> {
        let Self { request, pages } = self;
        let byterange = request.byterange.clone();
        let mut expected_size = request.object_size;
        let executor = Arc::new(EntryGetExecutor {
            downloader: service.downloader,
            request,
        });

        futures::stream::iter(pages.map(page_byterange))
            .map(move |range| executor.clone().execute(range, service.cache.clone()))
            .buffered(concurrency.get())
            .map(move |result| {
                let (entry_start, value) = result?;
                chunk_from_entry(entry_start, &byterange, &mut expected_size, value)
            })
    }
}

pub(crate) enum FetchPlan {
    Error(ServiceError),
    Single(SingleEntryFetch),
    Multi(MultiPageFetch),
}

impl FetchPlan {
    pub(crate) fn new(request: FetchRequest) -> Self {
        let byterange = &request.byterange;
        assert!(byterange.start < byterange.end);
        assert!(byterange.end <= MAX_RANGE_END);
        assert!(!request.exact || byterange.end - byterange.start <= PAGE_SIZE);

        metrics::fetch_request_bytes(&request.kind, byterange.end - byterange.start);

        if let Some(object_size) = request.object_size
            && object_size > MAX_OBJECT_SIZE
        {
            metrics::fetch_request_entries(&request.kind, 0);
            return Self::Error(ServiceError::Download(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size: MAX_OBJECT_SIZE,
            }));
        }

        let end = byterange.end.min(request.object_size.unwrap_or(u64::MAX));
        if byterange.start >= end {
            metrics::fetch_request_entries(&request.kind, 0);
            return Self::Error(ServiceError::Download(DownloadError::RangeNotSatisfied {
                requested: byterange.clone(),
                object_size: request.object_size,
            }));
        }

        if request.exact {
            metrics::fetch_request_entries(&request.kind, 1);
            let entry_range = request.byterange.clone();
            return Self::Single(SingleEntryFetch {
                request,
                entry_range,
            });
        }

        let pages = pagerange(&(byterange.start..end));
        let count = pages.len();
        metrics::fetch_request_entries(&request.kind, count);
        if count == 1 {
            let entry_range = page_byterange(*pages.start());
            Self::Single(SingleEntryFetch {
                request,
                entry_range,
            })
        } else {
            Self::Multi(MultiPageFetch { request, pages })
        }
    }
}

impl CacheyService {
    pub async fn new(
        config: ServiceConfig,
        s3: aws_sdk_s3::Client,
        server_handle: axum_server::Handle<SocketAddr>,
    ) -> Result<Self> {
        eyre::ensure!(
            config.download_limits.max_inflight_bytes >= PAGE_SIZE,
            "download memory must hold at least one cache page ({PAGE_SIZE} bytes)"
        );
        let ingress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let egress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let downloader = Downloader::new(s3, config.download_limits, ingress_throughput.clone())?;
        let cache = build_cache(config.cache).await?;
        Ok(Self {
            cache,
            downloader,
            ingress_throughput,
            egress_throughput,
            server_handle,
        })
    }

    pub fn observe_metrics(&self) {
        self.downloader
            .observe_bucket_metrics(metrics::set_bucket_stats);

        metrics::observe_jemalloc_metrics();

        for (direction, throughput) in [
            ("egress", &self.egress_throughput),
            ("ingress", &self.ingress_throughput),
        ] {
            let windowed_bps = {
                let mut throughput = throughput.lock();
                [
                    ("10s", throughput.bps(Duration::from_secs(10))),
                    ("30s", throughput.bps(Duration::from_secs(30))),
                    ("1m", throughput.bps(Duration::from_mins(1))),
                ]
            };
            metrics::observe_throughput(direction, &windowed_bps);
        }

        metrics::set_connection_count(self.server_handle.connection_count());
    }

    #[must_use]
    pub fn ingress_throughput_bps(&self, lookback: Duration) -> f64 {
        self.ingress_throughput.lock().bps(lookback)
    }

    #[must_use]
    pub fn egress_throughput_bps(&self, lookback: Duration) -> f64 {
        self.egress_throughput.lock().bps(lookback)
    }

    /// Fetches up to `concurrency` cache entries at a time. A range starting at or past a known
    /// object size fails without a download.
    ///
    /// # Panics
    ///
    /// If `byterange.start >= byterange.end`, `byterange.end > MAX_RANGE_END`, or `exact` and the
    /// byte range is longer than `PAGE_SIZE`.
    pub fn get(
        self,
        request: FetchRequest,
        concurrency: NonZeroUsize,
    ) -> impl Stream<Item = Result<Chunk, ServiceError>> {
        match FetchPlan::new(request) {
            FetchPlan::Error(err) => Either::Left(Either::Left(futures::stream::once(
                std::future::ready(Err(err)),
            ))),
            FetchPlan::Single(single) => {
                Either::Left(Either::Right(futures::stream::once(single.execute(self))))
            }
            FetchPlan::Multi(multi) => Either::Right(multi.stream(self, concurrency)),
        }
    }

    pub fn into_router(self) -> axum::Router {
        axum::Router::new()
            .route("/metrics", axum::routing::get(routes::metrics))
            .route("/stats", axum::routing::get(routes::stats))
            .route(
                "/debug/pprof/allocs",
                axum::routing::get(routes::heap_profile),
            )
            .route(
                "/debug/pprof/allocs/flamegraph",
                axum::routing::get(routes::heap_flamegraph),
            )
            .route(
                "/fetch/{kind}/{*object}",
                axum::routing::get(routes::fetch).head(routes::fetch),
            )
            .with_state(self)
    }
}

fn chunk_from_entry(
    entry_start: u64,
    byterange: &Range<u64>,
    expected_size: &mut Option<u64>,
    value: CacheValue,
) -> Result<Chunk, ServiceError> {
    // A range past the object's end is unsatisfiable whatever size was expected.
    let (data, range) = slice_entry_data(entry_start, byterange, &value)?;
    let expected_size = *expected_size.get_or_insert(value.object_size);
    if value.object_size != expected_size {
        return Err(ServiceError::ObjectSizeInconsistency {
            new: value.object_size,
            prev: expected_size,
        });
    }
    Ok(Chunk {
        bucket: value.bucket,
        mtime: value.mtime,
        data,
        range,
        object_size: value.object_size,
        cached_at: NonZeroU32::new(value.cached_at),
    })
}

async fn download_entry(
    downloader: &Downloader,
    request: &FetchRequest,
    range: &Range<u64>,
) -> Result<CacheValue, ServiceError> {
    metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Download);

    let out = downloader
        .download(
            &request.buckets,
            request.object.clone(),
            range,
            request.object_size,
            &request.config,
        )
        .await?;
    metrics::download_latency(&request.kind, out.latency);
    if out.hedged {
        metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Hedged);
    }
    if let Some(hedge) = out.hedge {
        metrics::hedge_count(
            &request.kind,
            &request.buckets[out.primary_bucket_idx],
            hedge,
        );
    }
    if out.primary_bucket_idx == 0 {
        metrics::entry_request_count(&request.kind, metrics::EntryRequestType::ClientPref);
    }
    if out.used_bucket_idx != out.primary_bucket_idx {
        metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Fallback);
    }
    Ok(CacheValue {
        bucket: request.buckets[out.used_bucket_idx].clone(),
        mtime: out.piece.mtime,
        data: out.piece.data,
        object_size: out.piece.object_size,
        cached_at: now(),
    })
}

async fn fetch_cached_entry<F, Fut>(
    cache: &foyer::HybridCache<CacheKey, CacheValue>,
    cache_key: CacheKey,
    download: F,
) -> Result<(u64, CacheValue), ServiceError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<CacheValue, ServiceError>> + Send + 'static,
{
    metrics::entry_request_count(&cache_key.kind, metrics::EntryRequestType::Access);

    let fetched_by_current_request = Arc::new(AtomicBool::new(false));
    let entry = cache
        .get_or_fetch(&cache_key, {
            let fetched_by_current_request = Arc::clone(&fetched_by_current_request);
            move || {
                let fut = download();
                async move {
                    fetched_by_current_request.store(true, Ordering::Relaxed);
                    fut.await
                }
            }
        })
        .await
        .map_err(|err| {
            err.downcast_ref::<ServiceError>()
                .cloned()
                .unwrap_or(ServiceError::Cache(err))
        })?;
    let key = entry.key();
    metrics::entry_request_count(&key.kind, metrics::EntryRequestType::Success);

    let mut value = entry.value().clone();
    match entry.source() {
        Source::Memory => {
            metrics::entry_request_count(&key.kind, metrics::EntryRequestType::CacheHit);
            metrics::entry_request_count(&key.kind, metrics::EntryRequestType::CacheHitMemory);
        }
        Source::Disk => {
            metrics::entry_request_count(&key.kind, metrics::EntryRequestType::CacheHit);
            metrics::entry_request_count(&key.kind, metrics::EntryRequestType::CacheHitDisk);
        }
        Source::Outer => {
            value.cached_at = 0;
            if !fetched_by_current_request.load(Ordering::Relaxed) {
                metrics::entry_request_count(&key.kind, metrics::EntryRequestType::Coalesced);
            }
        }
    }
    Ok((cache_key.range.start, value))
}

fn now() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as u32
}

#[derive(Debug)]
struct EntryGetExecutor {
    downloader: Downloader,
    request: FetchRequest,
}

impl EntryGetExecutor {
    async fn execute(
        self: Arc<Self>,
        range: Range<u64>,
        cache: foyer::HybridCache<CacheKey, CacheValue>,
    ) -> Result<(u64, CacheValue), ServiceError> {
        let cache_key = CacheKey {
            kind: self.request.kind.clone(),
            object: self.request.object.clone(),
            range: range.clone(),
        };
        fetch_cached_entry(&cache, cache_key, move || async move {
            download_entry(&self.downloader, &self.request, &range).await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use aws_config::BehaviorVersion;
    use aws_sdk_s3::config::{Credentials, Region};
    use axum::{
        Router,
        extract::{Path, State},
        http::{HeaderMap, StatusCode},
        routing::get,
    };
    use bytes::Bytes;
    use bytesize::ByteSize;
    use futures::TryStreamExt;

    use super::{
        CacheyService, FetchRequest, MAX_OBJECT_SIZE, PAGE_SIZE, ServiceConfig, ServiceError,
        metrics, pagerange,
    };
    use crate::{
        cache::{CacheConfig, CacheKey, CacheValue},
        object_store::{DownloadError, DownloadLimits, RequestConfig},
        types::{BucketName, BucketNameSet, ObjectKey, ObjectKind},
    };

    #[derive(Debug, Clone)]
    struct MockS3State {
        expected_bucket: String,
        expected_key: String,
        object: Bytes,
        request_count: Arc<AtomicUsize>,
        response_delay: Duration,
    }

    async fn mock_get_object(
        State(state): State<Arc<MockS3State>>,
        Path((bucket, key)): Path<(String, String)>,
        headers: HeaderMap,
    ) -> impl axum::response::IntoResponse {
        assert_eq!(bucket, state.expected_bucket);
        assert_eq!(key, state.expected_key);
        let (start, end) = headers[http::header::RANGE]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start = start.parse::<usize>().unwrap();
        let end = (end.parse::<usize>().unwrap() + 1).min(state.object.len());
        assert!(start < end);

        state.request_count.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(state.response_delay).await;
        (
            StatusCode::PARTIAL_CONTENT,
            [(
                "content-range",
                format!("bytes {start}-{}/{}", end - 1, state.object.len()),
            )],
            state.object.slice(start..end),
        )
    }

    async fn spawn_mock_s3_server(
        bucket: &BucketName,
        key: &ObjectKey,
        object: Bytes,
        response_delay: Duration,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let request_count = Arc::new(AtomicUsize::new(0));
        let state = Arc::new(MockS3State {
            expected_bucket: bucket.to_string(),
            expected_key: key.to_string(),
            object,
            request_count: Arc::clone(&request_count),
            response_delay,
        });
        let app = Router::new()
            .route("/{bucket}/{*key}", get(mock_get_object))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let endpoint = format!("http://{}", listener.local_addr().expect("local addr"));
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve mock s3");
        });
        (endpoint, request_count, handle)
    }

    async fn service(endpoint: &str, memory_size: ByteSize) -> CacheyService {
        CacheyService::new(
            ServiceConfig {
                cache: CacheConfig {
                    memory_size,
                    disk_cache: None,
                    metrics_registry: None,
                },
                download_limits: DownloadLimits::default(),
            },
            mock_s3_client(endpoint),
            axum_server::Handle::new(),
        )
        .await
        .expect("service")
    }

    fn mock_s3_client(endpoint: &str) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(Region::new("us-east-1"))
            .retry_partition(crate::object_store::isolated_retry_partition())
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    #[tokio::test]
    async fn service_requires_download_memory_for_a_full_page() {
        for max_inflight_bytes in [PAGE_SIZE - 1, PAGE_SIZE] {
            let result = CacheyService::new(
                ServiceConfig {
                    cache: CacheConfig {
                        memory_size: ByteSize::mib(16),
                        disk_cache: None,
                        metrics_registry: None,
                    },
                    download_limits: DownloadLimits {
                        max_inflight_bytes,
                        ..DownloadLimits::default()
                    },
                },
                mock_s3_client("http://unused.invalid"),
                axum_server::Handle::new(),
            )
            .await;
            if max_inflight_bytes < PAGE_SIZE {
                assert!(
                    result
                        .is_err_and(|error| error.to_string().contains("at least one cache page"))
                );
            } else {
                assert!(result.is_ok());
            }
        }
    }

    #[test]
    fn page_bounds_respect_exclusive_range_ends() {
        for (bytes, pages) in [
            (0..PAGE_SIZE, 0..=0),
            (0..2 * PAGE_SIZE, 0..=1),
            (PAGE_SIZE - 1..PAGE_SIZE + 1, 0..=1),
            (PAGE_SIZE..2 * PAGE_SIZE, 1..=1),
            ((1 << 40) - 1..1 << 40, 65535..=65535),
            (0..1 << 40, 0..=65535),
        ] {
            assert_eq!(pagerange(&bytes), pages, "{bytes:?}");
        }
    }

    #[tokio::test]
    async fn full_address_space_records_all_pages() {
        let service = service("http://unused.invalid", ByteSize::mib(16)).await;

        drop(service.get(
            FetchRequest {
                kind: ObjectKind::new("full-address-space").unwrap(),
                object: ObjectKey::new("object").unwrap(),
                buckets: BucketName::new("bucket").unwrap().into(),
                byterange: 0..1 << 40,
                object_size: None,
                exact: false,
                config: RequestConfig::default(),
            },
            NonZeroUsize::MIN,
        ));
        let snapshot = metrics::gather();
        assert!(
            std::str::from_utf8(&snapshot)
                .unwrap()
                .contains("cachey_fetch_request_entries_sum{kind=\"full-address-space\"} 65536\n")
        );
    }

    #[tokio::test]
    async fn pages_must_agree_with_the_first_delivered_object_size() {
        let kind = ObjectKind::new("size-consistency").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let buckets = BucketNameSet::from(bucket.clone());
        let data = Bytes::from(vec![7; 2 * PAGE_SIZE as usize]);
        let (endpoint, _, server_handle) =
            spawn_mock_s3_server(&bucket, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(64)).await;
        service.cache.insert(
            CacheKey {
                kind: kind.clone(),
                object: object.clone(),
                range: PAGE_SIZE..2 * PAGE_SIZE,
            },
            CacheValue {
                bucket,
                mtime: 0,
                data: data.slice(PAGE_SIZE as usize..),
                object_size: 3 * PAGE_SIZE,
                cached_at: 1,
            },
        );
        let read = |range| {
            service.clone().get(
                FetchRequest {
                    kind: kind.clone(),
                    object: object.clone(),
                    buckets: buckets.clone(),
                    byterange: range,
                    object_size: None,
                    exact: false,
                    config: RequestConfig::default(),
                },
                const { NonZeroUsize::new(2).unwrap() },
            )
        };
        let mut chunks = std::pin::pin!(read(0..PAGE_SIZE + 1));
        let first = chunks
            .try_next()
            .await
            .expect("first page establishes the object size")
            .expect("first chunk");
        assert_eq!(first.object_size, 2 * PAGE_SIZE);
        let error = chunks
            .try_next()
            .await
            .expect_err("later cache hit disagrees with the first page");
        assert!(matches!(
            error,
            ServiceError::ObjectSizeInconsistency { prev, new }
                if prev == 2 * PAGE_SIZE && new == 3 * PAGE_SIZE
        ));
        let chunks = read(PAGE_SIZE..PAGE_SIZE + 1)
            .try_collect::<Vec<_>>()
            .await
            .expect("independent read of the newer page");
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].object_size, 3 * PAGE_SIZE);
        server_handle.abort();
    }

    /// A size its bucket disagrees with fails the read without shortening the cached page.
    /// A range past a known size fails without a download, and one past the actual end is
    /// unsatisfiable whatever size was passed.
    #[tokio::test]
    async fn object_size_must_match_the_bucket_but_never_shortens_a_page() {
        let kind = ObjectKind::new("object-size").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let data = Bytes::from(vec![7; 4096]);
        let (endpoint, request_count, server_handle) =
            spawn_mock_s3_server(&bucket, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(16)).await;
        let read = |range, object_size| {
            service
                .clone()
                .get(
                    FetchRequest {
                        kind: kind.clone(),
                        object: object.clone(),
                        buckets: bucket.clone().into(),
                        byterange: range,
                        object_size: Some(object_size),
                        exact: false,
                        config: RequestConfig::default(),
                    },
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };
        assert!(matches!(
            read(100..200, 1024).await,
            Err(ServiceError::ObjectSizeInconsistency {
                prev: 1024,
                new: 4096
            })
        ));
        let chunks = read(2048..2148, 4096).await.unwrap();
        assert_eq!(chunks[0].data, data.slice(2048..2148));
        assert!(matches!(
            read(100..200, 8192).await,
            Err(ServiceError::ObjectSizeInconsistency {
                prev: 8192,
                new: 4096
            })
        ));
        for object_size in [4096, 8192] {
            assert!(matches!(
                read(4096..4196, object_size).await,
                Err(ServiceError::Download(DownloadError::RangeNotSatisfied {
                    object_size: Some(4096),
                    ..
                }))
            ));
        }
        assert_eq!(request_count.load(Ordering::Relaxed), 1);
        server_handle.abort();
    }

    /// Reads share an entry only for the same range, so an exact read is cached apart from
    /// the page holding it, while an exact read of a whole page shares the page's entry and
    /// is checked against the size its bucket reported.
    #[tokio::test]
    async fn reads_share_an_entry_only_for_the_same_range() {
        let kind = ObjectKind::new("exact-reads").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let data = Bytes::from(
            (0..4096)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let (endpoint, request_count, server_handle) =
            spawn_mock_s3_server(&bucket, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(16)).await;
        let read = |range, object_size, exact| {
            service
                .clone()
                .get(
                    FetchRequest {
                        kind: kind.clone(),
                        object: object.clone(),
                        buckets: bucket.clone().into(),
                        byterange: range,
                        object_size,
                        exact,
                        config: RequestConfig::default(),
                    },
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };

        for _ in 0..2 {
            let chunks = read(100..200, None, true).await.expect("exact read");
            assert_eq!(chunks.len(), 1);
            assert_eq!(chunks[0].data, data.slice(100..200));
        }
        assert_eq!(request_count.load(Ordering::Relaxed), 1);
        let cached = service
            .cache
            .get(&CacheKey {
                kind: kind.clone(),
                object: object.clone(),
                range: 100..200,
            })
            .await
            .expect("cache")
            .expect("exact entry");
        assert_eq!(cached.value().data, data.slice(100..200));

        let chunks = read(100..200, None, false).await.expect("page read");
        assert_eq!(chunks[0].data, data.slice(100..200));
        assert_eq!(request_count.load(Ordering::Relaxed), 2);

        let chunks = read(0..PAGE_SIZE, Some(4096), true)
            .await
            .expect("exact read of the page");
        assert_eq!(
            (chunks[0].range.clone(), chunks[0].data.clone()),
            (0..4096, data)
        );
        assert!(matches!(
            read(0..PAGE_SIZE, Some(1024), true).await,
            Err(ServiceError::ObjectSizeInconsistency {
                prev: 1024,
                new: 4096
            })
        ));
        assert_eq!(request_count.load(Ordering::Relaxed), 2);
        server_handle.abort();
    }

    #[tokio::test]
    async fn concurrent_service_reads_share_one_download() {
        let kind = ObjectKind::new("coalesced-reads").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let buckets = BucketNameSet::from(bucket.clone());
        let object_data = Bytes::from(
            (0..4096)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );

        let (endpoint, request_count, server_handle) = spawn_mock_s3_server(
            &bucket,
            &object,
            object_data.clone(),
            Duration::from_millis(50),
        )
        .await;
        let service = service(&endpoint, ByteSize::mib(16)).await;

        let read = |range| {
            service
                .clone()
                .get(
                    FetchRequest {
                        kind: kind.clone(),
                        object: object.clone(),
                        buckets: buckets.clone(),
                        byterange: range,
                        object_size: None,
                        exact: false,
                        config: RequestConfig::default(),
                    },
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };
        let ranges = [10..100, 50..200];
        let (left, right) = tokio::join!(read(ranges[0].clone()), read(ranges[1].clone()));

        assert_eq!(request_count.load(Ordering::Relaxed), 1);
        for (range, chunks) in ranges.into_iter().zip([left, right]) {
            let chunks = chunks.expect("read");
            assert_eq!(chunks.len(), 1);
            assert_eq!(
                chunks[0].data,
                object_data.slice(range.start as usize..range.end as usize)
            );
            assert_eq!(chunks[0].range, range);
            assert_eq!(chunks[0].cached_at, None);
        }
        let snapshot = super::metrics::gather();
        let text = std::str::from_utf8(&snapshot).unwrap();
        for (typ, expected) in [
            ("access", 2),
            ("success", 2),
            ("download", 1),
            ("coalesced", 1),
            ("cache_hit", 0),
        ] {
            let prefix = format!("cachey_entry_requests_total{{kind=\"{kind}\",type=\"{typ}\"}} ");
            let value = text
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .unwrap_or("0");
            assert_eq!(value.parse::<u64>().unwrap(), expected, "{typ}");
        }

        server_handle.abort();
    }

    #[tokio::test]
    async fn rejects_known_object_size_exceeding_max_object_size() {
        let service = service("http://unused.invalid", ByteSize::mib(16)).await;
        let result = service
            .get(
                FetchRequest {
                    kind: ObjectKind::new("oversized-object").unwrap(),
                    object: ObjectKey::new("object").unwrap(),
                    buckets: BucketName::new("bucket").unwrap().into(),
                    byterange: 0..4,
                    object_size: Some(MAX_OBJECT_SIZE + 1),
                    exact: false,
                    config: RequestConfig::default(),
                },
                NonZeroUsize::MIN,
            )
            .try_collect::<Vec<_>>()
            .await;

        assert!(matches!(
            result,
            Err(ServiceError::Download(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size,
            })) if object_size == MAX_OBJECT_SIZE + 1 && max_object_size == MAX_OBJECT_SIZE
        ));
    }

    async fn spawn_http2_service(
        bucket: &BucketName,
        object: &ObjectKey,
        data: Bytes,
        memory: ByteSize,
    ) -> (
        std::net::SocketAddr,
        axum_server::Handle<std::net::SocketAddr>,
        tokio::task::JoinHandle<()>,
    ) {
        let (s3_endpoint, _, s3_handle) =
            spawn_mock_s3_server(bucket, object, data, Duration::ZERO).await;
        let app = service(&s3_endpoint, memory).await.into_router();
        let server_handle = axum_server::Handle::<std::net::SocketAddr>::new();
        let serve_handle = server_handle.clone();
        tokio::spawn(async move {
            axum_server::bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
                .handle(serve_handle)
                .serve(app.into_make_service())
                .await
                .unwrap();
        });
        let addr = server_handle.listening().await.unwrap();
        (addr, server_handle, s3_handle)
    }

    #[tokio::test]
    async fn http2_single_chunk_omits_trailers_and_multi_page_includes_them() {
        use http_body::Body as _;
        use http_body_util::BodyExt;

        let kind = ObjectKind::new("h2-framing").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let data = Bytes::from(
            (0..PAGE_SIZE as usize + 128)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let (addr, server_handle, s3_handle) =
            spawn_http2_service(&bucket, &object, data.clone(), ByteSize::mib(64)).await;

        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .http2_only(true)
                .build_http::<http_body_util::Empty<Bytes>>();
        let uri: http::Uri = format!("http://{addr}/fetch/{kind}/{object}")
            .parse()
            .unwrap();

        let single_req = http::Request::builder()
            .uri(uri.clone())
            .version(http::Version::HTTP_2)
            .header(http::header::RANGE, "bytes=0-1023")
            .header("c0-bucket", &*bucket)
            .body(http_body_util::Empty::new())
            .unwrap();
        let single_resp = client.request(single_req).await.unwrap();
        assert_eq!(single_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert!(single_resp.headers().contains_key("c0-status"));
        let mut single_body = single_resp.into_body();
        let first_frame = single_body
            .frame()
            .await
            .expect("data frame")
            .expect("ok frame");
        assert_eq!(first_frame.into_data().unwrap(), data.slice(0..1024));
        assert!(
            single_body.is_end_stream(),
            "single-chunk HTTP/2 response should set END_STREAM on its DATA frame with no trailing frame"
        );
        assert!(single_body.frame().await.is_none());

        let multi_req = http::Request::builder()
            .uri(uri)
            .version(http::Version::HTTP_2)
            .header(http::header::RANGE, format!("bytes=0-{}", data.len() - 1))
            .header("c0-bucket", &*bucket)
            .body(http_body_util::Empty::new())
            .unwrap();
        let multi_resp = client.request(multi_req).await.unwrap();
        assert_eq!(multi_resp.status(), StatusCode::PARTIAL_CONTENT);
        let collected = multi_resp.into_body().collect().await.unwrap();
        let trailers = collected
            .trailers()
            .cloned()
            .expect("multi-page HTTP/2 response should include trailers");
        assert_eq!(collected.to_bytes(), data);
        assert_eq!(trailers.get_all("c0-status").iter().count(), 1);

        server_handle.shutdown();
        s3_handle.abort();
    }

    #[tokio::test]
    async fn http2_early_eof_multi_page_range_omits_trailers() {
        use http_body::Body as _;
        use http_body_util::BodyExt;

        let kind = ObjectKind::new("h2-early-eof").unwrap();
        let object = ObjectKey::new("small-object").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let data = Bytes::from(vec![0x5a; 1024]);
        let (addr, server_handle, s3_handle) =
            spawn_http2_service(&bucket, &object, data.clone(), ByteSize::mib(16)).await;

        let client =
            hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
                .http2_only(true)
                .build_http::<http_body_util::Empty<Bytes>>();
        let req = http::Request::builder()
            .uri(format!("http://{addr}/fetch/{kind}/{object}"))
            .version(http::Version::HTTP_2)
            .header(
                http::header::RANGE,
                format!("bytes=0-{}", PAGE_SIZE * 2 - 1),
            )
            .header("c0-bucket", &*bucket)
            .body(http_body_util::Empty::new())
            .unwrap();
        let resp = client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        let mut body = resp.into_body();
        let frame = body.frame().await.expect("data frame").expect("ok frame");
        assert_eq!(frame.into_data().unwrap(), data);
        assert!(
            body.is_end_stream(),
            "early-EOF HTTP/2 response should set END_STREAM on its DATA frame with no trailing frame"
        );
        assert!(body.frame().await.is_none());

        server_handle.shutdown();
        s3_handle.abort();
    }

    async fn oneshot<S>(
        mut router: S,
        request: http::Request<axum::body::Body>,
    ) -> axum::response::Response
    where
        S: axum::ServiceExt<
                http::Request<axum::body::Body>,
                Response = axum::response::Response,
                Error = std::convert::Infallible,
            >,
    {
        std::future::poll_fn(|cx| router.poll_ready(cx))
            .await
            .unwrap();
        router.call(request).await.unwrap()
    }

    #[tokio::test]
    async fn fetch_single_chunk_egress_counts_only_polled_bodies() {
        use http_body_util::BodyExt as _;

        let kind = ObjectKind::new("egress-accounting").unwrap();
        let bucket = BucketName::new("bucket").unwrap();
        let object = ObjectKey::new("small").unwrap();
        let data = Bytes::from(vec![0xab; 4096]);
        let (endpoint, _, s3) =
            spawn_mock_s3_server(&bucket, &object, data.clone(), Duration::ZERO).await;
        let svc = service(&endpoint, ByteSize::mib(16)).await;
        let router = svc.clone().into_router();

        let send = |method: http::Method, range: &str| {
            let req = http::Request::builder()
                .method(method)
                .uri(format!("/fetch/{kind}/{object}"))
                .header(http::header::RANGE, range)
                .header("c0-bucket", &*bucket)
                .body(axum::body::Body::empty())
                .unwrap();
            let router = router.clone();
            async move {
                let resp = oneshot(router, req).await;
                assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
                resp
            }
        };

        let ranges = [
            "bytes=0-4095".to_owned(),
            format!("bytes=0-{}", PAGE_SIZE * 2 - 1),
        ];

        // Warm the cache before pausing Tokio time so real loopback I/O cannot trigger simulated
        // timeouts.
        drop(send(http::Method::HEAD, &ranges[0]).await);
        tokio::time::pause();

        for range in &ranges {
            drop(send(http::Method::HEAD, range).await);
            drop(send(http::Method::GET, range).await);
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        let bps = svc.egress_throughput_bps(Duration::from_secs(10));
        assert!(bps.abs() < f64::EPSILON, "expected 0 bps, got {bps}");

        for range in &ranges {
            let resp = send(http::Method::GET, range).await;
            assert_eq!(resp.into_body().collect().await.unwrap().to_bytes(), data);
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        let bps = svc.egress_throughput_bps(Duration::from_secs(10));
        let expected_bps = (ranges.len() * data.len()) as f64 / 10.0;
        assert!(
            (bps - expected_bps).abs() < 1e-6,
            "expected {expected_bps} bps, got {bps}"
        );

        s3.abort();
    }
}
