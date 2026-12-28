#[cfg(feature = "server")]
use std::net::SocketAddr;
use std::{
    num::{NonZeroU32, NonZeroUsize},
    ops::{Range, RangeInclusive},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use eyre::Result;
use futures::{Stream, StreamExt, future::Either};
use parking_lot::Mutex;

mod backend;
use backend::ErasedBackend;
pub use backend::RegisteredBackend;
pub(crate) mod metrics;
mod response_memory;
#[cfg(all(test, feature = "server"))]
mod response_memory_tests;
mod throughput;
pub use metrics::EntryRequestType;
pub use response_memory::ResponseLimits;
use response_memory::{
    ResponseAdmission, ResponsePermit, SharedLeaseSlot, StreamBudget, StreamChunkPermit,
    wrap_guarded, wrap_shared_bytes,
};
pub use throughput::SlidingThroughput;
mod routes;

pub(crate) use cachey_common::{DEFAULT_BACKEND, headers::validate_checksum_request};
pub use cachey_common::{MAX_OBJECT_SIZE, MAX_RANGE_END, PAGE_SIZE};

pub use crate::{
    cache::CacheTier,
    types::{Checksum, Priority},
};
use crate::{
    cache::{
        Cache, CacheConfig, CacheEntry, CacheKey, CacheLayout, CacheValue, LookupOutcome,
        SingleflightError,
    },
    object_store::{
        DownloadError, DownloadLimits, DownloadRequest, DownloadResources, DownloadScheduler,
        PreparedRead,
    },
    types::{ObjectKey, ObjectKind, PageId, ReplicaList, ReplicaName},
};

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

/// Small sub-range slices copied away from a much larger page so slow responses do not pin
/// evicted full-page buffers.
const SMALL_SLICE_COPY_LIMIT: usize = 64 * 1024;

#[derive(Debug)]
struct CachedEntry {
    value: CacheValue,
    egress_lease: SharedLeaseSlot,
}

impl CachedEntry {
    fn new(value: CacheValue) -> Self {
        Self {
            value,
            egress_lease: SharedLeaseSlot::default(),
        }
    }
}

impl CacheEntry for CachedEntry {
    fn cache_value(&self) -> &CacheValue {
        &self.value
    }

    fn from_cache_value(value: CacheValue) -> Self {
        Self::new(value)
    }
}

#[derive(Clone, Copy)]
struct EntryLookup<'a> {
    key: &'a CacheKey,
    byterange: &'a Range<u64>,
    object_size: Option<u64>,
}

struct ValidatedSlice {
    range: Range<u64>,
    start_offset: usize,
    end_offset: usize,
}

impl ValidatedSlice {
    fn len(&self) -> usize {
        self.end_offset - self.start_offset
    }

    fn slice_from(&self, data: &Bytes) -> Bytes {
        data.slice(self.start_offset..self.end_offset)
    }

    fn copy_from(&self, data: &Bytes) -> Vec<u8> {
        data[self.start_offset..self.end_offset].to_vec()
    }
}

fn page_budget_bytes(
    page_range: &Range<u64>,
    byterange: &Range<u64>,
    object_size: Option<u64>,
) -> u64 {
    let expected_entry = expected_entry_bytes(page_range, object_size);
    let request_end = byterange.end.min(object_size.unwrap_or(u64::MAX));
    let slice_start = byterange.start.max(page_range.start);
    let slice_end = request_end.min(page_range.end);
    let max_slice = slice_end.saturating_sub(slice_start);
    if max_slice <= SMALL_SLICE_COPY_LIMIT as u64 {
        if object_size.is_some() && max_slice.saturating_mul(2) < expected_entry {
            max_slice
        } else {
            expected_entry.min(max_slice.saturating_mul(2))
        }
    } else {
        expected_entry
    }
}

fn multi_page_budget_bytes(
    pages: &RangeInclusive<PageId>,
    byterange: &Range<u64>,
    object_size: Option<u64>,
) -> u64 {
    if pages.len() >= 3 {
        return PAGE_SIZE;
    }
    let first = page_budget_bytes(&page_byterange(*pages.start()), byterange, object_size);
    let last = page_budget_bytes(&page_byterange(*pages.end()), byterange, object_size);
    first.max(last)
}

fn expected_entry_bytes(entry_range: &Range<u64>, object_size: Option<u64>) -> u64 {
    let end = entry_range.end.min(object_size.unwrap_or(u64::MAX));
    end.saturating_sub(entry_range.start)
}

fn should_copy_slice(slice_len: usize, entry_len: usize) -> bool {
    slice_len <= SMALL_SLICE_COPY_LIMIT && slice_len * 2 < entry_len
}

fn entry_slice_range(
    entry_start: u64,
    byterange: &Range<u64>,
    value: &CacheValue,
) -> Result<Range<u64>, ServiceError> {
    let range =
        byterange.start.max(entry_start)..byterange.end.min(entry_start + value.data.len() as u64);
    if range.is_empty() {
        return Err(ServiceError::Download(DownloadError::RangeNotSatisfied {
            requested: byterange.clone(),
            object_size: Some(value.object_size),
        }));
    }
    Ok(range)
}

fn check_object_size(expected_size: Option<u64>, actual_size: u64) -> Result<(), ServiceError> {
    if let Some(prev) = expected_size
        && actual_size != prev
    {
        return Err(ServiceError::ObjectSizeInconsistency {
            prev,
            new: actual_size,
        });
    }
    Ok(())
}

fn validate_entry_slice(
    lookup: EntryLookup<'_>,
    value: &CacheValue,
) -> Result<ValidatedSlice, ServiceError> {
    // A range past the object's end is unsatisfiable whatever size was expected.
    let range = entry_slice_range(lookup.key.range.start, lookup.byterange, value)?;
    // Validate an explicit C0-Object-Size before attaching a shared lease so an understated
    // hint can never attach an undersized permit to a larger entry.
    check_object_size(lookup.object_size, value.object_size)?;
    Ok(ValidatedSlice {
        start_offset: (range.start - lookup.key.range.start) as usize,
        end_offset: (range.end - lookup.key.range.start) as usize,
        range,
    })
}

#[derive(Debug)]
pub struct ServiceConfig {
    pub cache: CacheConfig,
    pub download_limits: DownloadLimits,
    pub response_limits: ResponseLimits,
    /// All storage clients. Without a client named `s3`, every request must specify `C0-Backend`.
    pub backends: Vec<RegisteredBackend>,
}

#[derive(Debug, Clone)]
pub struct Chunk {
    pub replica: ReplicaName,
    pub mtime: u32,
    pub data: Bytes,
    pub range: Range<u64>,
    pub object_size: u64,
    pub cached_at: Option<NonZeroU32>,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ServiceError {
    #[error("Unknown C0-Backend")]
    UnknownBackend,
    #[error("{0}")]
    InvalidConfig(&'static str),
    #[error("{0}")]
    InvalidRequest(&'static str),
    #[error("Cache fill task failed unexpectedly")]
    FillPanicked,
    #[error("Object store: {0}")]
    Download(#[from] DownloadError),
    #[error("Object size {new} is inconsistent with {prev}")]
    ObjectSizeInconsistency { prev: u64, new: u64 },
    #[error("Response memory admission overloaded")]
    ResponseOverloaded,
}

/// A read of a byte range of one object.
#[derive(Debug, Clone)]
pub struct FetchRequest {
    /// Identifies an immutable object key space across replicas and backends. Changing that key
    /// space while running requires a new kind or a server restart.
    pub kind: ObjectKind,
    /// `C0-Backend` names a configured storage client for cache fills. Defaults to `s3`.
    pub backend: Option<http::HeaderValue>,
    pub object: ObjectKey,
    pub replicas: ReplicaList,
    pub byterange: Range<u64>,
    /// When known, reads are admitted and timed at the bytes the object holds, and every
    /// response must report this size.
    pub object_size: Option<u64>,
    /// Expected whole-object checksum for single-page objects (`<= PAGE_SIZE`).
    pub checksum: Option<Checksum>,
    /// Fetch and cache the byte range as one entry instead of as the pages it spans.
    pub exact: bool,
    /// Raw `C0-Config` override for the selected client.
    pub config: Option<http::HeaderValue>,
}

impl FetchRequest {
    fn backend_name(&self) -> Result<&str, ServiceError> {
        match &self.backend {
            None => Ok(DEFAULT_BACKEND),
            Some(name) => name.to_str().map_err(|_| ServiceError::UnknownBackend),
        }
    }
}

struct BackendClient {
    name: String,
    backend: Arc<dyn ErasedBackend>,
    scheduler: DownloadScheduler,
    cache_tier: CacheTier,
    priority: Priority,
    metrics: metrics::ReplicaCollectors,
}

struct Backends {
    clients: Vec<Arc<BackendClient>>,
    download_resources: Arc<DownloadResources>,
}

impl Backends {
    fn get(&self, name: &str) -> Option<&Arc<BackendClient>> {
        self.clients.iter().find(|client| client.name == name)
    }
}

#[derive(Clone)]
pub struct CacheyService {
    cache: Arc<Cache<CachedEntry, ServiceError>>,
    backends: Arc<Backends>,
    response_admission: Arc<ResponseAdmission>,
    ingress_throughput: Arc<Mutex<SlidingThroughput>>,
    egress_throughput: Arc<Mutex<SlidingThroughput>>,
    kind_metrics: Arc<metrics::KindMetricsCache>,
    connection_count: Option<Arc<dyn Fn() -> usize + Send + Sync>>,
}

pub(crate) struct SingleEntryFetch {
    executor: EntryGetExecutor,
    entry_range: Range<u64>,
}

impl SingleEntryFetch {
    pub(crate) async fn execute(
        self,
        service: CacheyService,
        reserve_response: bool,
    ) -> Result<Chunk, ServiceError> {
        let Self {
            executor,
            entry_range,
        } = self;
        let cache_key = executor.cache_key(entry_range);
        let executor = Arc::new(executor);
        if reserve_response {
            fetch_single_reserved(&service, executor, cache_key).await
        } else {
            let lookup = EntryLookup {
                key: &cache_key,
                byterange: &executor.request.byterange,
                object_size: executor.request.object_size,
            };
            fetch_unreserved(&service.cache, lookup, &executor).await
        }
    }
}

pub(crate) struct MultiPageFetch {
    executor: EntryGetExecutor,
    pages: RangeInclusive<PageId>,
}

impl MultiPageFetch {
    pub(crate) async fn start(
        self,
        service: CacheyService,
        concurrency: NonZeroUsize,
        reserve_response: bool,
    ) -> Result<impl Stream<Item = Result<Chunk, ServiceError>>, ServiceError> {
        let stream_budget = if reserve_response {
            let budget_bytes = multi_page_budget_bytes(
                &self.pages,
                &self.executor.request.byterange,
                self.executor.request.object_size,
            );
            Some(
                service
                    .response_admission
                    .acquire_stream_budget(self.executor.client.priority, budget_bytes)
                    .await?,
            )
        } else {
            None
        };
        Ok(self.stream(service, concurrency, stream_budget))
    }

    fn stream(
        self,
        service: CacheyService,
        concurrency: NonZeroUsize,
        stream_budget: Option<Arc<StreamBudget>>,
    ) -> impl Stream<Item = Result<Chunk, ServiceError>> {
        let Self { executor, pages } = self;
        let mut expected_size = executor.request.object_size;
        let executor = Arc::new(executor);

        // `StreamBudget` relies on `Buffered` polling pages in push order so page N claims
        // `local_slot` before page N+1 runs.
        futures::stream::iter(pages.map(page_byterange))
            .map(move |range| {
                executor
                    .clone()
                    .execute(range, service.cache.clone(), stream_budget.clone())
            })
            .buffered(concurrency.get())
            .map(move |result| {
                let chunk = result?;
                check_object_size(expected_size, chunk.object_size)?;
                expected_size.get_or_insert(chunk.object_size);
                Ok(chunk)
            })
    }
}

pub(crate) enum FetchPlan {
    Single(SingleEntryFetch),
    Multi(MultiPageFetch),
}

impl FetchPlan {
    fn new(service: &CacheyService, request: FetchRequest) -> Result<Self, ServiceError> {
        let kind_metrics = service.kind_metrics(&request.kind);
        Self::new_with_metrics(service, request, kind_metrics)
    }

    fn new_with_metrics(
        service: &CacheyService,
        mut request: FetchRequest,
        kind_metrics: metrics::KindMetricsHandle,
    ) -> Result<Self, ServiceError> {
        let byterange = &request.byterange;
        assert!(byterange.start < byterange.end);
        assert!(byterange.end <= MAX_RANGE_END);
        assert!(!request.exact || byterange.end - byterange.start <= PAGE_SIZE);

        if let Some(checksum) = request.checksum {
            crate::types::ensure_supported_checksum(checksum)
                .map_err(ServiceError::InvalidRequest)?;
            validate_checksum_request(byterange, request.object_size, request.exact)
                .map_err(ServiceError::InvalidRequest)?;
        }

        let client = service
            .backends
            .get(request.backend_name()?)
            .ok_or(ServiceError::UnknownBackend)?;
        let read = client.backend.clone().prepare(&mut request)?;

        kind_metrics.fetch_request_bytes(
            &request.kind,
            request.byterange.end - request.byterange.start,
        );

        if let Some(object_size) = request.object_size
            && object_size > MAX_OBJECT_SIZE
        {
            kind_metrics.fetch_request_entries(&request.kind, 0);
            return Err(ServiceError::Download(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size: MAX_OBJECT_SIZE,
            }));
        }

        let end = request
            .byterange
            .end
            .min(request.object_size.unwrap_or(u64::MAX));
        if request.byterange.start >= end {
            kind_metrics.fetch_request_entries(&request.kind, 0);
            return Err(ServiceError::Download(DownloadError::RangeNotSatisfied {
                requested: request.byterange.clone(),
                object_size: request.object_size,
            }));
        }

        let start = request.byterange.start;
        let executor = EntryGetExecutor {
            client: client.clone(),
            read,
            kind_metrics,
            request,
        };
        if executor.request.exact {
            executor
                .kind_metrics
                .fetch_request_entries(&executor.request.kind, 1);
            let entry_range = executor.request.byterange.clone();
            return Ok(Self::Single(SingleEntryFetch {
                executor,
                entry_range,
            }));
        }

        let pages = pagerange(&(start..end));
        let count = pages.len();
        executor
            .kind_metrics
            .fetch_request_entries(&executor.request.kind, count);
        if count == 1 {
            let entry_range = page_byterange(*pages.start());
            Ok(Self::Single(SingleEntryFetch {
                executor,
                entry_range,
            }))
        } else {
            Ok(Self::Multi(MultiPageFetch { executor, pages }))
        }
    }
}

impl CacheyService {
    /// Builds a cache service bound to an `axum_server` handle for active connection count
    /// metrics.
    ///
    /// Embedders serving [`Self::into_router`] over a custom listener (or compiling without the
    /// `server` feature) can use [`Self::from_config`] and optionally
    /// [`Self::with_connection_counter`].
    #[cfg(feature = "server")]
    pub fn new(
        config: ServiceConfig,
        server_handle: axum_server::Handle<SocketAddr>,
    ) -> Result<Self> {
        Self::from_config(config).map(|service| {
            service.with_connection_counter(move || server_handle.connection_count())
        })
    }

    /// Builds a cache service without tying it to `axum_server`.
    ///
    /// With `CacheConfig { disk_cache: None, ttl: None, .. }` and without installing the global
    /// Prometheus exporter, `CacheyService` spawns no OS threads or `spawn_blocking` tasks.
    pub fn from_config(mut config: ServiceConfig) -> Result<Self> {
        eyre::ensure!(
            !config.backends.is_empty(),
            "At least one backend is required"
        );
        config.download_limits.validate()?;
        config.response_limits.validate()?;

        let mut cache_layout = CacheLayout::default();
        for backend in &config.backends {
            cache_layout.register(backend.priority, backend.cache_tier);
        }
        if !cache_layout.has_both_priorities() {
            config.download_limits.high_priority_reserve_percent = 0;
            config.response_limits.high_priority_reserve_percent = 0;
        }

        eyre::ensure!(
            config.download_limits.max_inflight_bytes >= PAGE_SIZE,
            "download memory must hold at least one cache page ({PAGE_SIZE} bytes)"
        );
        let normal_download_bytes = config.download_limits.normal_max_bytes();
        eyre::ensure!(
            normal_download_bytes >= PAGE_SIZE,
            "normal-priority download memory ({normal_download_bytes} bytes, after {}% high-priority reserve) must hold at least one cache page ({PAGE_SIZE} bytes)",
            config.download_limits.high_priority_reserve_percent,
        );
        config.response_limits.validate_effective()?;

        let ingress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let egress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let resources = DownloadResources::new(config.download_limits, ingress_throughput.clone())?;
        let response_admission = ResponseAdmission::new(config.response_limits);
        let mut backends = Backends {
            clients: Vec::with_capacity(config.backends.len()),
            download_resources: Arc::clone(&resources),
        };
        let mut max_download_timeout = Duration::ZERO;
        for registration in config.backends {
            registration.validate_name()?;
            let RegisteredBackend {
                name,
                backend,
                download_policy,
                cache_tier,
                priority,
            } = registration;
            eyre::ensure!(
                backends.get(&name).is_none(),
                "Duplicate backend name '{name}'"
            );
            max_download_timeout = max_download_timeout.max(
                download_policy
                    .download_timeout
                    .unwrap_or(config.download_limits.download_timeout),
            );
            let scheduler = resources
                .scheduler_with_overrides(download_policy, priority)
                .map_err(|error| {
                    eyre::eyre!("Invalid download limits for backend '{name}': {error}")
                })?;
            warn_if_replica_bytes_below_page(&name, download_policy.replica_limits);
            backends.clients.push(Arc::new(BackendClient {
                metrics: metrics::ReplicaCollectors::new(&name),
                name,
                backend,
                scheduler,
                cache_tier,
                priority,
            }));
        }
        let cache = Arc::new(Cache::new(&config.cache, cache_layout)?);
        if let Some(min_usable_ttl) = cache.min_usable_ttl()
            && min_usable_ttl <= max_download_timeout
        {
            tracing::warn!(
                min_usable_ttl_ms = min_usable_ttl.as_millis() as u64,
                download_timeout_ms =
                    u64::try_from(max_download_timeout.as_millis()).unwrap_or(u64::MAX),
                "minimum usable cache TTL is not greater than download timeout; slow fetches may finish already expired"
            );
        }
        Ok(Self {
            cache,
            backends: Arc::new(backends),
            response_admission,
            ingress_throughput,
            egress_throughput,
            kind_metrics: Arc::new(metrics::KindMetricsCache::default()),
            connection_count: None,
        })
    }

    /// Attaches a callback reporting the current number of active HTTP connections for the
    /// `cachey_connections` gauge recorded by [`Self::observe_metrics`].
    #[must_use]
    pub fn with_connection_counter(
        mut self,
        counter: impl Fn() -> usize + Send + Sync + 'static,
    ) -> Self {
        self.connection_count = Some(Arc::new(counter));
        self
    }

    pub(crate) fn kind_metrics(&self, kind: &ObjectKind) -> metrics::KindMetricsHandle {
        self.kind_metrics.get(kind)
    }

    /// Refreshes all scrape-time gauges (replica health/latency/admission, cache usage,
    /// throughput, connections, admission memory, and process metrics) against the installed
    /// `metrics` recorder.
    ///
    /// Metrics are recorded against the process-wide `metrics` recorder, so multiple
    /// `CacheyService` instances in the same process share exported series. Embedders rendering
    /// Prometheus metrics from their own `metrics` exporter should call this immediately before
    /// rendering; [`Self::metrics_text`] calls it automatically.
    pub fn observe_metrics(&self) {
        for client in &self.backends.clients {
            client.scheduler.observe_replica_metrics(|replica, stats| {
                client.metrics.set_replica_stats(replica, stats);
            });
            if let Some(limits) = client.scheduler.replica_limits() {
                client.metrics.set_replica_admission_limits(limits);
            }
            client
                .scheduler
                .observe_replica_admission_metrics(|replica, admission| {
                    client.metrics.set_replica_admission(replica, admission);
                });
        }

        crate::metrics::observe_process_metrics();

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

        if let Some(count) = &self.connection_count {
            metrics::set_connection_count(count());
        }
        metrics::observe_download_memory(&self.backends.download_resources.download_memory());
        metrics::observe_response_memory(&self.response_admission.memory_stats());
        self.cache.observe_metrics();
    }

    /// Refreshes scrape-time gauges and renders the Prometheus text served at `/metrics` from
    /// Cachey's installed `metrics` exporter.
    ///
    /// Returns empty bytes unless Cachey's exporter was installed via `cachey::metrics::builder`
    /// or `cachey::server::run` / `cachey::server::run_with_backends` (requires the `prometheus`
    /// feature). Embedders using their own `metrics` recorder should call [`Self::observe_metrics`]
    /// before rendering from their own exporter.
    #[must_use]
    pub fn metrics_text(&self) -> Bytes {
        self.observe_metrics();
        crate::metrics::render()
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
    /// object size fails without a download. The caller initiating a shared fill chooses the
    /// backend, replica order, configuration, and prepared request state. All waiters share the
    /// result, including failures.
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
        match FetchPlan::new(&self, request) {
            Err(err) => Either::Left(Either::Left(futures::stream::once(std::future::ready(
                Err(err),
            )))),
            Ok(FetchPlan::Single(single)) => Either::Left(Either::Right(futures::stream::once(
                single.execute(self, false),
            ))),
            Ok(FetchPlan::Multi(multi)) => Either::Right(multi.stream(self, concurrency, None)),
        }
    }

    pub fn into_router(self) -> axum::Router {
        axum::Router::new()
            .route(
                cachey_common::METRICS_PATH,
                axum::routing::get(routes::metrics),
            )
            .route(cachey_common::STATS_PATH, axum::routing::get(routes::stats))
            .route(
                "/debug/mimalloc/stats",
                axum::routing::get(routes::mimalloc_stats),
            )
            .route(
                "/fetch/{kind}/{*object}",
                axum::routing::get(routes::fetch).head(routes::fetch),
            )
            .with_state(self)
    }
}

fn warn_if_replica_bytes_below_page(
    backend: &str,
    replica_limits: Option<crate::object_store::ReplicaLimits>,
) {
    if let Some(limits) = replica_limits
        && let Some(max_bytes) = limits.max_inflight_bytes
        && max_bytes < limits.charge_bytes(PAGE_SIZE)
    {
        tracing::warn!(
            backend,
            max_inflight_bytes = max_bytes,
            per_request_overhead_bytes = limits.per_request_overhead_bytes,
            min_unsized_page_bytes = limits.charge_bytes(PAGE_SIZE),
            "per-replica max_inflight_bytes is smaller than one unsized cache page plus overhead; backend prepare_request must enforce a bounded C0-Object-Size or unsized reads will fail with HTTP 422"
        );
    }
}

fn record_entry_success(
    kind_metrics: &metrics::KindMetricsHandle,
    kind: &ObjectKind,
    outcome: LookupOutcome,
    cached_at: u32,
) -> Option<NonZeroU32> {
    kind_metrics.entry_request(kind, EntryRequestType::Success);
    match outcome {
        LookupOutcome::Memory => {
            kind_metrics.entry_request(kind, EntryRequestType::CacheHit);
            kind_metrics.entry_request(kind, EntryRequestType::CacheHitMemory);
            NonZeroU32::new(cached_at)
        }
        LookupOutcome::Disk => {
            kind_metrics.entry_request(kind, EntryRequestType::CacheHit);
            kind_metrics.entry_request(kind, EntryRequestType::CacheHitDisk);
            NonZeroU32::new(cached_at)
        }
        LookupOutcome::Backend => None,
        LookupOutcome::Coalesced => {
            kind_metrics.entry_request(kind, EntryRequestType::Coalesced);
            None
        }
    }
}

fn record_memory_hit_metrics(
    kind_metrics: &metrics::KindMetricsHandle,
    kind: &ObjectKind,
    cached_at: u32,
) -> Option<NonZeroU32> {
    kind_metrics.entry_request(kind, EntryRequestType::Access);
    record_entry_success(kind_metrics, kind, LookupOutcome::Memory, cached_at)
}

fn build_chunk(
    value: &CacheValue,
    data: Bytes,
    range: Range<u64>,
    cached_at: Option<NonZeroU32>,
) -> Chunk {
    Chunk {
        replica: value.replica.clone(),
        mtime: value.mtime,
        data,
        range,
        object_size: value.object_size,
        cached_at,
    }
}

fn bind_with_permit(
    cached: &CachedEntry,
    slice: &ValidatedSlice,
    mut permit: ResponsePermit,
) -> Bytes {
    let entry_len = cached.value.data.len();
    if should_copy_slice(slice.len(), entry_len) {
        debug_assert!(
            permit.reserved_bytes() >= slice.len() as u64,
            "response permit ({}) smaller than copied slice ({})",
            permit.reserved_bytes(),
            slice.len()
        );
        permit.shrink_to(slice.len() as u64);
        return permit.wrap_bytes(slice.copy_from(&cached.value.data));
    }
    let lease = cached.egress_lease.attach(permit, entry_len);
    wrap_shared_bytes(lease, slice.slice_from(&cached.value.data))
}

fn exact_needed_bytes(slice: &ValidatedSlice, entry_len: usize) -> u64 {
    if should_copy_slice(slice.len(), entry_len) {
        slice.len() as u64
    } else {
        entry_len as u64
    }
}

fn try_bind_existing_lease(cached: &CachedEntry, slice: &ValidatedSlice) -> Option<Bytes> {
    let lease = cached.egress_lease.existing()?;
    Some(wrap_shared_bytes(
        lease,
        slice.slice_from(&cached.value.data),
    ))
}

fn try_bind_immediate(
    cached: &CachedEntry,
    slice: &ValidatedSlice,
    admission: &Arc<ResponseAdmission>,
    priority: Priority,
) -> Option<Bytes> {
    let entry_len = cached.value.data.len();
    let slice_len = slice.len();
    if should_copy_slice(slice_len, entry_len) {
        if let Some(permit) = admission.try_acquire(priority, slice_len as u64) {
            return Some(permit.wrap_bytes(slice.copy_from(&cached.value.data)));
        }
        return try_bind_existing_lease(cached, slice);
    }
    let lease = cached
        .egress_lease
        .get_or_try_acquire(admission, priority, entry_len)?;
    Some(wrap_shared_bytes(
        lease,
        slice.slice_from(&cached.value.data),
    ))
}

struct EntryGetExecutor {
    read: Box<dyn PreparedRead>,
    client: Arc<BackendClient>,
    kind_metrics: metrics::KindMetricsHandle,
    request: FetchRequest,
}

impl EntryGetExecutor {
    async fn download_entry(&self, range: &Range<u64>) -> Result<CacheValue, ServiceError> {
        let Self {
            client,
            kind_metrics,
            request,
            read,
        } = self;

        kind_metrics.entry_request(&request.kind, metrics::EntryRequestType::Download);
        let out = client
            .scheduler
            .download_prepared(
                DownloadRequest {
                    replicas: &request.replicas,
                    object: &request.object,
                    range,
                    object_size: request.object_size,
                    checksum: request.checksum,
                },
                read.as_ref(),
            )
            .await?;
        kind_metrics.download_latency(&request.kind, out.latency);
        if out.hedged {
            kind_metrics.entry_request(&request.kind, metrics::EntryRequestType::Hedged);
        }
        if let Some(hedge) = out.hedge {
            client.metrics.hedge_count(
                &request.kind,
                &request.replicas[out.primary_replica_idx],
                hedge,
            );
        }
        if out.primary_replica_idx == 0 {
            kind_metrics.entry_request(&request.kind, metrics::EntryRequestType::ClientPref);
        }
        if out.used_replica_idx != out.primary_replica_idx {
            kind_metrics.entry_request(&request.kind, metrics::EntryRequestType::Fallback);
        }
        Ok(CacheValue {
            replica: request.replicas[out.used_replica_idx].clone(),
            mtime: out.piece.mtime,
            data: out.piece.data,
            object_size: out.piece.object_size,
            cached_at: now(),
        })
    }

    fn cache_key(&self, range: Range<u64>) -> CacheKey {
        CacheKey {
            kind: self.request.kind.clone(),
            object: self.request.object.clone(),
            range,
            checksum: self.request.checksum,
        }
    }

    async fn execute(
        self: Arc<Self>,
        range: Range<u64>,
        cache: Arc<Cache<CachedEntry, ServiceError>>,
        stream_budget: Option<Arc<StreamBudget>>,
    ) -> Result<Chunk, ServiceError> {
        let cache_key = self.cache_key(range);
        let lookup = EntryLookup {
            key: &cache_key,
            byterange: &self.request.byterange,
            object_size: self.request.object_size,
        };
        if let Some(budget) = stream_budget {
            fetch_stream_page_reserved(&cache, lookup, &budget, &self).await
        } else {
            fetch_unreserved(&cache, lookup, &self).await
        }
    }
}

async fn fetch_via_cache(
    cache: &Cache<CachedEntry, ServiceError>,
    cache_key: &CacheKey,
    executor: &Arc<EntryGetExecutor>,
) -> Result<(Arc<CachedEntry>, Option<NonZeroU32>), ServiceError> {
    executor
        .kind_metrics
        .entry_request(&cache_key.kind, EntryRequestType::Access);

    let (entry, outcome) = cache
        .get_or_fetch(
            executor.client.priority,
            executor.client.cache_tier,
            cache_key,
            {
                let executor = Arc::clone(executor);
                let range = cache_key.range.clone();
                move || async move { executor.download_entry(&range).await.map(CachedEntry::new) }
            },
        )
        .await
        .map_err(|err| match err {
            SingleflightError::Fill(err) => err,
            SingleflightError::TaskPanicked => ServiceError::FillPanicked,
        })?;

    let cached_at = record_entry_success(
        &executor.kind_metrics,
        &cache_key.kind,
        outcome,
        entry.value.cached_at,
    );
    Ok((entry, cached_at))
}

async fn fetch_unreserved(
    cache: &Cache<CachedEntry, ServiceError>,
    lookup: EntryLookup<'_>,
    executor: &Arc<EntryGetExecutor>,
) -> Result<Chunk, ServiceError> {
    let (entry, cached_at) = fetch_via_cache(cache, lookup.key, executor).await?;
    let slice = validate_entry_slice(lookup, &entry.value)?;
    let data = slice.slice_from(&entry.value.data);
    Ok(build_chunk(&entry.value, data, slice.range, cached_at))
}

async fn fetch_stream_page_reserved(
    cache: &Cache<CachedEntry, ServiceError>,
    lookup: EntryLookup<'_>,
    stream_budget: &Arc<StreamBudget>,
    executor: &Arc<EntryGetExecutor>,
) -> Result<Chunk, ServiceError> {
    // Speculative prefetches can retain a full backing page until polled, so reserve the full
    // expected entry until `bind_with_permit` shrinks or attaches it.
    let prefetch_bytes = expected_entry_bytes(&lookup.key.range, lookup.object_size);
    let chunk_permit = stream_budget.acquire_chunk(prefetch_bytes).await;
    let (entry, cached_at) = fetch_via_cache(cache, lookup.key, executor).await?;
    let slice = validate_entry_slice(lookup, &entry.value)?;
    let data = match chunk_permit {
        StreamChunkPermit::Global(permit) => bind_with_permit(&entry, &slice, permit),
        StreamChunkPermit::StreamSlot(slot) => {
            if should_copy_slice(slice.len(), entry.value.data.len()) {
                wrap_guarded(slice.copy_from(&entry.value.data), slot)
            } else if let Some(data) = try_bind_existing_lease(&entry, &slice) {
                drop(slot);
                data
            } else {
                wrap_guarded(slice.slice_from(&entry.value.data), slot)
            }
        }
    };
    Ok(build_chunk(&entry.value, data, slice.range, cached_at))
}

#[derive(Clone, Copy)]
enum EntryMetricState {
    UnrecordedMemoryHit,
    Recorded(Option<NonZeroU32>),
}

impl EntryMetricState {
    fn resolve(
        self,
        kind_metrics: &metrics::KindMetricsHandle,
        kind: &ObjectKind,
        cached_at: u32,
    ) -> Option<NonZeroU32> {
        match self {
            Self::UnrecordedMemoryHit => record_memory_hit_metrics(kind_metrics, kind, cached_at),
            Self::Recorded(cached_at) => cached_at,
        }
    }
}

enum WaitForEntry {
    Shared(Chunk),
    Permit(ResponsePermit, Arc<tokio::sync::Notify>),
}

async fn wait_for_permit_or_lease(
    service: &CacheyService,
    priority: Priority,
    lookup: EntryLookup<'_>,
    mut entry: Arc<CachedEntry>,
    mut slice: ValidatedSlice,
    metric_state: EntryMetricState,
    kind_metrics: &metrics::KindMetricsHandle,
) -> Result<WaitForEntry, ServiceError> {
    let admission = &service.response_admission;
    let deadline = admission.deadline()?;

    loop {
        let entry_len = entry.value.data.len();
        let needed_bytes = exact_needed_bytes(&slice, entry_len);
        let lease_notify = entry.egress_lease.waiter_notify();

        let acquired = {
            let mut notified = std::pin::pin!(lease_notify.notified());
            notified.as_mut().enable();
            if let Some(lease) = entry.egress_lease.existing() {
                let cached_at =
                    metric_state.resolve(kind_metrics, &lookup.key.kind, entry.value.cached_at);
                let data = wrap_shared_bytes(lease, slice.slice_from(&entry.value.data));
                return Ok(WaitForEntry::Shared(build_chunk(
                    &entry.value,
                    data,
                    slice.range,
                    cached_at,
                )));
            }

            // Drop the entry before awaiting so an un-leased buffer is never pinned while waiting.
            drop(entry);

            tokio::select! {
                biased;
                () = &mut notified => None,
                permit = admission.acquire_until(priority, needed_bytes, deadline) => Some(permit?),
            }
        };
        if let Some(permit) = acquired {
            return Ok(WaitForEntry::Permit(permit, lease_notify));
        }

        let Some(next_entry) = service.cache.get_memory(priority, lookup.key) else {
            let permit = admission
                .acquire_until(priority, needed_bytes, deadline)
                .await?;
            return Ok(WaitForEntry::Permit(permit, lease_notify));
        };
        let next_slice = validate_entry_slice(lookup, &next_entry.value)?;
        if let Some(lease) = next_entry.egress_lease.existing() {
            let cached_at =
                metric_state.resolve(kind_metrics, &lookup.key.kind, next_entry.value.cached_at);
            let data = wrap_shared_bytes(lease, next_slice.slice_from(&next_entry.value.data));
            return Ok(WaitForEntry::Shared(build_chunk(
                &next_entry.value,
                data,
                next_slice.range,
                cached_at,
            )));
        }
        entry = next_entry;
        slice = next_slice;
    }
}

async fn fetch_single_reserved(
    service: &CacheyService,
    executor: Arc<EntryGetExecutor>,
    cache_key: CacheKey,
) -> Result<Chunk, ServiceError> {
    let admission = &service.response_admission;
    let priority = executor.client.priority;
    let kind_metrics = &executor.kind_metrics;
    let lookup = EntryLookup {
        key: &cache_key,
        byterange: &executor.request.byterange,
        object_size: executor.request.object_size,
    };
    let gate_bytes = page_budget_bytes(&cache_key.range, lookup.byterange, lookup.object_size);

    let (entry, metric_state) = if !admission.is_saturated(priority, gate_bytes) {
        let (entry, cached_at) = fetch_via_cache(&service.cache, &cache_key, &executor).await?;
        (entry, EntryMetricState::Recorded(cached_at))
    } else if let Some(entry) = service.cache.get_memory(priority, &cache_key) {
        (entry, EntryMetricState::UnrecordedMemoryHit)
    } else {
        return Err(ServiceError::ResponseOverloaded);
    };

    let slice = match validate_entry_slice(lookup, &entry.value) {
        Ok(slice) => slice,
        Err(err) => {
            let _ = metric_state.resolve(kind_metrics, &cache_key.kind, entry.value.cached_at);
            return Err(err);
        }
    };
    if let Some(data) = try_bind_immediate(&entry, &slice, admission, priority) {
        let cached_at = metric_state.resolve(kind_metrics, &cache_key.kind, entry.value.cached_at);
        return Ok(build_chunk(&entry.value, data, slice.range, cached_at));
    }

    let (permit, prior_notify) = match wait_for_permit_or_lease(
        service,
        priority,
        lookup,
        entry,
        slice,
        metric_state,
        kind_metrics,
    )
    .await?
    {
        WaitForEntry::Shared(chunk) => return Ok(chunk),
        WaitForEntry::Permit(permit, prior_notify) => (permit, prior_notify),
    };

    let (entry, cached_at) = if let Some(entry) = service.cache.get_memory(priority, &cache_key) {
        let cached_at = metric_state.resolve(kind_metrics, &cache_key.kind, entry.value.cached_at);
        (entry, cached_at)
    } else {
        fetch_via_cache(&service.cache, &cache_key, &executor).await?
    };

    let slice = validate_entry_slice(lookup, &entry.value)?;
    let entry_len = entry.value.data.len();
    let data = if permit.reserved_bytes() >= exact_needed_bytes(&slice, entry_len) {
        let data = bind_with_permit(&entry, &slice, permit);
        if !should_copy_slice(slice.len(), entry_len) {
            prior_notify.notify_waiters();
        }
        data
    } else if let Some(data) = try_bind_existing_lease(&entry, &slice) {
        drop(permit);
        prior_notify.notify_waiters();
        data
    } else {
        return Err(ServiceError::ResponseOverloaded);
    };
    Ok(build_chunk(&entry.value, data, slice.range, cached_at))
}

fn now() -> u32 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    u32::try_from(secs).unwrap_or(u32::MAX).max(1)
}

#[cfg(test)]
mod tests {
    use std::{
        future::ready,
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    #[cfg(feature = "s3")]
    use aws_config::BehaviorVersion;
    #[cfg(feature = "s3")]
    use aws_sdk_s3::config::{Credentials, Region};
    #[cfg(any(feature = "s3", feature = "prometheus"))]
    use axum::Router;
    use axum::http::StatusCode;
    #[cfg(feature = "s3")]
    use axum::{
        extract::{Path, State},
        http::HeaderMap,
        routing::get,
    };
    use bytes::Bytes;
    use bytesize::ByteSize;
    use futures::TryStreamExt;

    #[cfg(feature = "s3")]
    use super::CachedEntry;
    #[cfg(feature = "s3")]
    use super::MAX_OBJECT_SIZE;
    #[cfg(feature = "prometheus")]
    use super::metrics;
    use super::{
        CacheyService, FetchRequest, PAGE_SIZE, RegisteredBackend, ResponseLimits, ServiceConfig,
        ServiceError, pagerange,
    };
    #[cfg(feature = "s3")]
    use crate::cache::{CacheKey, CacheValue};
    use crate::{
        cache::{CacheConfig, CacheTier},
        object_store::{
            Backend, DownloadError, DownloadLimits, Downloader, ObjectPiece, PrepareRequest,
            ReadRequest, ReplicaLimits,
        },
        types::{Checksum, ObjectKey, ObjectKind, Priority, ReplicaList, ReplicaName},
    };

    #[cfg(feature = "s3")]
    #[derive(Debug, Clone)]
    struct MockS3State {
        expected_bucket: String,
        expected_key: String,
        object: Bytes,
        request_count: Arc<AtomicUsize>,
        response_delay: Duration,
    }

    #[cfg(feature = "s3")]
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

    #[cfg(feature = "s3")]
    async fn spawn_mock_s3_server(
        bucket: &ReplicaName,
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
        let (endpoint, handle) = serve_mock_s3(app).await;
        (endpoint, request_count, handle)
    }

    #[cfg(feature = "s3")]
    async fn serve_mock_s3(app: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let endpoint = format!("http://{}", listener.local_addr().expect("local addr"));
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve mock s3");
        });
        (endpoint, handle)
    }

    #[cfg(feature = "s3")]
    fn service(endpoint: &str, memory_size: ByteSize) -> CacheyService {
        service_with_backends(
            memory_size,
            vec![RegisteredBackend::new("s3", mock_s3_client(endpoint))],
        )
        .expect("service")
    }

    fn service_with_backends(
        memory_size: ByteSize,
        backends: Vec<RegisteredBackend>,
    ) -> eyre::Result<CacheyService> {
        CacheyService::from_config(ServiceConfig {
            backends,
            cache: CacheConfig {
                memory_size,
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits::default(),
            response_limits: ResponseLimits::default(),
        })
    }

    #[cfg(feature = "s3")]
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

    #[test]
    fn registration_requires_unique_valid_backend_names() {
        let too_long = "a".repeat(65);
        for (names, expected) in [
            (&[][..], "At least one backend"),
            (&["s3", "s3"], "Duplicate backend name 's3'"),
            (&["archive", "archive"], "Duplicate backend name 'archive'"),
            (&[""], "Invalid backend name"),
            (&["S3"], "Invalid backend name"),
            (&["1store"], "Invalid backend name"),
            (&["cold-store"], "Invalid backend name"),
            (&[&too_long], "Invalid backend name"),
        ] {
            let backends = names
                .iter()
                .map(|&name| RegisteredBackend::new(name, TestBackend::default()))
                .collect();
            let result = service_with_backends(ByteSize::mib(16), backends);
            assert!(
                result.is_err_and(|error| error.to_string().contains(expected)),
                "{names:?}"
            );
        }
    }

    #[test]
    fn service_requires_download_memory_for_a_full_page() {
        for max_inflight_bytes in [PAGE_SIZE - 1, PAGE_SIZE] {
            let result = CacheyService::from_config(ServiceConfig {
                backends: vec![RegisteredBackend::new("archive", TestBackend::default())],
                cache: CacheConfig {
                    memory_size: ByteSize::mib(16),
                    ..CacheConfig::default()
                },
                download_limits: DownloadLimits {
                    max_inflight_bytes,
                    ..DownloadLimits::default()
                },
                response_limits: ResponseLimits::default(),
            });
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

    #[cfg(all(feature = "s3", feature = "prometheus"))]
    #[tokio::test]
    async fn full_address_space_records_all_pages() {
        crate::metrics::ensure_installed();
        let service = service("http://unused.invalid", ByteSize::mib(16));

        drop(service.get(
            FetchRequest {
                backend: None,
                kind: ObjectKind::new("full-address-space").unwrap(),
                object: ObjectKey::new("object").unwrap(),
                replicas: ReplicaName::new("bucket").unwrap().into(),
                byterange: 0..1 << 40,
                object_size: None,
                checksum: None,
                exact: false,
                config: None,
            },
            NonZeroUsize::MIN,
        ));
        let snapshot = crate::metrics::render();
        assert!(
            std::str::from_utf8(&snapshot)
                .unwrap()
                .contains("cachey_fetch_request_entries_sum{kind=\"full-address-space\"} 65536\n")
        );
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn pages_must_agree_with_the_first_delivered_object_size() {
        let kind = ObjectKind::new("size-consistency").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let replicas = ReplicaList::from(replica.clone());
        let data = Bytes::from(vec![7; 2 * PAGE_SIZE as usize]);
        let (endpoint, _, server_handle) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(64));
        service.cache.insert_memory(
            Priority::Normal,
            CacheTier::MemoryAndDisk,
            CacheKey {
                kind: kind.clone(),
                object: object.clone(),
                range: PAGE_SIZE..2 * PAGE_SIZE,
                checksum: None,
            },
            CachedEntry::new(CacheValue {
                replica,
                mtime: 0,
                data: data.slice(PAGE_SIZE as usize..),
                object_size: 3 * PAGE_SIZE,
                cached_at: 1,
            }),
        );
        let read = |range| {
            service.clone().get(
                FetchRequest {
                    backend: None,
                    kind: kind.clone(),
                    object: object.clone(),
                    replicas: replicas.clone(),
                    byterange: range,
                    object_size: None,
                    checksum: None,
                    exact: false,
                    config: None,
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

    /// A size its replica disagrees with fails the read without shortening the cached page.
    /// A range past a known size fails without a download, and one past the actual end is
    /// unsatisfiable whatever size was passed.
    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn object_size_must_match_the_replica_but_never_shortens_a_page() {
        let kind = ObjectKind::new("object-size").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let data = Bytes::from(vec![7; 4096]);
        let (endpoint, request_count, server_handle) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(16));
        let read = |range, object_size| {
            service
                .clone()
                .get(
                    FetchRequest {
                        backend: None,
                        kind: kind.clone(),
                        object: object.clone(),
                        replicas: replica.clone().into(),
                        byterange: range,
                        object_size: Some(object_size),
                        checksum: None,
                        exact: false,
                        config: None,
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
    /// is checked against the size its replica reported.
    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn reads_share_an_entry_only_for_the_same_range() {
        let kind = ObjectKind::new("exact-reads").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let data = Bytes::from(
            (0..4096)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let (endpoint, request_count, server_handle) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(16));
        let read = |range, object_size, exact| {
            service
                .clone()
                .get(
                    FetchRequest {
                        backend: None,
                        kind: kind.clone(),
                        object: object.clone(),
                        replicas: replica.clone().into(),
                        byterange: range,
                        object_size,
                        checksum: None,
                        exact,
                        config: None,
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
            .get_memory(
                Priority::Normal,
                &CacheKey {
                    kind: kind.clone(),
                    object: object.clone(),
                    range: 100..200,
                    checksum: None,
                },
            )
            .expect("exact entry");
        assert_eq!(cached.value.data, data.slice(100..200));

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

    #[cfg(all(feature = "s3", feature = "prometheus"))]
    #[tokio::test]
    async fn concurrent_reads_with_different_replica_orders_share_one_download() {
        crate::metrics::ensure_installed();
        let kind = ObjectKind::new("coalesced-reads").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let peer = ReplicaName::new("peer").unwrap();
        let object_data = Bytes::from(
            (0..4096)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );

        let (endpoint, request_count, server_handle) = spawn_mock_s3_server(
            &replica,
            &object,
            object_data.clone(),
            Duration::from_millis(50),
        )
        .await;
        let service = service(&endpoint, ByteSize::mib(16));

        let read = |range, replicas: [ReplicaName; 2]| {
            service
                .clone()
                .get(
                    FetchRequest {
                        backend: None,
                        kind: kind.clone(),
                        object: object.clone(),
                        replicas: ReplicaList::new(replicas).unwrap(),
                        byterange: range,
                        object_size: None,
                        checksum: None,
                        exact: false,
                        config: None,
                    },
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };
        let ranges = [10..100, 50..200];
        let (left, right) = tokio::join!(
            biased;
            read(ranges[0].clone(), [replica.clone(), peer.clone()]),
            read(ranges[1].clone(), [peer, replica.clone()]),
        );

        assert_eq!(request_count.load(Ordering::Relaxed), 1);
        for (range, chunks) in ranges.into_iter().zip([left, right]) {
            let chunks = chunks.expect("read");
            assert_eq!(chunks.len(), 1);
            assert_eq!(
                chunks[0].data,
                object_data.slice(range.start as usize..range.end as usize)
            );
            assert_eq!(chunks[0].replica, replica);
            assert_eq!(chunks[0].range, range);
            assert_eq!(chunks[0].cached_at, None);
        }
        let snapshot = crate::metrics::render();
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

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn rejects_known_object_size_exceeding_max_object_size() {
        let service = service("http://unused.invalid", ByteSize::mib(16));
        let result = service
            .get(
                FetchRequest {
                    backend: None,
                    kind: ObjectKind::new("oversized-object").unwrap(),
                    object: ObjectKey::new("object").unwrap(),
                    replicas: ReplicaName::new("bucket").unwrap().into(),
                    byterange: 0..4,
                    object_size: Some(MAX_OBJECT_SIZE + 1),
                    checksum: None,
                    exact: false,
                    config: None,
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

    #[cfg(all(feature = "s3", feature = "server"))]
    async fn spawn_http2_service(
        replica: &ReplicaName,
        object: &ObjectKey,
        data: Bytes,
        memory: ByteSize,
    ) -> (
        std::net::SocketAddr,
        axum_server::Handle<std::net::SocketAddr>,
        tokio::task::JoinHandle<()>,
    ) {
        let (s3_endpoint, _, s3_handle) =
            spawn_mock_s3_server(replica, object, data, Duration::ZERO).await;
        let app = service(&s3_endpoint, memory).into_router();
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

    #[cfg(all(feature = "s3", feature = "server"))]
    #[tokio::test]
    async fn http2_single_chunk_omits_trailers_and_multi_page_includes_them() {
        use http_body::Body as _;
        use http_body_util::BodyExt;

        let kind = ObjectKind::new("h2-framing").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let data = Bytes::from(
            (0..PAGE_SIZE as usize + 128)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let (addr, server_handle, s3_handle) =
            spawn_http2_service(&replica, &object, data.clone(), ByteSize::mib(64)).await;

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
            .header("c0-bucket", &*replica)
            .body(http_body_util::Empty::new())
            .unwrap();
        let single_resp = client.request(single_req).await.unwrap();
        assert_eq!(single_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(single_resp.headers()["c0-status"], "0-1023; bucket; 0");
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
            .header("c0-bucket", &*replica)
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
        assert_eq!(
            trailers["c0-status"],
            format!("{PAGE_SIZE}-{}; bucket; 0", data.len() - 1)
        );

        server_handle.shutdown();
        s3_handle.abort();
    }

    #[cfg(all(feature = "s3", feature = "server"))]
    #[tokio::test]
    async fn http2_early_eof_multi_page_range_omits_trailers() {
        use http_body::Body as _;
        use http_body_util::BodyExt;

        let kind = ObjectKind::new("h2-early-eof").unwrap();
        let object = ObjectKey::new("small-object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let data = Bytes::from(vec![0x5a; 1024]);
        let (addr, server_handle, s3_handle) =
            spawn_http2_service(&replica, &object, data.clone(), ByteSize::mib(16)).await;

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
            .header("c0-bucket", &*replica)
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

    async fn oneshot<S>(router: &S, request: http::request::Builder) -> axum::response::Response
    where
        S: Clone
            + axum::ServiceExt<
                http::Request<axum::body::Body>,
                Response = axum::response::Response,
                Error = std::convert::Infallible,
            >,
    {
        let mut router = router.clone();
        std::future::poll_fn(|cx| router.poll_ready(cx))
            .await
            .unwrap();
        router
            .call(request.body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[cfg(all(feature = "s3", feature = "prometheus"))]
    #[tokio::test]
    async fn s3_applies_retry_overrides_and_validates_headers_on_hits() {
        use axum::response::IntoResponse as _;

        crate::metrics::ensure_installed();
        let reads = Arc::new(AtomicUsize::new(0));
        let attempts = reads.clone();
        let app = Router::new().route(
            "/bucket/object",
            get(move || async move {
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "<Error><Code>InternalError</Code></Error>",
                    )
                        .into_response();
                }
                (
                    StatusCode::PARTIAL_CONTENT,
                    [("content-range", "bytes 0-3/4")],
                    "data",
                )
                    .into_response()
            }),
        );
        let (endpoint, server) = serve_mock_s3(app).await;
        let router = service(&endpoint, ByteSize::mib(16)).into_router();
        let get =
            || http::Request::get("/fetch/photos%3Barchive/object").header("range", "bytes=0-3");
        let with_replica = || get().header("c0-replica", "bucket");
        let send = |request| oneshot(&router, request);

        let with_retry = || {
            with_replica()
                .header("c0-backend", "s3")
                .header("c0-config", "ma=2 ib=1 mb=1")
        };
        let (first, waiter) = tokio::join!(
            biased;
            send(with_replica().header("c0-config", "ma=1")),
            send(with_retry()),
        );
        assert_eq!(first.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(waiter.status(), first.status());
        assert_eq!(reads.swap(0, Ordering::Relaxed), 1);

        let response = send(with_retry()).await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        assert_eq!(response.headers()["c0-status"], "0-3; bucket; 0");

        let hit = send(get().header("c0-replica", "unknown-bucket")).await;
        assert_eq!(hit.status(), StatusCode::PARTIAL_CONTENT);
        for invalid in [
            get(), // The implicit replica would be "photos;archive".
            get().header("c0-bucket", "a;b"),
            get().header("c0-replica", "a;b"),
            with_replica().header("c0-backend", "missing"),
            with_replica().header("c0-backend", ""),
            with_replica().header("c0-backend", &[0xff][..]),
            with_replica()
                .header("c0-backend", "s3")
                .header("c0-backend", "s3"),
            with_replica().header("c0-config", "ma=0"),
            with_replica().header("c0-config", &[0xff][..]),
        ] {
            assert_eq!(send(invalid).await.status(), StatusCode::BAD_REQUEST);
        }
        assert_eq!(reads.load(Ordering::Relaxed), 2);
        let snapshot = crate::metrics::render();
        let text = std::str::from_utf8(&snapshot).unwrap();
        assert!(text.contains("cachey_fetch_request_bytes_count{kind=\"photos;archive\"} 4\n"));
        assert!(text.contains("cachey_fetch_request_entries_count{kind=\"photos;archive\"} 4\n"));
        server.abort();
    }

    #[cfg(all(feature = "s3", feature = "prometheus"))]
    #[tokio::test]
    async fn named_s3_clients_use_distinct_endpoints_and_share_cache_fills() {
        use http_body_util::BodyExt as _;

        crate::metrics::ensure_installed();
        let replica = ReplicaName::new("bucket").unwrap();
        let key = ObjectKey::new("object").unwrap();
        let data = Bytes::from_static(b"abcdefg");
        let (s3_endpoint, s3_reads, s3_server) =
            spawn_mock_s3_server(&replica, &key, data.clone(), Duration::ZERO).await;
        let (archive_endpoint, archive_reads, archive_server) =
            spawn_mock_s3_server(&replica, &key, data, Duration::ZERO).await;
        let archive = RegisteredBackend::new("archive", mock_s3_client(&archive_endpoint));
        let s3 = RegisteredBackend::new("s3", mock_s3_client(&s3_endpoint));
        let router = service_with_backends(ByteSize::mib(16), vec![archive, s3])
            .unwrap()
            .into_router();
        let get = |range: &str| {
            http::Request::get("/fetch/archive/object")
                .header("range", range)
                .header("c0-exact", "true")
        };
        let from_archive = |range: &str| {
            get(range)
                .header("c0-replica", "bucket")
                .header("c0-backend", "archive")
                .header("c0-config", "ma=1")
        };
        let read = async |request| {
            let response = oneshot(&router, request).await;
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            response.into_body().collect().await.unwrap().to_bytes()
        };

        // Even a kind named after a registered client defaults to S3.
        let (first, waiter) = tokio::join!(
            biased;
            read(get("bytes=2-4").header("c0-bucket", "bucket")),
            read(from_archive("bytes=2-4")),
        );
        assert_eq!(first, "cde");
        assert_eq!(waiter, first);
        assert_eq!(read(from_archive("bytes=2-4")).await, first);
        assert_eq!(archive_reads.load(Ordering::Relaxed), 0);

        assert_eq!(read(from_archive("bytes=5-6")).await, "fg");
        assert_eq!(archive_reads.load(Ordering::Relaxed), 1);
        assert_eq!(s3_reads.load(Ordering::Relaxed), 1);

        let response = oneshot(&router, http::Request::get("/metrics")).await;
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let text = std::str::from_utf8(&body).unwrap();
        for backend in ["s3", "archive"] {
            let series = format!(
                r#"cachey_replica_consecutive_failures{{backend="{backend}",replica="bucket"}} 0"#
            );
            assert!(text.lines().any(|line| line == series), "expected {series}");
        }
        s3_server.abort();
        archive_server.abort();
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn metrics_facade_exports_cachey_and_custom_metrics_together() -> eyre::Result<()> {
        crate::metrics::ensure_installed();
        let fetch = RegisteredBackend::new("fetch", TestBackend::default());
        let service =
            service_with_backends(ByteSize::mib(16), vec![fetch])?.with_connection_counter(|| 0);
        metrics::fetch_request_bytes(&ObjectKind::new("test").unwrap(), 42);
        ::metrics::counter!("custom_backend_retries_total", "backend" => "fetch").increment(3);
        let snapshot = service.metrics_text();
        let text = std::str::from_utf8(&snapshot)?;
        assert!(text.contains("# TYPE cachey_fetch_request_bytes histogram"));
        assert!(text.contains("custom_backend_retries_total{backend=\"fetch\"} 3\n"));
        assert!(text.contains("cachey_connections "));
        assert!(text.contains("process_cpu_seconds_total "), "{text}");
        #[cfg(feature = "mimalloc")]
        {
            assert!(text.contains("mimalloc_allocated_bytes "), "{text}");
            assert!(
                text.contains("# TYPE mimalloc_allocation_size_bytes histogram"),
                "{text}"
            );
        }
        #[cfg(not(feature = "mimalloc"))]
        assert!(!text.contains("mimalloc_allocated_bytes "), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn debug_mimalloc_stats_route_reflects_feature_flag() {
        use http_body_util::BodyExt as _;

        let backend = RegisteredBackend::new("s3", TestBackend::default());
        let service = service_with_backends(ByteSize::mib(16), vec![backend]).unwrap();
        let router = service.into_router();
        let response = oneshot(&router, http::Request::get("/debug/mimalloc/stats")).await;

        #[cfg(feature = "mimalloc")]
        {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get(http::header::CONTENT_TYPE).unwrap(),
                "application/json"
            );
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(parsed["stat_version"], 7);
        }
        #[cfg(not(feature = "mimalloc"))]
        {
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(body.as_ref(), b"mimalloc not enabled");
        }
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn default_backend_shares_replica_metrics_across_kinds_and_supports_isolated_observe() {
        use http_body_util::BodyExt as _;

        crate::metrics::ensure_installed();
        let backend = RegisteredBackend::new("s3", TestBackend::default());
        let service = service_with_backends(ByteSize::mib(16), vec![backend]).unwrap();
        let router = service.clone().into_router();
        for (index, kind) in ["one", "two"].into_iter().enumerate() {
            let request = http::Request::get(format!("/fetch/{kind}/object"))
                .header("range", "bytes=2-4")
                .header("c0-exact", "true")
                .header("c0-replica", "short")
                .header("c0-config", "42");
            let response = oneshot(&router, request).await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

            let response = oneshot(&router, http::Request::get("/metrics")).await;
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let text = std::str::from_utf8(&body).unwrap();
            let count = index + 1;
            let failures = format!(
                r#"cachey_replica_consecutive_failures{{backend="s3",replica="short"}} {count}"#
            );
            assert!(
                text.lines().any(|line| line == failures),
                "expected {failures}"
            );
        }

        // Embedders using their own metrics recorder can call observe_metrics() directly.
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || service.observe_metrics());
        let isolated = handle.render();
        assert!(
            isolated
                .contains(r#"cachey_replica_consecutive_failures{backend="s3",replica="short"} 2"#),
            "{isolated}"
        );
    }

    enum TestReplica {
        Absent,
        Short,
        Truncated,
        Good,
    }

    #[derive(Debug, Default)]
    struct TestBackend {
        calls: Arc<parking_lot::Mutex<Vec<String>>>,
        parses: Arc<AtomicUsize>,
    }

    impl Backend for TestBackend {
        type Config = u32;
        type Replica = TestReplica;
        type Request = ();

        fn parse_config(&self, value: &str) -> Result<u32, &'static str> {
            self.parses.fetch_add(1, Ordering::Relaxed);
            value.parse().map_err(|_| "Expected a number")
        }

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
            match name.as_ref() {
                "absent" => Some(TestReplica::Absent),
                "short" => Some(TestReplica::Short),
                "truncated" => Some(TestReplica::Truncated),
                "good" => Some(TestReplica::Good),
                _ => None,
            }
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        fn read(
            &self,
            request: ReadRequest<'_, Self>,
        ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> {
            assert!(request.deadline > tokio::time::Instant::now());
            assert_eq!(request.range, &(2..5));
            self.calls.lock().push(request.replica_name.to_string());
            match &**request.object {
                "conflict" => return ready(Err(DownloadError::Conflict)),
                "unknown-replica" => return ready(Err(DownloadError::UnknownReplica)),
                _ => {}
            }
            assert_eq!(*request.config, 42);
            let (data, object_size) = match request.replica {
                TestReplica::Absent => return ready(Err(DownloadError::NoSuchKey)),
                TestReplica::Short => (Bytes::from_static(b"cd"), 7),
                TestReplica::Truncated => {
                    request.received_headers(3);
                    (Bytes::from_static(b"cd"), 4)
                }
                TestReplica::Good => (Bytes::from_static(b"cde"), 7),
            };
            ready(Ok(ObjectPiece::new(0, data, object_size)))
        }
    }

    #[tokio::test]
    async fn backend_checks_replicas_before_lookup_and_stops_on_terminal_errors() {
        use http_body_util::BodyExt as _;

        let reader = TestBackend::default();
        let calls = reader.calls.clone();
        let parses = reader.parses.clone();
        let router = service_with_backends(
            ByteSize::mib(16),
            vec![RegisteredBackend::new("archive", reader)],
        )
        .unwrap()
        .into_router();
        let get = |key: &str, header: &'static str, replicas: &[&str], config: Option<&str>| {
            let mut request = http::Request::get(format!("/fetch/photos/{key}"))
                .header("c0-backend", "archive")
                .header("range", "bytes=2-4")
                .header("c0-exact", "true");
            for &name in replicas {
                request = request.header(header, name);
            }
            if let Some(value) = config {
                request = request.header("c0-config", value);
            }
            oneshot(&router, request)
        };
        let replicas = ["absent", "short", "truncated", "good"];
        for (key, status) in [
            ("conflict", StatusCode::CONFLICT),
            ("unknown-replica", StatusCode::BAD_REQUEST),
        ] {
            let response = get(key, "c0-replica", &replicas, None).await;
            assert_eq!(response.status(), status, "{key}");
            assert_eq!(&*calls.lock(), &["absent"]);
            calls.lock().clear();
        }
        assert_eq!(parses.load(Ordering::Relaxed), 0);

        for (header, names) in [
            ("c0-replica", replicas),
            ("c0-bucket", ["good", "truncated", "short", "absent"]),
        ] {
            let response = get("piece", header, &names, Some("42")).await;
            assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(response.headers()["content-range"], "bytes 2-4/7");
            assert_eq!(
                response.into_body().collect().await.unwrap().to_bytes(),
                "cde"
            );
            assert_eq!(&*calls.lock(), &replicas);
        }
        let legacy = http::Request::get("/fetch/photos/piece")
            .header("range", "bytes=2-4")
            .header("c0-exact", "true")
            .header("c0-bucket", "good");
        assert_eq!(
            oneshot(&router, legacy).await.status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(parses.load(Ordering::Relaxed), 2);
        for (names, config) in [
            (&["good", "unknown"][..], None),
            (&replicas[..], Some("ct=1")),
        ] {
            assert_eq!(
                get("piece", "c0-replica", names, config).await.status(),
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(&*calls.lock(), &replicas);
    }

    #[tokio::test]
    async fn direct_download_rejects_an_unknown_fallback_before_reading() {
        let backend = TestBackend::default();
        let calls = backend.calls.clone();
        let downloader =
            Downloader::new(backend, DownloadLimits::default(), Arc::default()).unwrap();
        let replicas =
            ReplicaList::new(["good", "unknown"].map(|name| ReplicaName::new(name).unwrap()))
                .unwrap();
        let result = downloader
            .download(
                &replicas,
                ObjectKey::new("piece").unwrap(),
                &(2..5),
                None,
                &42,
            )
            .await;
        assert!(matches!(result, Err(DownloadError::UnknownReplica)));
        assert!(calls.lock().is_empty());
    }

    #[tokio::test]
    async fn pages_and_body_retry_share_one_resolved_replica() {
        #[derive(Debug)]
        struct Paged;

        impl Backend for Paged {
            type Config = ();
            type Replica = AtomicUsize;
            type Request = ();

            fn resolve_replica(&self, _: &ReplicaName) -> Option<Self::Replica> {
                Some(AtomicUsize::new(0))
            }

            fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
                Ok(())
            }

            fn read(
                &self,
                request: ReadRequest<'_, Self>,
            ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> {
                let attempt = request.replica.fetch_add(1, Ordering::Relaxed);
                if attempt == 0 {
                    return ready(Err(DownloadError::BodyStreaming("interrupted".into())));
                }
                let object_size = PAGE_SIZE + 1;
                let len = request.range.end.min(object_size) - request.range.start;
                ready(Ok(ObjectPiece::new(
                    0,
                    Bytes::from(vec![attempt as u8; len as usize]),
                    object_size,
                )))
            }
        }

        let service = service_with_backends(
            ByteSize::mib(32),
            vec![RegisteredBackend::new("paged", Paged)],
        )
        .unwrap();
        let request = FetchRequest {
            backend: Some("paged".parse().unwrap()),
            kind: ObjectKind::new("pages").unwrap(),
            object: ObjectKey::new("object").unwrap(),
            replicas: ReplicaName::new("primary").unwrap().into(),
            byterange: PAGE_SIZE - 1..PAGE_SIZE + 1,
            object_size: None,
            checksum: None,
            exact: false,
            config: None,
        };
        let chunks = service
            .get(request, NonZeroUsize::MIN)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].data.as_ref(), &[1]);
        assert_eq!(chunks[1].data.as_ref(), &[2]);
    }

    #[cfg(feature = "s3")]
    #[tokio::test]
    async fn fetch_single_chunk_egress_counts_only_polled_bodies() {
        use http_body_util::BodyExt as _;

        let kind = ObjectKind::new("egress-accounting").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let object = ObjectKey::new("small").unwrap();
        let data = Bytes::from(vec![0xab; 4096]);
        let (endpoint, _, s3) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let svc = service(&endpoint, ByteSize::mib(16));
        let router = svc.clone().into_router();

        let send = |method: http::Method, range: &str| {
            let req = http::Request::builder()
                .method(method)
                .uri(format!("/fetch/{kind}/{object}"))
                .header(http::header::RANGE, range)
                .header("c0-bucket", &*replica);
            let response = oneshot(&router, req);
            async move {
                let resp = response.await;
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

    #[tokio::test]
    async fn registration_validates_per_backend_download_limits() {
        for (backend, expected) in [
            (
                RegisteredBackend::new("native", TestBackend::default())
                    .with_replica_timeout(Duration::ZERO),
                "replica timeout must be positive",
            ),
            (
                RegisteredBackend::new("native", TestBackend::default())
                    .with_download_timeout(Duration::ZERO),
                "download timeout must be positive",
            ),
            (
                RegisteredBackend::new("native", TestBackend::default())
                    .with_download_timeout(Duration::MAX),
                "download timeout exceeds the clock's supported range",
            ),
            (
                RegisteredBackend::new("native", TestBackend::default())
                    .with_hedge_budget_percent(101),
                "hedge budget must be between 0 and 100 percent",
            ),
            (
                RegisteredBackend::new("native", TestBackend::default()).with_replica_limits(
                    ReplicaLimits {
                        max_inflight_requests: Some(0),
                        ..ReplicaLimits::default()
                    },
                ),
                "max_inflight_requests",
            ),
        ] {
            let error = service_with_backends(ByteSize::mib(16), vec![backend])
                .err()
                .expect("invalid backend limits must be rejected");
            let message = error.to_string();
            assert!(
                message.contains("native") && message.contains(expected),
                "unexpected error: {message}"
            );
        }

        for backend in [
            RegisteredBackend::new("tight", TestBackend::default())
                .with_replica_timeout(Duration::from_millis(1))
                .with_download_timeout(Duration::from_millis(1))
                .with_hedge_budget_percent(0)
                .with_replica_locality_margin(Duration::ZERO),
            RegisteredBackend::new("full_hedge", TestBackend::default())
                .with_hedge_budget_percent(100)
                .with_replica_locality_margin(Duration::MAX),
        ] {
            service_with_backends(ByteSize::mib(16), vec![backend]).expect("valid boundary limits");
        }
    }

    #[derive(Debug)]
    struct DelayedServiceBackend {
        delays: std::collections::HashMap<&'static str, Option<Duration>>,
        calls: Arc<parking_lot::Mutex<std::collections::HashMap<String, usize>>>,
        observe_deadline: bool,
    }

    impl Backend for DelayedServiceBackend {
        type Config = ();
        type Replica = Option<Duration>;
        type Request = ();

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
            self.delays.get(name.as_ref()).copied()
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
            *self
                .calls
                .lock()
                .entry(request.replica_name.to_string())
                .or_default() += 1;
            match *request.replica {
                Some(delay) => {
                    tokio::time::sleep(delay).await;
                    Ok(ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
                }
                None if self.observe_deadline => {
                    let started = tokio::time::Instant::now();
                    request.received_headers(4);
                    tokio::time::sleep_until(request.deadline).await;
                    Err(DownloadError::Timeout {
                        replica: request.replica_name.clone(),
                        timeout: started.elapsed(),
                    })
                }
                None => std::future::pending().await,
            }
        }
    }

    #[derive(Debug)]
    struct GatedBackend {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl Backend for GatedBackend {
        type Config = ();
        type Replica = ();
        type Request = ();

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(
            &self,
            _request: ReadRequest<'_, Self>,
        ) -> Result<ObjectPiece, DownloadError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.entered.notify_one();
            self.release.notified().await;
            Ok(ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
        }
    }

    #[derive(Debug)]
    struct ScriptedDelayBackend {
        delays: parking_lot::Mutex<std::collections::VecDeque<Duration>>,
        calls: Arc<AtomicUsize>,
    }

    impl ScriptedDelayBackend {
        fn new(delays: impl IntoIterator<Item = Duration>) -> (Self, Arc<AtomicUsize>) {
            let calls = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    delays: parking_lot::Mutex::new(delays.into_iter().collect()),
                    calls: Arc::clone(&calls),
                },
                calls,
            )
        }
    }

    impl Backend for ScriptedDelayBackend {
        type Config = ();
        type Replica = ();
        type Request = ();

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(
            &self,
            _request: ReadRequest<'_, Self>,
        ) -> Result<ObjectPiece, DownloadError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let delay = self.delays.lock().pop_front().unwrap_or(Duration::ZERO);
            tokio::time::sleep(delay).await;
            Ok(ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
        }
    }

    fn exact_fetch_request(
        backend: Option<&str>,
        kind: &str,
        key: &str,
        replicas: &[&str],
    ) -> FetchRequest {
        FetchRequest {
            backend: backend.map(|name| name.parse().unwrap()),
            kind: ObjectKind::new(kind).unwrap(),
            object: ObjectKey::new(key).unwrap(),
            replicas: ReplicaList::new(
                replicas.iter().map(|name| ReplicaName::new(*name).unwrap()),
            )
            .unwrap(),
            byterange: 0..4,
            object_size: Some(4),
            checksum: None,
            exact: true,
            config: None,
        }
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn per_backend_timeouts_deprioritize_cold_replica_without_affecting_default_backend() {
        use std::collections::HashMap;

        crate::metrics::ensure_installed();
        for observe_deadline in [false, true] {
            let native_calls = Arc::new(parking_lot::Mutex::new(HashMap::new()));
            let native = RegisteredBackend::new(
                "native",
                DelayedServiceBackend {
                    delays: HashMap::from([("az_a", None), ("az_b", Some(Duration::ZERO))]),
                    calls: Arc::clone(&native_calls),
                    observe_deadline,
                },
            )
            .with_replica_timeout(Duration::from_millis(50))
            .with_download_timeout(Duration::from_secs(2));

            let s3_calls = Arc::new(parking_lot::Mutex::new(HashMap::new()));
            let s3 = RegisteredBackend::new(
                "s3",
                DelayedServiceBackend {
                    delays: HashMap::from([("slow", Some(Duration::from_millis(120)))]),
                    calls: Arc::clone(&s3_calls),
                    observe_deadline: false,
                },
            );

            let service = service_with_backends(ByteSize::mib(16), vec![s3, native]).unwrap();

            let first = service
                .clone()
                .get(
                    exact_fetch_request(Some("native"), "isolation", "k1", &["az_a", "az_b"]),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
                .await
                .expect("fallback should succeed on cold pod");
            assert_eq!(first[0].replica.as_ref(), "az_b");

            let metrics = service.metrics_text();
            let text = std::str::from_utf8(&metrics).unwrap();
            assert!(
                text.lines().any(|line| {
                    line == r#"cachey_replica_deprioritized{backend="native",replica="az_a"} 1"#
                }),
                "expected az_a deprioritized (observe_deadline={observe_deadline})"
            );
            assert!(
                text.lines().any(|line| {
                    line == r#"cachey_replica_consecutive_failures{backend="native",replica="az_a"} 1"#
                }),
                "expected az_a failure count (observe_deadline={observe_deadline})"
            );

            let second = service
                .clone()
                .get(
                    exact_fetch_request(Some("native"), "isolation", "k2", &["az_a", "az_b"]),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
                .await
                .expect("second read should hit healthy peer directly");
            assert_eq!(second[0].replica.as_ref(), "az_b");
            assert_eq!(native_calls.lock().get("az_a").copied(), Some(1));
            assert_eq!(native_calls.lock().get("az_b").copied(), Some(2));

            let s3_slow = service
                .clone()
                .get(
                    exact_fetch_request(None, "isolation", "s3-slow", &["slow"]),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
                .await
                .expect("s3 read beyond native replica_timeout succeeds");
            assert_eq!(s3_slow[0].replica.as_ref(), "slow");
            assert_eq!(s3_calls.lock().get("slow").copied(), Some(1));
        }
    }

    #[tokio::test]
    async fn per_backend_overrides_share_global_admission() {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let native_calls = Arc::new(AtomicUsize::new(0));
        let service = CacheyService::from_config(ServiceConfig {
            backends: vec![
                RegisteredBackend::new(
                    "s3",
                    GatedBackend {
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                        calls: Arc::new(AtomicUsize::new(0)),
                    },
                ),
                RegisteredBackend::new(
                    "native",
                    GatedBackend {
                        entered: Arc::new(tokio::sync::Notify::new()),
                        release: Arc::new(tokio::sync::Notify::new()),
                        calls: Arc::clone(&native_calls),
                    },
                )
                .with_replica_timeout(Duration::from_millis(40))
                .with_download_timeout(Duration::from_millis(40)),
            ],
            cache: CacheConfig {
                memory_size: ByteSize::mib(16),
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits {
                max_inflight_requests: 1,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits::default(),
        })
        .unwrap();

        let s3_task = tokio::spawn(
            service
                .clone()
                .get(
                    exact_fetch_request(Some("s3"), "shared-admission", "slow", &["r1"]),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>(),
        );
        entered.notified().await;
        let native_res = service
            .clone()
            .get(
                exact_fetch_request(Some("native"), "shared-admission", "fast", &["r1"]),
                NonZeroUsize::MIN,
            )
            .try_collect::<Vec<_>>()
            .await;
        assert!(matches!(
            native_res,
            Err(ServiceError::Download(DownloadError::AdmissionTimeout))
        ));
        assert_eq!(native_calls.load(Ordering::Relaxed), 0);
        release.notify_one();
        s3_task.await.unwrap().expect("s3 completes after release");
    }

    #[tokio::test]
    async fn per_backend_hedge_budget_override_isolates_hedging() {
        let (no_hedge_backend, no_hedge_calls) = ScriptedDelayBackend::new([
            Duration::from_millis(1),
            Duration::from_millis(250),
            Duration::ZERO,
        ]);
        let (hedged_backend, hedged_calls) = ScriptedDelayBackend::new([
            Duration::from_millis(1),
            Duration::from_millis(250),
            Duration::ZERO,
        ]);
        let service = CacheyService::from_config(ServiceConfig {
            backends: vec![
                RegisteredBackend::new("s3", no_hedge_backend).with_hedge_budget_percent(0),
                RegisteredBackend::new("native", hedged_backend)
                    .with_replica_timeout(Duration::from_millis(500))
                    .with_hedge_budget_percent(100),
            ],
            cache: CacheConfig {
                memory_size: ByteSize::mib(16),
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits::default(),
        })
        .unwrap();

        for (backend, calls, expected_calls) in
            [("s3", no_hedge_calls, 2), ("native", hedged_calls, 3)]
        {
            for suffix in ["seed", "slow"] {
                service
                    .clone()
                    .get(
                        exact_fetch_request(
                            Some(backend),
                            "hedge-isolation",
                            &format!("{backend}-{suffix}"),
                            &["r1"],
                        ),
                        NonZeroUsize::MIN,
                    )
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
            }
            assert_eq!(calls.load(Ordering::Relaxed), expected_calls, "{backend}");
        }
    }

    #[derive(Debug)]
    struct DynamicDelayBackend {
        delays: Arc<parking_lot::Mutex<std::collections::HashMap<String, Duration>>>,
    }

    impl Backend for DynamicDelayBackend {
        type Config = ();
        type Replica = ();
        type Request = ();

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
            self.delays.lock().contains_key(name.as_ref()).then_some(())
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
            let delay = self.delays.lock()[request.replica_name.as_ref()];
            tokio::time::sleep(delay).await;
            Ok(ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn per_backend_replica_locality_margin_is_isolated() {
        let delays = Arc::new(parking_lot::Mutex::new(std::collections::HashMap::from([
            ("az5".to_owned(), Duration::from_millis(2)),
            ("az6".to_owned(), Duration::from_millis(1)),
        ])));
        let backend = |name: &'static str| {
            RegisteredBackend::new(
                name,
                DynamicDelayBackend {
                    delays: Arc::clone(&delays),
                },
            )
            .with_hedge_budget_percent(0)
        };
        let service = CacheyService::from_config(ServiceConfig {
            backends: vec![
                backend("zero_margin").with_replica_locality_margin(Duration::ZERO),
                backend("s3"),
                backend("native").with_replica_locality_margin(Duration::from_millis(10)),
            ],
            cache: CacheConfig {
                memory_size: ByteSize::mib(16),
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits::default(),
            response_limits: ResponseLimits::default(),
        })
        .unwrap();

        let fetch = |backend: &'static str, key: &str, replicas: &[&str]| {
            let service = service.clone();
            let req = exact_fetch_request(Some(backend), "locality-isolation", key, replicas);
            async move {
                let chunks = service
                    .get(req, NonZeroUsize::MIN)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                chunks[0].replica.to_string()
            }
        };

        for name in ["zero_margin", "s3", "native"] {
            assert_eq!(
                fetch(name, &format!("{name}-warm-az5"), &["az5"]).await,
                "az5"
            );
            assert_eq!(
                fetch(name, &format!("{name}-warm-az6"), &["az6"]).await,
                "az6"
            );
        }

        // Pure 1.5x flips to faster peer (1 ms * 1.5 < 2 ms), while default (3 ms) and native
        // (10 ms) keep healthy reads local.
        assert_eq!(
            fetch("zero_margin", "zero-probe", &["az5", "az6"]).await,
            "az6"
        );
        assert_eq!(fetch("s3", "s3-probe", &["az5", "az6"]).await, "az5");
        assert_eq!(
            fetch("native", "native-probe", &["az5", "az6"]).await,
            "az5"
        );

        // At 6 ms on az5: default (3 ms -> 4 ms < 6 ms) shifts to az6, while native (10 ms ->
        // 11 ms > 6 ms) stays local.
        delays
            .lock()
            .insert("az5".to_owned(), Duration::from_millis(6));
        let mut s3_shifted = false;
        for i in 0..32 {
            if fetch("s3", &format!("s3-mid-{i}"), &["az5", "az6"]).await == "az6" {
                s3_shifted = true;
                break;
            }
        }
        assert!(s3_shifted, "default 3 ms margin must shift at 6 ms vs 1 ms");
        for i in 0..16 {
            assert_eq!(
                fetch("native", &format!("native-mid-{i}"), &["az5", "az6"]).await,
                "az5"
            );
        }

        // Once az5 degrades past az6 + 10 ms (20 ms > 11 ms), native shifts to az6 too.
        delays
            .lock()
            .insert("az5".to_owned(), Duration::from_millis(20));
        let mut native_shifted = false;
        for i in 0..32 {
            if fetch("native", &format!("native-degraded-{i}"), &["az5", "az6"]).await == "az6" {
                native_shifted = true;
                break;
            }
        }
        assert!(
            native_shifted,
            "native backend must shift to az6 when az5 degrades"
        );
    }

    #[test]
    fn service_validates_response_limits() {
        for (response_limits, expected) in [
            (
                ResponseLimits {
                    max_inflight_bytes: PAGE_SIZE - 1,
                    ..ResponseLimits::default()
                },
                "at least one cache page",
            ),
            (
                ResponseLimits {
                    admission_timeout: Duration::ZERO,
                    ..ResponseLimits::default()
                },
                "must be positive",
            ),
            (
                ResponseLimits {
                    admission_timeout: Duration::MAX,
                    ..ResponseLimits::default()
                },
                "exceeds the clock's supported range",
            ),
            (
                ResponseLimits {
                    high_priority_reserve_percent: 100,
                    ..ResponseLimits::default()
                },
                "between 0 and 99",
            ),
        ] {
            let result = CacheyService::from_config(ServiceConfig {
                backends: vec![RegisteredBackend::new("s3", TestBackend::default())],
                cache: CacheConfig {
                    memory_size: ByteSize::mib(16),
                    ..CacheConfig::default()
                },
                download_limits: DownloadLimits::default(),
                response_limits,
            });
            assert!(
                result.is_err_and(|error| error.to_string().contains(expected)),
                "{response_limits:?}"
            );
        }
    }

    #[test]
    fn service_validates_high_priority_reserve_only_when_both_priorities_exist() {
        let build = |backends, cache, download_limits, response_limits| {
            CacheyService::from_config(ServiceConfig {
                cache,
                download_limits,
                response_limits,
                backends,
            })
        };
        let cache_16 = || CacheConfig {
            memory_size: ByteSize::mib(16),
            ..CacheConfig::default()
        };

        for backends in [
            vec![RegisteredBackend::new("s3", TestBackend::default())],
            vec![
                RegisteredBackend::new("native", TestBackend::default())
                    .with_priority(Priority::High)
                    .with_cache_tier(CacheTier::MemoryOnly),
            ],
            vec![
                RegisteredBackend::new("interactive", TestBackend::default())
                    .with_priority(Priority::High),
            ],
        ] {
            build(
                backends,
                cache_16(),
                DownloadLimits {
                    max_inflight_requests: 1,
                    max_inflight_bytes: PAGE_SIZE,
                    ..DownloadLimits::default()
                },
                ResponseLimits {
                    max_inflight_bytes: PAGE_SIZE,
                    ..ResponseLimits::default()
                },
            )
            .expect("single-priority service keeps full capacity");
        }

        let invalid_download_reserve = build(
            vec![RegisteredBackend::new("s3", TestBackend::default())],
            cache_16(),
            DownloadLimits {
                high_priority_reserve_percent: 100,
                ..DownloadLimits::default()
            },
            ResponseLimits::default(),
        );
        assert!(
            invalid_download_reserve
                .is_err_and(|error| error.to_string().contains("between 0 and 99"))
        );
    }

    #[rstest::rstest]
    #[case::normal_cache_partition(
        32,
        2 * PAGE_SIZE,
        4,
        2 * PAGE_SIZE,
        "normal-priority cache memory"
    )]
    #[case::normal_download_memory(
        64,
        PAGE_SIZE,
        4,
        2 * PAGE_SIZE,
        "normal-priority download memory"
    )]
    #[case::normal_download_concurrency(
        64,
        2 * PAGE_SIZE,
        1,
        2 * PAGE_SIZE,
        "normal-priority download concurrency"
    )]
    #[case::normal_response_memory(
        64,
        2 * PAGE_SIZE,
        4,
        PAGE_SIZE,
        "normal-priority response memory"
    )]
    fn service_rejects_undersized_mixed_priority_partitions(
        #[case] cache_mib: u64,
        #[case] dl_bytes: u64,
        #[case] dl_reqs: u32,
        #[case] resp_bytes: u64,
        #[case] expected: &str,
    ) {
        let result = CacheyService::from_config(ServiceConfig {
            backends: vec![
                RegisteredBackend::new("s3", TestBackend::default()),
                RegisteredBackend::new("native", TestBackend::default())
                    .with_priority(Priority::High)
                    .with_cache_tier(CacheTier::MemoryOnly),
            ],
            cache: CacheConfig {
                memory_size: ByteSize::mib(cache_mib),
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits {
                max_inflight_requests: dl_reqs,
                max_inflight_bytes: dl_bytes,
                high_priority_reserve_percent: 25,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: resp_bytes,
                high_priority_reserve_percent: 25,
                ..ResponseLimits::default()
            },
        });
        assert!(
            result.is_err_and(|error| error.to_string().contains(expected)),
            "expected {expected}"
        );
    }

    #[tokio::test]
    async fn high_priority_backend_downloads_while_normal_backend_saturates_its_share() {
        let (entered, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        let blocked_calls = Arc::new(AtomicUsize::new(0));
        let (high_backend, high_calls) = ScriptedDelayBackend::new([Duration::ZERO]);
        let service = CacheyService::from_config(ServiceConfig {
            backends: vec![
                RegisteredBackend::new(
                    "s3",
                    GatedBackend {
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                        calls: Arc::new(AtomicUsize::new(0)),
                    },
                ),
                RegisteredBackend::new(
                    "s3_short",
                    GatedBackend {
                        entered: Arc::new(tokio::sync::Notify::new()),
                        release: Arc::new(tokio::sync::Notify::new()),
                        calls: Arc::clone(&blocked_calls),
                    },
                )
                .with_download_timeout(Duration::from_millis(40))
                .with_replica_timeout(Duration::from_millis(40)),
                RegisteredBackend::new("native", high_backend)
                    .with_priority(Priority::High)
                    .with_cache_tier(CacheTier::MemoryOnly),
            ],
            cache: CacheConfig {
                memory_size: ByteSize::mib(64),
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits {
                max_inflight_requests: 2,
                max_inflight_bytes: 2 * PAGE_SIZE,
                high_priority_reserve_percent: 50,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                high_priority_reserve_percent: 50,
                ..ResponseLimits::default()
            },
        })
        .unwrap();

        let mut s3_req = exact_fetch_request(Some("s3"), "dl-isolation", "bulk-page", &["r1"]);
        s3_req.byterange = 0..PAGE_SIZE;
        s3_req.object_size = None;
        s3_req.exact = false;
        let s3_task = tokio::spawn(
            service
                .clone()
                .get(s3_req, NonZeroUsize::MIN)
                .try_collect::<Vec<_>>(),
        );
        entered.notified().await;

        let high = service
            .clone()
            .get(
                exact_fetch_request(Some("native"), "dl-isolation", "ll-chunk", &["r1"]),
                NonZeroUsize::MIN,
            )
            .try_collect::<Vec<_>>()
            .await
            .expect("high-priority backend downloads despite normal saturation");
        assert_eq!((high.len(), high_calls.load(Ordering::Relaxed)), (1, 1));

        let blocked = service
            .clone()
            .get(
                exact_fetch_request(Some("s3_short"), "dl-isolation", "bulk-second", &["r1"]),
                NonZeroUsize::MIN,
            )
            .try_collect::<Vec<_>>()
            .await;
        assert!(matches!(
            blocked,
            Err(ServiceError::Download(DownloadError::AdmissionTimeout))
        ));
        assert_eq!(blocked_calls.load(Ordering::Relaxed), 0);

        release.notify_one();
        s3_task
            .await
            .unwrap()
            .expect("normal download completes after release");
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn service_wires_priority_cache_tiers_metrics_and_ephemeral_disk() {
        use crate::cache::{DiskCacheConfig, DiskCapacity};

        crate::metrics::ensure_installed();
        let disk_dir = tempfile::tempdir().unwrap();
        let make_service = |backends| {
            CacheyService::from_config(ServiceConfig {
                backends,
                cache: CacheConfig {
                    memory_size: ByteSize::mib(64),
                    high_priority_memory_percent: 25,
                    disk_cache: Some(DiskCacheConfig {
                        path: disk_dir.path().to_owned(),
                        capacity: DiskCapacity::Bytes(ByteSize::mib(256)),
                        index_memory: None,
                    }),
                    ttl: None,
                },
                download_limits: DownloadLimits {
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                },
                response_limits: ResponseLimits::default(),
            })
            .unwrap()
        };
        let fetch = |svc: &CacheyService, backend, kind, key| {
            let req = exact_fetch_request(Some(backend), kind, key, &["r1"]);
            svc.clone()
                .get(req, NonZeroUsize::MIN)
                .try_collect::<Vec<_>>()
        };

        let (s3, s3_calls) = ScriptedDelayBackend::new([]);
        let (serving, serving_calls) = ScriptedDelayBackend::new([]);
        let (s3_chunks, s3_chunks_calls) = ScriptedDelayBackend::new([]);
        let (express, express_calls) = ScriptedDelayBackend::new([]);
        let service = make_service(vec![
            RegisteredBackend::new("s3", s3),
            RegisteredBackend::new("serving", serving).with_priority(Priority::High),
            RegisteredBackend::new("s3_chunks", s3_chunks).with_cache_tier(CacheTier::MemoryOnly),
            RegisteredBackend::new("s3_express", express)
                .with_priority(Priority::High)
                .with_cache_tier(CacheTier::MemoryOnly),
        ]);

        // Populate all four (Priority x CacheTier) combinations, then evict RAM to disk.
        for (backend, kind, key) in [
            ("s3", "batch-disk", "k1"),
            ("serving", "serving-disk", "k1"),
            ("s3_chunks", "chunks-ram", "k1"),
            ("s3_express", "express-ram", "k1"),
        ] {
            assert_eq!(
                fetch(&service, backend, kind, key).await.unwrap()[0].data,
                &b"data"[..]
            );
        }
        service.cache.evict_all_memory();
        service.cache.flush_disk().await;

        // MemoryAndDisk backends hit disk; MemoryOnly backends miss and re-fetch from origin.
        for (backend, kind, key) in [
            ("s3", "batch-disk", "k1"),
            ("serving", "serving-disk", "k1"),
            ("s3_chunks", "chunks-ram", "k1"),
            ("s3_express", "express-ram", "k1"),
        ] {
            fetch(&service, backend, kind, key).await.unwrap();
        }
        assert_eq!(s3_calls.load(Ordering::Relaxed), 1);
        assert_eq!(serving_calls.load(Ordering::Relaxed), 1);
        assert_eq!(s3_chunks_calls.load(Ordering::Relaxed), 2);
        assert_eq!(express_calls.load(Ordering::Relaxed), 2);

        let metrics_bytes = service.metrics_text();
        let metrics_text = std::str::from_utf8(&metrics_bytes).unwrap();
        assert!(metrics_text.contains("kind=\"batch-disk\",type=\"cache_hit_disk\""));
        assert!(metrics_text.contains("kind=\"serving-disk\",type=\"cache_hit_disk\""));
        assert!(!metrics_text.contains("kind=\"chunks-ram\",type=\"cache_hit_disk\""));
        assert!(!metrics_text.contains("kind=\"express-ram\",type=\"cache_hit_disk\""));
        assert!(metrics_text.contains("cachey_memory_cache_limit_bytes{priority=\"normal\"}"));
        assert!(metrics_text.contains("cachey_memory_cache_limit_bytes{priority=\"high\"}"));
        assert!(metrics_text.contains("cachey_disk_entries 2\n"));
        assert!(metrics_text.contains("cachey_disk_capacity_bytes "));

        // Restarting on the same directory starts with an empty ephemeral disk cache.
        drop(service);
        let (reopen_s3, reopen_calls) = ScriptedDelayBackend::new([]);
        let reopened = make_service(vec![RegisteredBackend::new("s3", reopen_s3)]);
        fetch(&reopened, "s3", "batch-disk", "k1").await.unwrap();
        assert_eq!(reopen_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cross_tier_concurrent_fetches_coalesce_in_both_orders() {
        for (leader, follower, key) in [
            ("s3_chunks", "s3", "mem-first"),
            ("s3", "s3_chunks", "disk-first"),
        ] {
            let (entered, release) = (
                Arc::new(tokio::sync::Notify::new()),
                Arc::new(tokio::sync::Notify::new()),
            );
            let (s3_calls, chunks_calls) =
                (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let service = CacheyService::from_config(ServiceConfig {
                backends: vec![
                    RegisteredBackend::new(
                        "s3",
                        GatedBackend {
                            entered: Arc::clone(&entered),
                            release: Arc::clone(&release),
                            calls: Arc::clone(&s3_calls),
                        },
                    ),
                    RegisteredBackend::new(
                        "s3_chunks",
                        GatedBackend {
                            entered: Arc::clone(&entered),
                            release: Arc::clone(&release),
                            calls: Arc::clone(&chunks_calls),
                        },
                    )
                    .with_cache_tier(CacheTier::MemoryOnly),
                ],
                cache: CacheConfig {
                    memory_size: ByteSize::mib(16),
                    ..CacheConfig::default()
                },
                download_limits: DownloadLimits::default(),
                response_limits: ResponseLimits::default(),
            })
            .unwrap();

            let leader_task = tokio::spawn(
                service
                    .clone()
                    .get(
                        exact_fetch_request(Some(leader), "coalesce-tier", key, &["r1"]),
                        NonZeroUsize::MIN,
                    )
                    .try_collect::<Vec<_>>(),
            );
            entered.notified().await;
            let mut follower = Box::pin(
                service
                    .clone()
                    .get(
                        exact_fetch_request(Some(follower), "coalesce-tier", key, &["r1"]),
                        NonZeroUsize::MIN,
                    )
                    .try_collect::<Vec<_>>(),
            );
            assert!(futures::poll!(follower.as_mut()).is_pending());
            release.notify_one();

            assert_eq!(leader_task.await.unwrap().unwrap()[0].data, &b"data"[..]);
            assert_eq!(follower.await.unwrap()[0].data, &b"data"[..]);
            assert_eq!(
                s3_calls.load(Ordering::Relaxed) + chunks_calls.load(Ordering::Relaxed),
                1
            );
        }
    }

    #[test]
    fn should_copy_slice_respects_size_and_ratio_boundaries() {
        use super::{SMALL_SLICE_COPY_LIMIT, should_copy_slice};

        assert!(should_copy_slice(
            SMALL_SLICE_COPY_LIMIT,
            SMALL_SLICE_COPY_LIMIT * 2 + 1
        ));
        assert!(!should_copy_slice(
            SMALL_SLICE_COPY_LIMIT,
            SMALL_SLICE_COPY_LIMIT * 2
        ));
        assert!(!should_copy_slice(
            SMALL_SLICE_COPY_LIMIT + 1,
            PAGE_SIZE as usize
        ));
        assert!(!should_copy_slice(4096, 4096));
        assert!(should_copy_slice(1, 3));
        assert!(!should_copy_slice(1, 2));
    }

    #[test]
    fn page_budget_and_multi_page_budget_bytes() {
        use super::{SMALL_SLICE_COPY_LIMIT, multi_page_budget_bytes, page_budget_bytes};

        let small = SMALL_SLICE_COPY_LIMIT as u64;
        assert_eq!(
            page_budget_bytes(&(0..PAGE_SIZE), &(0..small), Some(2 * PAGE_SIZE)),
            small
        );
        assert_eq!(
            page_budget_bytes(&(0..PAGE_SIZE), &(0..small), None),
            small * 2
        );
        assert_eq!(
            page_budget_bytes(&(0..PAGE_SIZE), &(0..small), Some(small * 2)),
            small * 2
        );
        assert_eq!(
            page_budget_bytes(&(0..PAGE_SIZE), &(0..small + 1), Some(2 * PAGE_SIZE)),
            PAGE_SIZE
        );
        let cross = (PAGE_SIZE - 1024)..(PAGE_SIZE + 512);
        assert_eq!(
            multi_page_budget_bytes(&(0..=1), &cross, Some(2 * PAGE_SIZE)),
            1024
        );
        assert_eq!(multi_page_budget_bytes(&(0..=1), &cross, None), 2048);
        assert_eq!(
            multi_page_budget_bytes(&(0..=2), &(0..3 * PAGE_SIZE), Some(3 * PAGE_SIZE)),
            PAGE_SIZE
        );
    }

    type ObservedMeta = Vec<(Option<u64>, Option<Checksum>)>;

    #[derive(Debug)]
    struct ChecksumTestBackend {
        payload: Bytes,
        observed: Arc<parking_lot::Mutex<ObservedMeta>>,
        gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
    }

    impl Backend for ChecksumTestBackend {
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
            self.observed
                .lock()
                .push((request.object_size, request.checksum));
            if let Some((started, release)) = &self.gate {
                started.notify_one();
                release.notified().await;
            }
            let end = request.range.end.min(self.payload.len() as u64) as usize;
            Ok(ObjectPiece::new(
                0,
                self.payload.slice(request.range.start as usize..end),
                self.payload.len() as u64,
            ))
        }
    }

    #[cfg(feature = "prometheus")]
    async fn checksum_req(
        router: &Router,
        method: http::Method,
        backend: &str,
        range: &str,
        size: Option<u64>,
        exact: bool,
        checksum: Option<&str>,
    ) -> (u16, bool, Bytes) {
        use http_body_util::BodyExt as _;

        let mut req = http::Request::builder()
            .method(method)
            .uri(format!("/fetch/crc-{backend}/obj"))
            .header("c0-backend", backend)
            .header("c0-replica", "primary")
            .header("c0-replica", "peer")
            .header(http::header::RANGE, range);
        if let Some(size) = size {
            req = req.header("c0-object-size", size.to_string());
        }
        if exact {
            req = req.header("c0-exact", "true");
        }
        if let Some(checksum) = checksum {
            req = req.header("c0-checksum", checksum);
        }
        let resp = oneshot(router, req).await;
        let status = resp.status().as_u16();
        let hit = resp
            .headers()
            .get("c0-status")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| !v.ends_with("; 0"));
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, hit, body)
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test]
    async fn checksum_http_validation_cache_isolation_and_enforcement() {
        crate::metrics::ensure_installed();
        let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let data = Bytes::from_static(b"123456789");
        let good_crc = crate::types::crc64nvme(&data);
        let good = good_crc.to_string();
        let bad = crate::types::crc64nvme(b"wrong").to_string();
        let (g, b) = (Some(good.as_str()), Some(bad.as_str()));
        let static_be = |payload, observed| ChecksumTestBackend {
            payload,
            observed,
            gate: None,
        };
        let service = service_with_backends(
            ByteSize::mib(32),
            vec![
                RegisteredBackend::new("static", static_be(data, Arc::clone(&observed))),
                RegisteredBackend::new(
                    "oversized",
                    static_be(
                        Bytes::from(vec![0x5a; PAGE_SIZE as usize + 1]),
                        Arc::new(parking_lot::Mutex::new(Vec::new())),
                    ),
                ),
            ],
        )
        .unwrap();
        let router = service.clone().into_router();
        let call = |method, backend, range, size, exact, crc| {
            let router = router.clone();
            let observed = Arc::clone(&observed);
            async move {
                let (s, hit, body) =
                    checksum_req(&router, method, backend, range, size, exact, crc).await;
                ((s, hit, observed.lock().len()), body)
            }
        };
        let get = |r, s, ex, c| call(http::Method::GET, "static", r, s, ex, c);

        assert_eq!(get("bytes=0-3", Some(8), true, g).await.0, (400, false, 0));
        let mut invalid = exact_fetch_request(Some("static"), "crc-http", "obj", &["primary"]);
        (invalid.object_size, invalid.checksum) = (Some(8), Some(good_crc));
        let err = service
            .get(invalid, NonZeroUsize::MIN)
            .try_collect::<Vec<_>>()
            .await;
        assert!(matches!(err, Err(ServiceError::InvalidRequest(_))));
        let snap = crate::metrics::render();
        assert!(std::str::from_utf8(&snap).unwrap().contains(
            "cachey_fetch_requests_total{kind=\"crc-static\",method=\"GET\",status=\"failed:init:invalid_request\"} 1\n"
        ));

        let (meta, body) = get("bytes=2-5", Some(9), false, g).await;
        assert_eq!((meta, body.as_ref()), ((206, false, 1), &b"3456"[..]));
        let (meta, body) = get("bytes=0-8", Some(9), false, g).await;
        assert_eq!((meta, body.as_ref()), ((206, true, 1), &b"123456789"[..]));
        let (meta, body) = call(http::Method::HEAD, "static", "bytes=0-8", Some(9), false, g).await;
        assert_eq!((meta, body.is_empty()), ((206, true, 1), true));

        assert_eq!(get("bytes=0-8", Some(9), true, g).await.0, (206, false, 2));
        assert_eq!(get("bytes=0-8", Some(9), true, g).await.0, (206, true, 2));
        assert_eq!(get("bytes=0-8", Some(9), false, b).await.0, (409, false, 3));
        assert_eq!(get("bytes=0-8", Some(9), false, b).await.0, (409, false, 4));
        assert_eq!(get("bytes=0-7", Some(8), true, b).await.0, (409, false, 5));
        assert_eq!(get("bytes=0-8", None, false, None).await.0, (206, false, 6));
        assert_eq!(get("bytes=0-8", None, false, b).await.0, (409, false, 7));
        assert_eq!(get("bytes=0-8", Some(8), false, g).await.0, (409, false, 7));

        let big = call(http::Method::GET, "oversized", "bytes=0-15", None, false, g).await;
        assert_eq!(big.0.0, 422);
    }

    #[tokio::test]
    async fn concurrent_requests_with_different_checksums_do_not_poison_each_other() {
        let payload = Bytes::from_static(b"concurrent-crc-object");
        let len = payload.len() as u64;
        let (good, bad) = (
            crate::types::crc64nvme(&payload),
            crate::types::crc64nvme(b"wrong"),
        );
        let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let service = service_with_backends(
            ByteSize::mib(16),
            vec![RegisteredBackend::new(
                "custom",
                ChecksumTestBackend {
                    payload: payload.clone(),
                    observed: Arc::clone(&observed),
                    gate: Some((Arc::clone(&started), Arc::clone(&release))),
                },
            )],
        )
        .unwrap();

        let fetch = |size, checksum| {
            let mut req = exact_fetch_request(Some("custom"), "custom-crc", "shared-obj", &["r1"]);
            (req.byterange, req.object_size, req.checksum, req.exact) =
                (0..len, size, checksum, false);
            service
                .clone()
                .get(req, NonZeroUsize::MIN)
                .try_collect::<Vec<_>>()
        };

        let good_leader = tokio::spawn(fetch(Some(len), Some(good)));
        started.notified().await;
        let mut good_follower = Box::pin(fetch(Some(len), Some(good)));
        assert!(futures::poll!(good_follower.as_mut()).is_pending());

        let bad_task = tokio::spawn(fetch(Some(len), Some(bad)));
        started.notified().await;
        let unvalidated_task = tokio::spawn(fetch(None, None));
        started.notified().await;
        release.notify_waiters();

        assert_eq!(good_leader.await.unwrap().unwrap()[0].data, payload);
        assert_eq!(good_follower.await.unwrap()[0].data, payload);
        assert_eq!(unvalidated_task.await.unwrap().unwrap()[0].data, payload);
        assert!(matches!(
            bad_task.await.unwrap(),
            Err(ServiceError::Download(DownloadError::Conflict))
        ));

        let seen = observed.lock().clone();
        assert_eq!(seen.len(), 3);
        for expected in [
            (Some(len), Some(good)),
            (Some(len), Some(bad)),
            (None, None),
        ] {
            assert!(seen.contains(&expected), "{seen:?}");
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct ParsedRequest {
        id: u64,
        config_tag: u32,
        byterange: std::ops::Range<u64>,
        exact: bool,
    }

    #[derive(Debug, Clone, Default)]
    struct ValidatingBackend {
        payload: Bytes,
        prepares: Arc<AtomicUsize>,
        reads: Arc<AtomicUsize>,
        seen_prepared: Arc<parking_lot::Mutex<Vec<ParsedRequest>>>,
    }

    impl Backend for ValidatingBackend {
        type Config = u32;
        type Replica = bool;
        type Request = ParsedRequest;

        fn resolve_replica(&self, name: &ReplicaName) -> Option<bool> {
            match name.as_ref() {
                "miss" => Some(false),
                "hit" => Some(true),
                _ => None,
            }
        }

        fn parse_config(&self, value: &str) -> Result<u32, &'static str> {
            value.parse().map_err(|_| "invalid numeric config")
        }

        fn prepare_request(
            &self,
            request: PrepareRequest<'_, Self>,
        ) -> Result<ParsedRequest, &'static str> {
            self.prepares.fetch_add(1, Ordering::Relaxed);
            if request.object.starts_with("page-") {
                return Ok(ParsedRequest {
                    id: 0,
                    config_tag: *request.config,
                    byterange: request.byterange.clone(),
                    exact: request.exact,
                });
            }
            let id = request
                .object
                .strip_prefix("chunk-")
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or("invalid chunk key")?;
            request
                .object_size
                .filter(|&size| (1..=1024).contains(&size))
                .ok_or("missing or out-of-range C0-Object-Size")?;
            let Some(Checksum::Crc64Nvme(_)) = request.checksum else {
                return Err("C0-Checksum crc64nvme is required");
            };
            Ok(ParsedRequest {
                id,
                config_tag: *request.config,
                byterange: request.byterange.clone(),
                exact: request.exact,
            })
        }

        fn read(
            &self,
            request: ReadRequest<'_, Self>,
        ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.seen_prepared.lock().push(request.prepared.clone());
            if !*request.replica {
                return ready(Err(DownloadError::NoSuchKey));
            }
            if request.object.starts_with("page-") {
                let object_size = PAGE_SIZE + 16;
                let end = request.range.end.min(object_size);
                return ready(Ok(ObjectPiece::new(
                    1,
                    Bytes::from(vec![b'p'; (end - request.range.start) as usize]),
                    object_size,
                )));
            }
            ready(Ok(ObjectPiece::new(
                1,
                self.payload.clone(),
                self.payload.len() as u64,
            )))
        }
    }

    struct StrictReq<'a> {
        method: http::Method,
        key: &'a str,
        replicas: &'a [&'a str],
        size: Option<usize>,
        checksum: Option<Checksum>,
        cfg: Option<&'a str>,
    }

    async fn send_strict(router: &axum::Router, req: StrictReq<'_>) -> (StatusCode, Bytes) {
        use http_body_util::BodyExt as _;

        let mut builder = axum::http::Request::builder()
            .method(req.method)
            .uri(format!("/fetch/strict-kind/{}", req.key))
            .header("range", "bytes=0-3")
            .header("c0-backend", "strict");
        for replica in req.replicas {
            builder = builder.header("c0-replica", *replica);
        }
        if let Some(size) = req.size {
            builder = builder.header("c0-object-size", size);
        }
        if let Some(checksum) = req.checksum {
            builder = builder.header("c0-checksum", checksum.to_string());
        }
        if let Some(cfg) = req.cfg {
            builder = builder.header("c0-config", cfg);
        }
        let resp = oneshot(router, builder).await;
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }

    #[tokio::test]
    async fn prepare_request_validates_before_cache_lookup_and_reuses_parsed_state() {
        use http::Method;

        let payload = Bytes::from_static(b"validated-chunk");
        let len = payload.len();
        let crc = crate::types::crc64nvme(&payload);
        let backend = ValidatingBackend {
            payload: payload.clone(),
            ..ValidatingBackend::default()
        };
        let router = service_with_backends(
            ByteSize::mib(16),
            vec![RegisteredBackend::new("strict", backend.clone())],
        )
        .unwrap()
        .into_router();

        let valid = |cfg| StrictReq {
            method: Method::GET,
            key: "chunk-7",
            replicas: &["miss", "hit"],
            size: Some(len),
            checksum: Some(crc),
            cfg,
        };
        let ok = (StatusCode::PARTIAL_CONTENT, Bytes::from_static(b"vali"));

        // Miss prepares once, falls back across replicas reusing parsed state, and caches.
        assert_eq!(send_strict(&router, valid(Some("99"))).await, ok);
        assert_eq!(
            (
                backend.prepares.load(Ordering::Relaxed),
                backend.reads.load(Ordering::Relaxed)
            ),
            (1, 2)
        );
        let expected = ParsedRequest {
            id: 7,
            config_tag: 99,
            byterange: 0..4,
            exact: false,
        };
        assert_eq!(
            *backend.seen_prepared.lock(),
            vec![expected.clone(), expected]
        );

        // Valid cache hit runs `prepare_request` with default config and performs zero I/O.
        assert_eq!(send_strict(&router, valid(None)).await, ok);
        assert_eq!(
            (
                backend.prepares.load(Ordering::Relaxed),
                backend.reads.load(Ordering::Relaxed)
            ),
            (2, 2)
        );

        // Malformed GET and HEAD against cached `chunk-7` reject with 400 before cache lookup.
        let size_err = "missing or out-of-range C0-Object-Size";
        for (method, key, size, checksum, msg) in [
            (
                Method::GET,
                "bad-key",
                Some(len),
                Some(crc),
                "invalid chunk key",
            ),
            (Method::GET, "chunk-7", None, Some(crc), size_err),
            (Method::HEAD, "chunk-7", None, Some(crc), ""),
            (Method::GET, "chunk-7", Some(2048), Some(crc), size_err),
            (
                Method::GET,
                "chunk-7",
                Some(len),
                None,
                "C0-Checksum crc64nvme is required",
            ),
        ] {
            let req = StrictReq {
                method,
                key,
                replicas: &["hit"],
                size,
                checksum,
                cfg: None,
            };
            assert_eq!(
                send_strict(&router, req).await,
                (StatusCode::BAD_REQUEST, Bytes::from(msg))
            );
        }

        // Unknown replica and invalid C0-Config reject before `prepare_request` runs.
        let prepares_before = backend.prepares.load(Ordering::Relaxed);
        for (replica, cfg) in [("unknown", None), ("hit", Some("not-a-number"))] {
            let req = StrictReq {
                method: Method::GET,
                key: "bad-key",
                replicas: &[replica],
                size: None,
                checksum: None,
                cfg,
            };
            assert_eq!(send_strict(&router, req).await.0, StatusCode::BAD_REQUEST);
        }
        assert_eq!(backend.prepares.load(Ordering::Relaxed), prepares_before);
        assert_eq!(backend.reads.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn prepare_request_runs_once_across_multipage_and_direct_download() {
        let payload = Bytes::from_static(b"validated-chunk");
        let crc = crate::types::crc64nvme(&payload);
        let backend = ValidatingBackend {
            payload: payload.clone(),
            ..ValidatingBackend::default()
        };
        let service = service_with_backends(
            ByteSize::mib(64),
            vec![RegisteredBackend::new("strict", backend.clone())],
        )
        .unwrap();

        // Multi-page read runs prepare_request once and shares parsed state across both pages.
        let mut mp = exact_fetch_request(Some("strict"), "mp", "page-big", &["hit"]);
        mp.byterange = (PAGE_SIZE - 4)..(PAGE_SIZE + 4);
        mp.object_size = None;
        mp.exact = false;
        let chunks: Vec<_> = service
            .clone()
            .get(mp, NonZeroUsize::MIN)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 2);
        assert_eq!(backend.prepares.load(Ordering::Relaxed), 1);
        let expected_mp = ParsedRequest {
            id: 0,
            config_tag: 0,
            byterange: (PAGE_SIZE - 4)..(PAGE_SIZE + 4),
            exact: false,
        };
        assert_eq!(
            *backend.seen_prepared.lock(),
            vec![expected_mp.clone(), expected_mp]
        );

        // C0-Exact forwards `exact: true` to prepare_request.
        backend.seen_prepared.lock().clear();
        let mut exact_req = exact_fetch_request(Some("strict"), "mp", "page-small", &["hit"]);
        exact_req.byterange = 2..10;
        exact_req.object_size = None;
        let chunks: Vec<_> = service
            .get(exact_req, NonZeroUsize::MIN)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(
            *backend.seen_prepared.lock(),
            vec![ParsedRequest {
                id: 0,
                config_tag: 0,
                byterange: 2..10,
                exact: true
            }]
        );

        // Direct `PrepareRequest::new` + `Downloader::download_with_request` passes prepared state.
        backend.seen_prepared.lock().clear();
        let key = ObjectKey::new("chunk-42").unwrap();
        let range = 0..payload.len() as u64;
        let direct_req = backend
            .prepare_request(
                PrepareRequest::new(&key, &range, &7)
                    .with_object_size(Some(payload.len() as u64))
                    .with_checksum(Some(crc))
                    .with_exact(true),
            )
            .unwrap();
        let downloader =
            Downloader::new(backend.clone(), DownloadLimits::default(), Arc::default()).unwrap();
        let out = downloader
            .download_with_request(
                &ReplicaList::from(ReplicaName::new("hit").unwrap()),
                key,
                &range,
                Some(payload.len() as u64),
                &7,
                &direct_req,
            )
            .await
            .unwrap();
        assert_eq!(out.piece.data, payload);
        assert_eq!(*backend.seen_prepared.lock(), vec![direct_req]);
    }

    fn delayed_backend(
        delays: &[(&'static str, u64)],
    ) -> (
        DelayedServiceBackend,
        Arc<parking_lot::Mutex<std::collections::HashMap<String, usize>>>,
    ) {
        let calls = Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new()));
        let backend = DelayedServiceBackend {
            delays: delays
                .iter()
                .map(|&(k, ms)| (k, Some(Duration::from_millis(ms))))
                .collect(),
            calls: Arc::clone(&calls),
            observe_deadline: false,
        };
        (backend, calls)
    }

    #[cfg(feature = "prometheus")]
    fn observe_isolated_metrics(service: &CacheyService) -> String {
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            crate::metrics::describe();
            service.observe_metrics();
        });
        handle.render()
    }

    #[tokio::test(start_paused = true)]
    async fn service_wires_registered_backend_replica_limits() {
        let (capped, capped_calls) = delayed_backend(&[("z0", 20), ("z1", 20)]);
        let (uncapped, uncapped_calls) = delayed_backend(&[("z0", 20)]);
        let service = service_with_backends(
            ByteSize::mib(16),
            vec![
                RegisteredBackend::new("capped", capped)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits {
                        max_inflight_requests: Some(1),
                        ..ReplicaLimits::default()
                    }),
                RegisteredBackend::new("uncapped", uncapped)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits::default()),
            ],
        )
        .unwrap();
        let fetch = |backend, key, replicas: &[&str]| {
            service
                .clone()
                .get(
                    exact_fetch_request(Some(backend), "k", key, replicas),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };

        let (a, b) = tokio::join!(
            fetch("capped", "o1", &["z0", "z1"]),
            fetch("capped", "o2", &["z0", "z1"]),
        );
        assert_ne!(a.unwrap()[0].replica, b.unwrap()[0].replica);
        assert_eq!(
            *capped_calls.lock(),
            std::collections::HashMap::from([("z0".to_owned(), 1), ("z1".to_owned(), 1)])
        );

        let start = tokio::time::Instant::now();
        let (u1, u2) = tokio::join!(
            fetch("uncapped", "u1", &["z0"]),
            fetch("uncapped", "u2", &["z0"])
        );
        assert!(u1.is_ok() && u2.is_ok() && start.elapsed() == Duration::from_millis(20));
        assert_eq!(uncapped_calls.lock().get("z0").copied(), Some(2));
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test(start_paused = true)]
    async fn replica_admission_metrics_export_limits_and_omit_unconfigured_bytes() {
        let (req_only, _) = delayed_backend(&[("z0", 0)]);
        let (bytes_only, _) = delayed_backend(&[("z0", 20)]);
        let (both, _) = delayed_backend(&[("z0", 0)]);
        let (uncapped, _) = delayed_backend(&[("z0", 0)]);
        let service = service_with_backends(
            ByteSize::mib(16),
            vec![
                RegisteredBackend::new("req_only", req_only)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits {
                        max_inflight_requests: Some(1),
                        ..ReplicaLimits::default()
                    }),
                RegisteredBackend::new("bytes_only", bytes_only)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits {
                        max_inflight_bytes: Some(64 * 1024),
                        per_request_overhead_bytes: 1024,
                        ..ReplicaLimits::default()
                    }),
                RegisteredBackend::new("both", both)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits {
                        max_inflight_requests: Some(8),
                        max_inflight_bytes: Some(128 * 1024),
                        per_request_overhead_bytes: 2048,
                    }),
                RegisteredBackend::new("uncapped", uncapped)
                    .with_hedge_budget_percent(0)
                    .with_replica_limits(ReplicaLimits::default()),
            ],
        )
        .unwrap();

        let before = observe_isolated_metrics(&service);
        for present in [
            r#"cachey_replica_inflight_requests_limit{backend="req_only"} 1"#,
            r#"cachey_replica_inflight_limit_bytes{backend="bytes_only"} 65536"#,
            r#"cachey_replica_inflight_requests_limit{backend="both"} 8"#,
            r#"cachey_replica_inflight_limit_bytes{backend="both"} 131072"#,
        ] {
            assert!(before.contains(present), "missing {present} in:\n{before}");
        }
        for absent in [
            r#"cachey_replica_inflight_limit_bytes{backend="req_only"}"#,
            r#"cachey_replica_inflight_requests_limit{backend="bytes_only"}"#,
            r#"backend="uncapped""#,
        ] {
            assert!(
                !before.contains(absent),
                "unexpected {absent} in:\n{before}"
            );
        }

        let fetch = |backend, key| {
            service
                .clone()
                .get(
                    exact_fetch_request(Some(backend), "k", key, &["z0"]),
                    NonZeroUsize::MIN,
                )
                .try_collect::<Vec<_>>()
        };

        assert!(fetch("req_only", "r1").await.is_ok());
        let (b1, mid_flight) = tokio::join!(fetch("bytes_only", "b1"), async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            observe_isolated_metrics(&service)
        });
        assert!(b1.is_ok());
        assert!(
            mid_flight.contains(
                r#"cachey_replica_inflight_requests{backend="bytes_only",replica="z0"} 1"#
            ) && mid_flight.contains(
                r#"cachey_replica_inflight_bytes{backend="bytes_only",replica="z0"} 1028"#
            ),
            "{mid_flight}"
        );
        assert!(fetch("both", "m1").await.is_ok());
        assert!(fetch("uncapped", "u1").await.is_ok());

        let after = observe_isolated_metrics(&service);
        for present in [
            "# HELP cachey_replica_inflight_requests_limit ",
            "# HELP cachey_replica_inflight_limit_bytes ",
            r#"cachey_replica_inflight_requests{backend="req_only",replica="z0"} 0"#,
            r#"cachey_replica_admission_waiting{backend="req_only",replica="z0"} 0"#,
            r#"cachey_replica_inflight_requests{backend="bytes_only",replica="z0"} 0"#,
            r#"cachey_replica_inflight_bytes{backend="bytes_only",replica="z0"} 0"#,
            r#"cachey_replica_inflight_requests{backend="both",replica="z0"} 0"#,
            r#"cachey_replica_inflight_bytes{backend="both",replica="z0"} 0"#,
        ] {
            assert!(after.contains(present), "missing {present} in:\n{after}");
        }
        for absent in [
            r#"cachey_replica_inflight_bytes{backend="req_only""#,
            r#"cachey_replica_inflight_requests{backend="uncapped""#,
            r#"cachey_replica_inflight_bytes{backend="uncapped""#,
        ] {
            assert!(!after.contains(absent), "unexpected {absent} in:\n{after}");
        }
    }

    #[tokio::test]
    async fn fetch_path_roundtrips_special_characters_through_router() {
        use http_body_util::BodyExt as _;

        #[derive(Debug)]
        struct EchoKeyBackend;
        impl Backend for EchoKeyBackend {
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
            ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send {
                let data = Bytes::copy_from_slice(request.object.as_bytes());
                let object_size = data.len() as u64;
                ready(Ok(ObjectPiece::new(1, data, object_size)))
            }
        }

        let router = service_with_backends(
            ByteSize::mib(16),
            vec![RegisteredBackend::new("echo", EchoKeyBackend)],
        )
        .unwrap()
        .into_router();

        for (kind, object) in [
            ("chunks", "a/b/c"),
            ("kind/slash", "x/y?z#w%20/café"),
            ("k?q#f%1", "/leading"),
            ("plain", "/"),
        ] {
            let uri = cachey_common::fetch_path(kind, object);
            let resp = oneshot(
                &router,
                axum::http::Request::builder()
                    .uri(&uri)
                    .header("range", format!("bytes=0-{}", object.len() - 1))
                    .header("c0-backend", "echo")
                    .header("c0-replica", "r0"),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT, "uri={uri}");
            let body = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(body.as_ref(), object.as_bytes(), "uri={uri}");
        }
    }

    #[tokio::test]
    async fn embedded_service_from_config_serves_fetch_stats_and_connection_counter() {
        use http_body_util::BodyExt as _;

        #[derive(Debug)]
        struct CountingBackend(Arc<AtomicUsize>);
        impl Backend for CountingBackend {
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
            ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send {
                self.0.fetch_add(1, Ordering::SeqCst);
                let data = Bytes::from_static(b"embedded-payload");
                let end = (request.range.end as usize).min(data.len());
                ready(Ok(ObjectPiece::new(
                    1,
                    data.slice(request.range.start as usize..end),
                    data.len() as u64,
                )))
            }
        }

        let observed_connections = Arc::new(AtomicUsize::new(0));
        let backend_calls = Arc::new(AtomicUsize::new(0));
        let service = CacheyService::from_config(ServiceConfig {
            backends: vec![RegisteredBackend::new(
                "custom",
                CountingBackend(Arc::clone(&backend_calls)),
            )],
            cache: CacheConfig {
                memory_size: ByteSize::mib(16),
                disk_cache: None,
                ttl: None,
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits::default(),
            response_limits: ResponseLimits::default(),
        })
        .unwrap()
        .with_connection_counter({
            let observed = Arc::clone(&observed_connections);
            move || {
                observed.fetch_add(1, Ordering::SeqCst);
                7
            }
        });
        let router = service.clone().into_router();

        // First read fills cache (c0-status ends with `; 0`), second hits memory (`cached_at >=
        // 1`).
        let fetch = || {
            oneshot(
                &router,
                http::Request::get("/fetch/chunks/item")
                    .header("range", "bytes=0-15")
                    .header("c0-backend", "custom")
                    .header("c0-replica", "r0"),
            )
        };
        for expected_hit in [false, true] {
            let resp = fetch().await;
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            let is_hit = !resp.headers()["c0-status"]
                .to_str()
                .unwrap()
                .ends_with("; 0");
            assert_eq!(is_hit, expected_hit);
            assert_eq!(
                resp.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .as_ref(),
                b"embedded-payload"
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 1);

        let stats_resp = oneshot(&router, http::Request::get(cachey_common::STATS_PATH)).await;
        assert_eq!(stats_resp.status(), StatusCode::OK);
        let stats: cachey_common::Stats =
            serde_json::from_slice(&stats_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(stats.response_memory_utilization.normal >= 0.0);

        service.observe_metrics();
        assert_eq!(observed_connections.load(Ordering::SeqCst), 1);
    }
}
