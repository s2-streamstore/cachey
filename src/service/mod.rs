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
use futures::{
    Stream, StreamExt,
    future::{BoxFuture, Either},
};
use parking_lot::Mutex;

mod backend;
use backend::ErasedBackend;
pub use backend::RegisteredBackend;
mod metrics;
mod response_memory;
mod throughput;
pub use metrics::EntryRequestType;
pub use response_memory::ResponseLimits;
use response_memory::{
    FollowerCheck, ResponseAdmission, ResponsePermit, SharedLeaseSlot, SlotLeaderGuard,
    SlotWaitRole, StreamBudget, StreamChunkPermit, wrap_guarded, wrap_shared_bytes,
};
pub use throughput::SlidingThroughput;
mod routes;

use crate::{
    cache::{CacheConfig, CacheKey, CacheValue, build_hybrid_cache},
    object_store::{
        DownloadError, DownloadLimits, DownloadResources, DownloadScheduler, ObjectPiece,
        PreparedRead, ReadAttempt,
    },
    types::{ObjectKey, ObjectKind, PageId, ReplicaList, ReplicaName},
};

pub(crate) const DEFAULT_BACKEND: &str = "s3";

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

/// Small sub-range slices copied away from a much larger page so slow responses do not pin
/// evicted full-page buffers.
const SMALL_SLICE_COPY_LIMIT: usize = 64 * 1024;

#[derive(Debug)]
struct CachedEntry {
    value: CacheValue,
    egress_lease: Arc<SharedLeaseSlot>,
}

impl CachedEntry {
    fn new(value: CacheValue) -> Self {
        Self {
            value,
            egress_lease: Arc::new(SharedLeaseSlot::default()),
        }
    }
}

impl foyer::Code for CachedEntry {
    fn encode(&self, writer: &mut impl std::io::Write) -> foyer::Result<()> {
        self.value.encode(writer)
    }

    fn decode(reader: &mut impl std::io::Read) -> foyer::Result<Self>
    where
        Self: Sized,
    {
        CacheValue::decode(reader).map(Self::new)
    }

    fn estimated_size(&self) -> usize {
        self.value.estimated_size()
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
    #[error("Cache error: {0}")]
    Cache(#[from] foyer::Error),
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
    /// A kind identifies an immutable object key space across replicas, backend implementations
    /// and server restarts. Changing that key space requires a new kind or clearing the cache.
    pub kind: ObjectKind,
    /// `C0-Backend` names a configured storage client for cache fills. Defaults to `s3`.
    pub backend: Option<http::HeaderValue>,
    pub object: ObjectKey,
    pub replicas: ReplicaList,
    pub byterange: Range<u64>,
    /// When known, reads are admitted and timed at the bytes the object holds, and every
    /// response must report this size.
    pub object_size: Option<u64>,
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
    metrics: metrics::ReplicaCollectors,
}

struct Backends {
    clients: Vec<Arc<BackendClient>>,
    download_resources: Arc<DownloadResources>,
    metrics: Vec<prometheus::Registry>,
}

impl Backends {
    fn get(&self, name: &str) -> Option<&Arc<BackendClient>> {
        self.clients.iter().find(|client| client.name == name)
    }
}

#[derive(Clone)]
pub struct CacheyService {
    cache: foyer::HybridCache<CacheKey, CachedEntry>,
    backends: Arc<Backends>,
    response_admission: Arc<ResponseAdmission>,
    ingress_throughput: Arc<Mutex<SlidingThroughput>>,
    egress_throughput: Arc<Mutex<SlidingThroughput>>,
    server_handle: axum_server::Handle<SocketAddr>,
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
                    .acquire_stream_budget(budget_bytes)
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

        // `StreamBudget` relies on `Buffered` first-polling futures in push order so page N
        // claims the stream's `local_slot` before page N+1 can run.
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
    fn new(service: &CacheyService, mut request: FetchRequest) -> Result<Self, ServiceError> {
        let byterange = &request.byterange;
        assert!(byterange.start < byterange.end);
        assert!(byterange.end <= MAX_RANGE_END);
        assert!(!request.exact || byterange.end - byterange.start <= PAGE_SIZE);

        let client = service
            .backends
            .get(request.backend_name()?)
            .ok_or(ServiceError::UnknownBackend)?;
        let read = client
            .backend
            .clone()
            .prepare(&request.replicas, request.config.take())?;

        metrics::fetch_request_bytes(&request.kind, byterange.end - byterange.start);

        if let Some(object_size) = request.object_size
            && object_size > MAX_OBJECT_SIZE
        {
            metrics::fetch_request_entries(&request.kind, 0);
            return Err(ServiceError::Download(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size: MAX_OBJECT_SIZE,
            }));
        }

        let end = byterange.end.min(request.object_size.unwrap_or(u64::MAX));
        if byterange.start >= end {
            metrics::fetch_request_entries(&request.kind, 0);
            return Err(ServiceError::Download(DownloadError::RangeNotSatisfied {
                requested: byterange.clone(),
                object_size: request.object_size,
            }));
        }

        let start = byterange.start;
        let executor = EntryGetExecutor {
            client: client.clone(),
            read,
            request,
        };
        if executor.request.exact {
            metrics::fetch_request_entries(&executor.request.kind, 1);
            let entry_range = executor.request.byterange.clone();
            return Ok(Self::Single(SingleEntryFetch {
                executor,
                entry_range,
            }));
        }

        let pages = pagerange(&(start..end));
        let count = pages.len();
        metrics::fetch_request_entries(&executor.request.kind, count);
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
    pub async fn new(
        config: ServiceConfig,
        server_handle: axum_server::Handle<SocketAddr>,
    ) -> Result<Self> {
        eyre::ensure!(
            config.download_limits.max_inflight_bytes >= PAGE_SIZE,
            "download memory must hold at least one cache page ({PAGE_SIZE} bytes)"
        );
        config.response_limits.validate()?;
        eyre::ensure!(
            !config.backends.is_empty(),
            "At least one backend is required"
        );
        let ingress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let egress_throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let resources = DownloadResources::new(config.download_limits, ingress_throughput.clone())?;
        let response_admission = ResponseAdmission::new(config.response_limits);
        let replica_registry = prometheus::Registry::new();
        let mut backends = Backends {
            clients: Vec::with_capacity(config.backends.len()),
            download_resources: Arc::clone(&resources),
            metrics: vec![replica_registry.clone()],
        };
        for registration in config.backends {
            registration.validate_name()?;
            let RegisteredBackend {
                name,
                backend,
                download_policy,
                metrics,
            } = registration;
            eyre::ensure!(
                backends.get(&name).is_none(),
                "Duplicate backend name '{name}'"
            );
            let scheduler = resources
                .scheduler_with_overrides(download_policy)
                .map_err(|error| {
                    eyre::eyre!("Invalid download limits for backend '{name}': {error}")
                })?;
            backends.clients.push(Arc::new(BackendClient {
                metrics: metrics::ReplicaCollectors::register(&name, &replica_registry)?,
                name,
                backend,
                scheduler,
            }));
            if let Some(registry) = metrics.into_inner() {
                backends.metrics.push(registry);
            }
        }
        let cache = build_hybrid_cache(config.cache).await?;
        Ok(Self {
            cache,
            backends: Arc::new(backends),
            response_admission,
            ingress_throughput,
            egress_throughput,
            server_handle,
        })
    }

    /// Returns the Prometheus text served at `/metrics`, including the default registry,
    /// this service's replica metrics and each registered backend's metrics.
    pub fn metrics_text(&self) -> prometheus::Result<Bytes> {
        for client in &self.backends.clients {
            client.scheduler.observe_replica_metrics(|replica, stats| {
                client.metrics.set_replica_stats(replica, stats);
            });
        }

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
        let (download_reserved, download_limit) =
            self.backends.download_resources.download_memory();
        metrics::observe_download_memory(download_reserved, download_limit);
        metrics::observe_response_memory(
            self.response_admission.reserved_bytes(),
            self.response_admission.max_bytes(),
            self.response_admission.waiting(),
        );
        metrics::gather(&self.backends.metrics)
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
    /// backend, replica order and configuration. All waiters share the result, including failures.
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

fn record_entry_success(
    kind: &ObjectKind,
    source: Source,
    coalesced: bool,
    cached_at: u32,
) -> Option<NonZeroU32> {
    metrics::entry_request_count(kind, EntryRequestType::Success);
    match source {
        Source::Memory => {
            metrics::entry_request_count(kind, EntryRequestType::CacheHit);
            metrics::entry_request_count(kind, EntryRequestType::CacheHitMemory);
            NonZeroU32::new(cached_at)
        }
        Source::Disk => {
            metrics::entry_request_count(kind, EntryRequestType::CacheHit);
            metrics::entry_request_count(kind, EntryRequestType::CacheHitDisk);
            NonZeroU32::new(cached_at)
        }
        Source::Outer => {
            if coalesced {
                metrics::entry_request_count(kind, EntryRequestType::Coalesced);
            }
            None
        }
    }
}

fn record_memory_hit_metrics(kind: &ObjectKind, cached_at: u32) -> Option<NonZeroU32> {
    metrics::entry_request_count(kind, EntryRequestType::Access);
    record_entry_success(kind, Source::Memory, false, cached_at)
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
) -> Option<Bytes> {
    let entry_len = cached.value.data.len();
    let slice_len = slice.len();
    if should_copy_slice(slice_len, entry_len) {
        if let Some(permit) = admission.try_acquire(slice_len as u64) {
            return Some(permit.wrap_bytes(slice.copy_from(&cached.value.data)));
        }
        return try_bind_existing_lease(cached, slice);
    }
    let lease = cached
        .egress_lease
        .get_or_try_acquire(admission, entry_len)?;
    Some(wrap_shared_bytes(
        lease,
        slice.slice_from(&cached.value.data),
    ))
}

struct ResponseGatedRead<'a> {
    inner: &'a dyn PreparedRead,
    admission: &'a ResponseAdmission,
    kind: &'a ObjectKind,
    needed_bytes: u64,
    rejected: AtomicBool,
    started_download: AtomicBool,
}

impl PreparedRead for ResponseGatedRead<'_> {
    fn can_start_read(&self) -> bool {
        // Gate only before the first backend copy starts so fallback, hedge, and retry copies
        // are never suppressed once a download is committed.
        if self.started_download.load(Ordering::Relaxed) {
            return true;
        }
        if self.admission.is_saturated(self.needed_bytes) {
            self.rejected.store(true, Ordering::Relaxed);
            return false;
        }
        if !self.started_download.swap(true, Ordering::Relaxed) {
            metrics::entry_request_count(self.kind, EntryRequestType::Download);
        }
        true
    }

    fn read<'a>(
        &'a self,
        attempt: ReadAttempt<'a>,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>> {
        self.inner.read(attempt)
    }
}

struct EntryGetExecutor {
    read: Box<dyn PreparedRead>,
    client: Arc<BackendClient>,
    request: FetchRequest,
}

impl EntryGetExecutor {
    async fn download_entry(
        &self,
        range: &Range<u64>,
        response_gate: Option<(Arc<ResponseAdmission>, u64)>,
    ) -> Result<CacheValue, ServiceError> {
        let Self {
            client,
            request,
            read,
        } = self;

        let out = if let Some((admission, needed_bytes)) = response_gate {
            if admission.is_saturated(needed_bytes) {
                return Err(ServiceError::ResponseOverloaded);
            }
            let gated_read = ResponseGatedRead {
                inner: read.as_ref(),
                admission: &admission,
                kind: &request.kind,
                needed_bytes,
                rejected: AtomicBool::new(false),
                started_download: AtomicBool::new(false),
            };
            match client
                .scheduler
                .download_prepared(
                    &request.replicas,
                    &request.object,
                    range,
                    request.object_size,
                    &gated_read,
                )
                .await
            {
                Ok(out) => out,
                Err(DownloadError::AdmissionTimeout)
                    if gated_read.rejected.load(Ordering::Relaxed)
                        && !gated_read.started_download.load(Ordering::Relaxed) =>
                {
                    return Err(ServiceError::ResponseOverloaded);
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Download);
            client
                .scheduler
                .download_prepared(
                    &request.replicas,
                    &request.object,
                    range,
                    request.object_size,
                    read.as_ref(),
                )
                .await?
        };
        metrics::download_latency(&request.kind, out.latency);
        if out.hedged {
            metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Hedged);
        }
        if let Some(hedge) = out.hedge {
            client.metrics.hedge_count(
                &request.kind,
                &request.replicas[out.primary_replica_idx],
                hedge,
            );
        }
        if out.primary_replica_idx == 0 {
            metrics::entry_request_count(&request.kind, metrics::EntryRequestType::ClientPref);
        }
        if out.used_replica_idx != out.primary_replica_idx {
            metrics::entry_request_count(&request.kind, metrics::EntryRequestType::Fallback);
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
        }
    }

    async fn execute(
        self: Arc<Self>,
        range: Range<u64>,
        cache: foyer::HybridCache<CacheKey, CachedEntry>,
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
    cache: &foyer::HybridCache<CacheKey, CachedEntry>,
    cache_key: &CacheKey,
    executor: &Arc<EntryGetExecutor>,
    response_gate: Option<(Arc<ResponseAdmission>, u64)>,
) -> Result<
    (
        foyer::HybridCacheEntry<CacheKey, CachedEntry>,
        Option<NonZeroU32>,
    ),
    ServiceError,
> {
    metrics::entry_request_count(&cache_key.kind, EntryRequestType::Access);

    loop {
        let fetched_by_current_request = Arc::new(AtomicBool::new(false));
        let result = cache
            .get_or_fetch(cache_key, {
                let fetched_by_current_request = Arc::clone(&fetched_by_current_request);
                let executor = Arc::clone(executor);
                let range = cache_key.range.clone();
                let response_gate = response_gate.clone();
                move || async move {
                    fetched_by_current_request.store(true, Ordering::Relaxed);
                    executor
                        .download_entry(&range, response_gate)
                        .await
                        .map(CachedEntry::new)
                }
            })
            .await
            .map_err(|err| {
                err.downcast_ref::<ServiceError>()
                    .cloned()
                    .unwrap_or(ServiceError::Cache(err))
            });

        match result {
            Ok(entry) => {
                let cached_at = record_entry_success(
                    &entry.key().kind,
                    entry.source(),
                    !fetched_by_current_request.load(Ordering::Relaxed),
                    entry.value().value.cached_at,
                );
                return Ok((entry, cached_at));
            }
            // A coalesced follower (e.g. HEAD, multi-page stream, or a smaller slice) must not
            // inherit a gated leader's response-memory rejection; retry under its own gate.
            Err(ServiceError::ResponseOverloaded)
                if !fetched_by_current_request.load(Ordering::Relaxed)
                    && response_gate
                        .as_ref()
                        .is_none_or(|(admission, needed)| !admission.is_saturated(*needed)) =>
            {
                tokio::task::yield_now().await;
            }
            Err(err) => return Err(err),
        }
    }
}

async fn fetch_unreserved(
    cache: &foyer::HybridCache<CacheKey, CachedEntry>,
    lookup: EntryLookup<'_>,
    executor: &Arc<EntryGetExecutor>,
) -> Result<Chunk, ServiceError> {
    let (entry, cached_at) = fetch_via_cache(cache, lookup.key, executor, None).await?;
    let cached = entry.value();
    let slice = validate_entry_slice(lookup, &cached.value)?;
    let data = slice.slice_from(&cached.value.data);
    Ok(build_chunk(&cached.value, data, slice.range, cached_at))
}

async fn fetch_stream_page_reserved(
    cache: &foyer::HybridCache<CacheKey, CachedEntry>,
    lookup: EntryLookup<'_>,
    stream_budget: &Arc<StreamBudget>,
    executor: &Arc<EntryGetExecutor>,
) -> Result<Chunk, ServiceError> {
    // Speculative cross-page prefetches can retain a completed backing entry in foyer's channel
    // while the preceding frame stalls on flow control, so reserve the full expected backing entry
    // until `bind_with_permit` copies/shrinks it.
    let prefetch_bytes = expected_entry_bytes(&lookup.key.range, lookup.object_size);
    let chunk_permit = stream_budget.acquire_chunk(prefetch_bytes).await;
    let (entry, cached_at) = fetch_via_cache(cache, lookup.key, executor, None).await?;
    let cached = entry.value();
    let slice = validate_entry_slice(lookup, &cached.value)?;
    let data = match chunk_permit {
        StreamChunkPermit::Global(permit) => bind_with_permit(cached, &slice, permit),
        StreamChunkPermit::StreamSlot(slot) => {
            if should_copy_slice(slice.len(), cached.value.data.len()) {
                wrap_guarded(slice.copy_from(&cached.value.data), slot)
            } else if let Some(data) = try_bind_existing_lease(cached, &slice) {
                drop(slot);
                data
            } else {
                wrap_guarded(slice.slice_from(&cached.value.data), slot)
            }
        }
    };
    Ok(build_chunk(&cached.value, data, slice.range, cached_at))
}

#[derive(Clone, Copy)]
enum EntryMetricState {
    UnrecordedMemoryHit,
    Recorded(Option<NonZeroU32>),
}

impl EntryMetricState {
    fn resolve(self, kind: &ObjectKind, cached_at: u32) -> Option<NonZeroU32> {
        match self {
            Self::UnrecordedMemoryHit => record_memory_hit_metrics(kind, cached_at),
            Self::Recorded(cached_at) => cached_at,
        }
    }
}

enum WaitForEntry {
    Shared(Chunk),
    Permit(ResponsePermit, Option<SlotLeaderGuard>),
}

struct EntryWait<'a> {
    lookup: EntryLookup<'a>,
    metric_state: EntryMetricState,
    deadline: tokio::time::Instant,
}

impl EntryWait<'_> {
    fn shared_chunk(
        &self,
        cached: &CachedEntry,
        slice: ValidatedSlice,
        lease: response_memory::ResponseLease,
    ) -> WaitForEntry {
        let cached_at = self
            .metric_state
            .resolve(&self.lookup.key.kind, cached.value.cached_at);
        let data = wrap_shared_bytes(lease, slice.slice_from(&cached.value.data));
        WaitForEntry::Shared(build_chunk(&cached.value, data, slice.range, cached_at))
    }
}

async fn wait_for_permit_or_lease(
    service: &CacheyService,
    lookup: EntryLookup<'_>,
    entry: foyer::HybridCacheEntry<CacheKey, CachedEntry>,
    mut slice: ValidatedSlice,
    metric_state: EntryMetricState,
) -> Result<WaitForEntry, ServiceError> {
    let admission = &service.response_admission;
    let wait = EntryWait {
        lookup,
        metric_state,
        deadline: admission.deadline()?,
    };
    let initial_len = entry.value().value.data.len();
    let mut slot = Arc::clone(&entry.value().egress_lease);
    let mut needed_bytes = exact_needed_bytes(&slice, initial_len);
    let mut is_copied_slice = should_copy_slice(slice.len(), initial_len);
    let mut entry = Some(entry);

    loop {
        if let Some(current) = entry.as_ref() {
            let cached = current.value();
            let entry_len = cached.value.data.len();
            slot = Arc::clone(&cached.egress_lease);
            needed_bytes = exact_needed_bytes(&slice, entry_len);
            is_copied_slice = should_copy_slice(slice.len(), entry_len);
        }

        let (leader_guard, lease_notify, is_follower) = if is_copied_slice {
            (None, slot.waiter_notify(), false)
        } else if let Some(current) = entry.as_ref() {
            match slot.claim_waiter() {
                Ok(lease) => return Ok(wait.shared_chunk(current.value(), slice, lease)),
                Err(SlotWaitRole::Leader { guard, notify }) => (Some(guard), notify, false),
                Err(SlotWaitRole::Follower(notify)) => (None, notify, true),
            }
        } else {
            match slot.claim_evicted_waiter() {
                SlotWaitRole::Leader { guard, notify } => (Some(guard), notify, false),
                SlotWaitRole::Follower(notify) => (None, notify, true),
            }
        };

        let mut notified = std::pin::pin!(lease_notify.notified());
        notified.as_mut().enable();
        if is_follower {
            if let Some(current) = entry.as_ref() {
                match slot.check_follower() {
                    FollowerCheck::Lease(lease) => {
                        return Ok(wait.shared_chunk(current.value(), slice, lease));
                    }
                    FollowerCheck::LeaderGone => continue,
                    FollowerCheck::LeaderActive => {}
                }
            } else if !slot.is_leader_waiting() {
                continue;
            }
        } else if let Some(current) = entry.as_ref()
            && let Some(lease) = current.value().egress_lease.existing()
        {
            return Ok(wait.shared_chunk(current.value(), slice, lease));
        }

        // Drop the entry before awaiting so an un-leased buffer is never pinned while waiting.
        drop(entry.take());

        if is_follower {
            let _follower_wait = admission.enter_follower_wait()?;
            tokio::time::timeout_at(wait.deadline, &mut notified)
                .await
                .map_err(|_| ServiceError::ResponseOverloaded)?;
        } else {
            tokio::select! {
                biased;
                () = &mut notified => drop(leader_guard),
                permit = admission.acquire_until(needed_bytes, wait.deadline) => {
                    return Ok(WaitForEntry::Permit(permit?, leader_guard));
                }
            }
        }

        if let Some(next_entry) = service.cache.memory().get(lookup.key) {
            let cached = next_entry.value();
            let next_slice = validate_entry_slice(lookup, &cached.value)?;
            if let Some(lease) = cached.egress_lease.existing() {
                return Ok(wait.shared_chunk(cached, next_slice, lease));
            }
            entry = Some(next_entry);
            slice = next_slice;
        }
        // If evicted, keep `slot` so awakened followers re-elect a single leader instead of
        // independently flooding global admission.
    }
}

async fn fetch_single_reserved(
    service: &CacheyService,
    executor: Arc<EntryGetExecutor>,
    cache_key: CacheKey,
) -> Result<Chunk, ServiceError> {
    let admission = &service.response_admission;
    let lookup = EntryLookup {
        key: &cache_key,
        byterange: &executor.request.byterange,
        object_size: executor.request.object_size,
    };
    let gate_bytes = page_budget_bytes(&cache_key.range, lookup.byterange, lookup.object_size);

    let (entry, metric_state) = if !admission.is_saturated(gate_bytes) {
        let gate = Some((Arc::clone(admission), gate_bytes));
        let (entry, cached_at) =
            fetch_via_cache(&service.cache, &cache_key, &executor, gate).await?;
        (entry, EntryMetricState::Recorded(cached_at))
    } else if let Some(entry) = service.cache.memory().get(&cache_key) {
        (entry, EntryMetricState::UnrecordedMemoryHit)
    } else {
        return Err(ServiceError::ResponseOverloaded);
    };

    let cached = entry.value();
    let slice = match validate_entry_slice(lookup, &cached.value) {
        Ok(slice) => slice,
        Err(err) => {
            let _ = metric_state.resolve(&cache_key.kind, cached.value.cached_at);
            return Err(err);
        }
    };
    if let Some(data) = try_bind_immediate(cached, &slice, admission) {
        let cached_at = metric_state.resolve(&cache_key.kind, cached.value.cached_at);
        return Ok(build_chunk(&cached.value, data, slice.range, cached_at));
    }

    let (permit, _leader_guard) =
        match wait_for_permit_or_lease(service, lookup, entry, slice, metric_state).await? {
            WaitForEntry::Shared(chunk) => return Ok(chunk),
            WaitForEntry::Permit(permit, guard) => (permit, guard),
        };

    let (entry, cached_at) = if let Some(entry) = service.cache.memory().get(&cache_key) {
        let cached_at = metric_state.resolve(&cache_key.kind, entry.value().value.cached_at);
        (entry, cached_at)
    } else {
        // Re-fetch if evicted while waiting; we already hold the response permit so bypass the
        // pre-download saturation gate.
        fetch_via_cache(&service.cache, &cache_key, &executor, None).await?
    };

    let cached = entry.value();
    let slice = validate_entry_slice(lookup, &cached.value)?;
    if permit.reserved_bytes() < exact_needed_bytes(&slice, cached.value.data.len()) {
        return Err(ServiceError::ResponseOverloaded);
    }
    let data = bind_with_permit(cached, &slice, permit);
    Ok(build_chunk(&cached.value, data, slice.range, cached_at))
}

fn now() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as u32
}

#[cfg(test)]
mod tests {
    use std::{
        future::ready,
        num::NonZeroUsize,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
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
        CachedEntry, CacheyService, FetchRequest, MAX_OBJECT_SIZE, PAGE_SIZE, RegisteredBackend,
        ResponseLimits, ServiceConfig, ServiceError, metrics, pagerange,
    };
    use crate::{
        cache::{CacheConfig, CacheKey, CacheValue},
        object_store::{
            Backend, DownloadError, DownloadLimits, Downloader, ObjectPiece, ReadRequest,
        },
        types::{ObjectKey, ObjectKind, ReplicaList, ReplicaName},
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

    async fn service(endpoint: &str, memory_size: ByteSize) -> CacheyService {
        service_with_backends(
            memory_size,
            vec![RegisteredBackend::new("s3", mock_s3_client(endpoint))],
        )
        .await
        .expect("service")
    }

    async fn service_with_backends(
        memory_size: ByteSize,
        backends: Vec<RegisteredBackend>,
    ) -> eyre::Result<CacheyService> {
        CacheyService::new(
            ServiceConfig {
                backends,
                cache: CacheConfig {
                    memory_size,
                    disk_cache: None,
                    metrics_registry: None,
                },
                download_limits: DownloadLimits::default(),
                response_limits: ResponseLimits::default(),
            },
            axum_server::Handle::new(),
        )
        .await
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
    async fn registration_requires_unique_valid_backend_names() {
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
            let result = service_with_backends(ByteSize::mib(16), backends).await;
            assert!(
                result.is_err_and(|error| error.to_string().contains(expected)),
                "{names:?}"
            );
        }
    }

    #[tokio::test]
    async fn service_requires_download_memory_for_a_full_page() {
        for max_inflight_bytes in [PAGE_SIZE - 1, PAGE_SIZE] {
            let result = CacheyService::new(
                ServiceConfig {
                    backends: vec![RegisteredBackend::new("archive", TestBackend::default())],
                    cache: CacheConfig {
                        memory_size: ByteSize::mib(16),
                        disk_cache: None,
                        metrics_registry: None,
                    },
                    download_limits: DownloadLimits {
                        max_inflight_bytes,
                        ..DownloadLimits::default()
                    },
                    response_limits: ResponseLimits::default(),
                },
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
                backend: None,
                kind: ObjectKind::new("full-address-space").unwrap(),
                object: ObjectKey::new("object").unwrap(),
                replicas: ReplicaName::new("bucket").unwrap().into(),
                byterange: 0..1 << 40,
                object_size: None,
                exact: false,
                config: None,
            },
            NonZeroUsize::MIN,
        ));
        let snapshot = metrics::gather(&[]).unwrap();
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
        let replica = ReplicaName::new("bucket").unwrap();
        let replicas = ReplicaList::from(replica.clone());
        let data = Bytes::from(vec![7; 2 * PAGE_SIZE as usize]);
        let (endpoint, _, server_handle) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(64)).await;
        service.cache.insert(
            CacheKey {
                kind: kind.clone(),
                object: object.clone(),
                range: PAGE_SIZE..2 * PAGE_SIZE,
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
    #[tokio::test]
    async fn object_size_must_match_the_replica_but_never_shortens_a_page() {
        let kind = ObjectKind::new("object-size").unwrap();
        let object = ObjectKey::new("object").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let data = Bytes::from(vec![7; 4096]);
        let (endpoint, request_count, server_handle) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let service = service(&endpoint, ByteSize::mib(16)).await;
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
        let service = service(&endpoint, ByteSize::mib(16)).await;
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
            .get(&CacheKey {
                kind: kind.clone(),
                object: object.clone(),
                range: 100..200,
            })
            .await
            .expect("cache")
            .expect("exact entry");
        assert_eq!(cached.value().value.data, data.slice(100..200));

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
    async fn concurrent_reads_with_different_replica_orders_share_one_download() {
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
        let service = service(&endpoint, ByteSize::mib(16)).await;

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
        let snapshot = super::metrics::gather(&[]).unwrap();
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
                    backend: None,
                    kind: ObjectKind::new("oversized-object").unwrap(),
                    object: ObjectKey::new("object").unwrap(),
                    replicas: ReplicaName::new("bucket").unwrap().into(),
                    byterange: 0..4,
                    object_size: Some(MAX_OBJECT_SIZE + 1),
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

    #[tokio::test]
    async fn s3_applies_retry_overrides_and_validates_headers_on_hits() {
        use axum::response::IntoResponse as _;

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
        let router = service(&endpoint, ByteSize::mib(16)).await.into_router();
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
        let snapshot = metrics::gather(&[]).unwrap();
        let text = std::str::from_utf8(&snapshot).unwrap();
        assert!(text.contains("cachey_fetch_request_bytes_count{kind=\"photos;archive\"} 4\n"));
        assert!(text.contains("cachey_fetch_request_entries_count{kind=\"photos;archive\"} 4\n"));
        server.abort();
    }

    #[tokio::test]
    async fn named_s3_clients_use_distinct_endpoints_and_share_cache_fills() {
        use http_body_util::BodyExt as _;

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
            .await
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

    #[tokio::test]
    async fn backend_metrics_are_namespaced_and_first_registration_wins() -> eyre::Result<()> {
        use prometheus::register_int_gauge_with_registry;

        let fetch = RegisteredBackend::new("fetch", TestBackend::default());
        let request = RegisteredBackend::new("fetch_request", TestBackend::default());
        let first = fetch.metrics_registry()?;
        let second = request.metrics_registry()?.clone();
        register_int_gauge_with_registry!("request_bytes", "First", first)?.set(1);
        register_int_gauge_with_registry!("bytes", "Second", second)?.set(2);

        let service = service_with_backends(ByteSize::mib(16), vec![fetch, request]).await?;
        register_int_gauge_with_registry!("retries", "Retries", second)?.set(3);
        metrics::fetch_request_bytes(&ObjectKind::new("test").unwrap(), 42);
        let snapshot = service.metrics_text()?;
        let text = std::str::from_utf8(&snapshot)?;
        assert!(text.contains("# TYPE cachey_fetch_request_bytes histogram"));
        assert_eq!(
            text.matches("# TYPE cachey_backend_fetch_request_bytes ")
                .count(),
            1
        );
        assert!(text.contains("cachey_backend_fetch_request_bytes 1\n"));
        assert!(text.contains("cachey_backend_fetch_request_retries 3\n"));
        Ok(())
    }

    #[tokio::test]
    async fn default_backend_exports_its_registry_and_shares_replica_metrics_across_kinds() {
        use http_body_util::BodyExt as _;

        let backend = RegisteredBackend::new("s3", TestBackend::default());
        let calls = AtomicUsize::new(0);
        let gauge = prometheus::PullingGauge::new(
            "scrapes",
            "Backend metric collections",
            Box::new(move || (calls.fetch_add(1, Ordering::Relaxed) + 1) as f64),
        )
        .unwrap();
        backend
            .metrics_registry()
            .unwrap()
            .register(Box::new(gauge))
            .unwrap();
        let router = service_with_backends(ByteSize::mib(16), vec![backend])
            .await
            .unwrap()
            .into_router();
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
            assert_eq!(
                text.matches("# TYPE cachey_backend_s3_scrapes gauge")
                    .count(),
                1
            );
            assert!(text.contains(&format!("cachey_backend_s3_scrapes {count}\n")));
        }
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
            ready(Ok(ObjectPiece {
                data,
                mtime: 0,
                object_size,
            }))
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
        .await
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

            fn resolve_replica(&self, _: &ReplicaName) -> Option<Self::Replica> {
                Some(AtomicUsize::new(0))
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
                ready(Ok(ObjectPiece {
                    data: Bytes::from(vec![attempt as u8; len as usize]),
                    mtime: 0,
                    object_size,
                }))
            }
        }

        let service = service_with_backends(
            ByteSize::mib(32),
            vec![RegisteredBackend::new("paged", Paged)],
        )
        .await
        .unwrap();
        let request = FetchRequest {
            backend: Some("paged".parse().unwrap()),
            kind: ObjectKind::new("pages").unwrap(),
            object: ObjectKey::new("object").unwrap(),
            replicas: ReplicaName::new("primary").unwrap().into(),
            byterange: PAGE_SIZE - 1..PAGE_SIZE + 1,
            object_size: None,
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

    #[tokio::test]
    async fn fetch_single_chunk_egress_counts_only_polled_bodies() {
        use http_body_util::BodyExt as _;

        let kind = ObjectKind::new("egress-accounting").unwrap();
        let replica = ReplicaName::new("bucket").unwrap();
        let object = ObjectKey::new("small").unwrap();
        let data = Bytes::from(vec![0xab; 4096]);
        let (endpoint, _, s3) =
            spawn_mock_s3_server(&replica, &object, data.clone(), Duration::ZERO).await;
        let svc = service(&endpoint, ByteSize::mib(16)).await;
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
        ] {
            let error = service_with_backends(ByteSize::mib(16), vec![backend])
                .await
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
                .with_hedge_budget_percent(0),
            RegisteredBackend::new("full_hedge", TestBackend::default())
                .with_hedge_budget_percent(100),
        ] {
            service_with_backends(ByteSize::mib(16), vec![backend])
                .await
                .expect("valid boundary limits");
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

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
            self.delays.get(name.as_ref()).copied()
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
                    Ok(ObjectPiece {
                        mtime: 0,
                        data: Bytes::from_static(b"data"),
                        object_size: 4,
                    })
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

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
        }

        async fn read(
            &self,
            _request: ReadRequest<'_, Self>,
        ) -> Result<ObjectPiece, DownloadError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.entered.notify_one();
            self.release.notified().await;
            Ok(ObjectPiece {
                mtime: 0,
                data: Bytes::from_static(b"data"),
                object_size: 4,
            })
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

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
        }

        async fn read(
            &self,
            _request: ReadRequest<'_, Self>,
        ) -> Result<ObjectPiece, DownloadError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let delay = self.delays.lock().pop_front().unwrap_or(Duration::ZERO);
            tokio::time::sleep(delay).await;
            Ok(ObjectPiece {
                mtime: 0,
                data: Bytes::from_static(b"data"),
                object_size: 4,
            })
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
            exact: true,
            config: None,
        }
    }

    #[tokio::test]
    async fn per_backend_timeouts_deprioritize_cold_replica_without_affecting_default_backend() {
        use std::collections::HashMap;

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

            let service = service_with_backends(ByteSize::mib(16), vec![s3, native])
                .await
                .unwrap();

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

            let metrics = service.metrics_text().unwrap();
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
        let service = CacheyService::new(
            ServiceConfig {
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
                    disk_cache: None,
                    metrics_registry: None,
                },
                download_limits: DownloadLimits {
                    max_inflight_requests: 1,
                    ..DownloadLimits::default()
                },
                response_limits: ResponseLimits::default(),
            },
            axum_server::Handle::new(),
        )
        .await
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
        let service = CacheyService::new(
            ServiceConfig {
                backends: vec![
                    RegisteredBackend::new("s3", no_hedge_backend).with_hedge_budget_percent(0),
                    RegisteredBackend::new("native", hedged_backend)
                        .with_replica_timeout(Duration::from_millis(500))
                        .with_hedge_budget_percent(100),
                ],
                cache: CacheConfig {
                    memory_size: ByteSize::mib(16),
                    disk_cache: None,
                    metrics_registry: None,
                },
                download_limits: DownloadLimits {
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                },
                response_limits: ResponseLimits::default(),
            },
            axum_server::Handle::new(),
        )
        .await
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

    #[tokio::test]
    async fn service_validates_response_limits() {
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
        ] {
            let result = CacheyService::new(
                ServiceConfig {
                    backends: vec![RegisteredBackend::new("s3", TestBackend::default())],
                    cache: CacheConfig {
                        memory_size: ByteSize::mib(16),
                        disk_cache: None,
                        metrics_registry: None,
                    },
                    download_limits: DownloadLimits::default(),
                    response_limits,
                },
                axum_server::Handle::new(),
            )
            .await;
            assert!(
                result.is_err_and(|error| error.to_string().contains(expected)),
                "{response_limits:?}"
            );
        }
    }

    #[derive(Debug)]
    struct MapBackend {
        objects: std::collections::HashMap<String, Bytes>,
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

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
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
            ready(Ok(ObjectPiece {
                mtime: 1_700_000_000,
                data: object.slice(request.range.start as usize..end as usize),
                object_size,
            }))
        }
    }

    #[derive(Debug)]
    struct GatedMapBackend {
        objects: std::collections::HashMap<String, Bytes>,
        gate_key: Option<String>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl Backend for GatedMapBackend {
        type Config = ();
        type Replica = ();

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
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
            Ok(ObjectPiece {
                mtime: 1_700_000_000,
                data: data.slice(request.range.start as usize..end as usize),
                object_size: data.len() as u64,
            })
        }
    }

    async fn spawn_http2_service_with_config(
        config: ServiceConfig,
    ) -> (
        CacheyService,
        std::net::SocketAddr,
        axum_server::Handle<std::net::SocketAddr>,
    ) {
        let server_handle = axum_server::Handle::<std::net::SocketAddr>::new();
        let service = CacheyService::new(config, server_handle.clone())
            .await
            .unwrap();
        let app = service.clone().into_router();
        let serve_handle = server_handle.clone();
        tokio::spawn(async move {
            let mut server = axum_server::bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))
                .handle(serve_handle);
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
    ) -> (
        CacheyService,
        std::net::SocketAddr,
        axum_server::Handle<std::net::SocketAddr>,
    ) {
        spawn_http2_service_with_config(ServiceConfig {
            backends: vec![RegisteredBackend::new("s3", backend)],
            cache: CacheConfig {
                memory_size,
                disk_cache: None,
                metrics_registry: None,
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
        addr: std::net::SocketAddr,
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
        addr: std::net::SocketAddr,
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
        std::net::SocketAddr,
        axum_server::Handle<std::net::SocketAddr>,
        Arc<AtomicUsize>,
    ) {
        let (backend, calls) = MapBackend::new(objects);
        let (service, addr, server_handle) =
            spawn_http2_backend_service(backend, memory_size, response_limits).await;
        (service, addr, server_handle, calls)
    }

    async fn connect_http2_client(
        addr: std::net::SocketAddr,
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
        while service.response_admission.reserved_bytes() != expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for reserved_bytes == {expected}, got {}",
                service.response_admission.reserved_bytes()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn http2_slow_pipelined_clients_bound_response_memory_and_return_503() {
        use http_body_util::BodyExt as _;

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

        // First two 8 MiB responses fill the 16 MiB response memory budget and stall on H2 flow
        // control.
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

        // Two more distinct 8 MiB GETs exceed response memory and fail cleanly with 503 without
        // hitting the backend.
        let (r2, r3) = tokio::join!(
            client.send_request(make_req(http::Method::GET, "seg-2")),
            client.send_request(make_req(http::Method::GET, "seg-3")),
        );
        assert_eq!(r2.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r3.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(calls.load(Ordering::Relaxed), 2);

        let metrics_bytes = service.metrics_text().unwrap();
        let metrics_text = std::str::from_utf8(&metrics_bytes).unwrap();
        for expected in [
            format!("cachey_response_memory_bytes {PAGE_SIZE}\n"),
            format!("cachey_response_memory_limit_bytes {PAGE_SIZE}\n"),
            "cachey_response_memory_waits_total ".to_owned(),
            "cachey_download_memory_bytes 0\n".to_owned(),
            format!(
                "cachey_download_memory_limit_bytes {}\n",
                DownloadLimits::default().max_inflight_bytes
            ),
            "cachey_fetch_requests_total{kind=\"h2-slow-bound\",method=\"GET\",status=\"failed:init:response_overloaded\"} 2\n".to_owned(),
        ] {
            assert!(
                metrics_text.contains(&expected),
                "missing {expected:?} in:\n{metrics_text}"
            );
        }

        // HEAD requests do not reserve response body memory, even while the budget is full;
        // fetching seg-2 here also forces eviction in the 16 MiB cache while r0/r1 stay unread.
        let head = client
            .send_request(make_req(http::Method::HEAD, "seg-2"))
            .await
            .unwrap();
        assert_eq!(head.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(service.response_admission.reserved_bytes(), PAGE_SIZE);

        // Draining both slow responses releases their reservations back to zero.
        let b0 = r0.into_body().collect().await.unwrap().to_bytes();
        let b1 = r1.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(b0, objects[0].1);
        assert_eq!(b1, objects[1].1);
        wait_for_reserved_bytes(&service, 0).await;

        // Previously rejected keys now succeed cleanly.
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
        use http_body_util::BodyExt as _;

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
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let make_req =
            |key: &str| h2_get_req(addr, "h2-reset", key, 0, seg_size - 1, Some(seg_size));

        let r0 = client.send_request(make_req("seg-0")).await.unwrap();
        let r1 = client.send_request(make_req("seg-1")).await.unwrap();
        assert_eq!(r0.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        // Dropping unread H2 responses triggers RST_STREAM and releases response memory.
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
        use http_body_util::BodyExt as _;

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
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let make_req =
            |key: &str| h2_get_req(addr, "h2-shared", key, 0, seg_size - 1, Some(seg_size));

        // Saturate the 16 MiB budget with two distinct 8 MiB unread responses.
        let hot_0 = client.send_request(make_req("hot")).await.unwrap();
        let other = client.send_request(make_req("other")).await.unwrap();
        assert_eq!(hot_0.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(other.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        // Additional concurrent readers of the already-leased hot entry succeed without taking
        // more response memory, even while the budget is completely full.
        let hot_1 = client.send_request(make_req("hot")).await.unwrap();
        let hot_2 = client.send_request(make_req("hot")).await.unwrap();
        assert_eq!(hot_1.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(hot_2.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(service.response_admission.reserved_bytes(), PAGE_SIZE);

        // Even after evicting the cache, the shared lease remains charged until the final reader
        // drains.
        service.cache.memory().evict_all();
        assert_eq!(hot_0.into_body().collect().await.unwrap().to_bytes(), data0);
        assert_eq!(hot_1.into_body().collect().await.unwrap().to_bytes(), data0);
        assert_eq!(service.response_admission.reserved_bytes(), PAGE_SIZE);

        assert_eq!(hot_2.into_body().collect().await.unwrap().to_bytes(), data0);
        wait_for_reserved_bytes(&service, seg_size as u64).await;

        assert_eq!(other.into_body().collect().await.unwrap().to_bytes(), data1);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_small_slice_detaches_from_large_page_and_charges_slice_size() {
        use http_body_util::BodyExt as _;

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

        // Because the 4 KiB slice detached from the 16 MiB page, an 8 MiB read fits immediately.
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
    async fn http2_multi_page_stream_completes_within_single_page_response_budget() {
        use http_body_util::BodyExt as _;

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
        assert!(service.response_admission.reserved_bytes() <= PAGE_SIZE);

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
    async fn http2_coalesced_misses_deduplicate_response_memory() {
        use http_body_util::BodyExt as _;

        let seg_size = 8 * 1024 * 1024usize;
        let data = Bytes::from(vec![0x33; seg_size]);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let (service, addr, server_handle) = spawn_http2_backend_service(
            GatedMapBackend {
                objects: [("shared-seg".to_owned(), data.clone())]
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
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let make_req = || {
            h2_get_req(
                addr,
                "h2-coalesced",
                "shared-seg",
                0,
                seg_size - 1,
                Some(seg_size),
            )
        };

        // Send 4 concurrent cold requests for the same 8 MiB entry (32 MiB nominal > 16 MiB
        // budget). foyer coalesces the download with zero response bytes held during S3 IO, then
        // all 4 responses share one exact 8 MiB lease once fetched.
        let f0 = client.send_request(make_req());
        let f1 = client.send_request(make_req());
        let f2 = client.send_request(make_req());
        let f3 = client.send_request(make_req());

        entered.notified().await;
        wait_for_entry_access("h2-coalesced", 4).await;
        assert_eq!(service.response_admission.reserved_bytes(), 0);
        release.notify_one();

        let (r0, r1, r2, r3) = tokio::join!(f0, f1, f2, f3);
        let responses = [r0.unwrap(), r1.unwrap(), r2.unwrap(), r3.unwrap()];
        for resp in &responses {
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        wait_for_reserved_bytes(&service, seg_size as u64).await;

        for resp in responses {
            assert_eq!(resp.into_body().collect().await.unwrap().to_bytes(), data);
        }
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
            while service.response_admission.waiting() == 0 {
                assert!(tokio::time::Instant::now() < enter_deadline);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let mut max_waiting = service.response_admission.waiting();
            let sample_deadline = tokio::time::Instant::now() + Duration::from_millis(80);
            while tokio::time::Instant::now() < sample_deadline {
                max_waiting = max_waiting.max(service.response_admission.waiting());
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
        assert_eq!(service.response_admission.waiting(), 0);

        drop(blocker);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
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

    #[tokio::test]
    async fn http2_saturated_small_slice_falls_back_to_existing_entry_lease() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x55; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [("hot".to_owned(), full_page.clone())],
            ByteSize::mib(32),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_millis(80),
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

        // While the full-page entry is already leased and the budget is completely saturated,
        // full-page, medium, and small sub-range reads all share the existing lease.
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
        assert_eq!(service.response_admission.reserved_bytes(), PAGE_SIZE);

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
    async fn http2_coalesced_cold_misses_without_size_hint_share_single_reservation() {
        use http_body_util::BodyExt as _;

        #[derive(Debug)]
        struct SlowBackend {
            data: Bytes,
            delay: Duration,
            calls: Arc<AtomicUsize>,
        }

        impl Backend for SlowBackend {
            type Config = ();
            type Replica = ();

            fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
                Some(())
            }

            async fn read(
                &self,
                request: ReadRequest<'_, Self>,
            ) -> Result<ObjectPiece, DownloadError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(self.delay).await;
                let end = request.range.end.min(self.data.len() as u64);
                Ok(ObjectPiece {
                    mtime: 1_700_000_000,
                    data: self.data.slice(request.range.start as usize..end as usize),
                    object_size: self.data.len() as u64,
                })
            }
        }

        let obj_size = 1024 * 1024usize;
        let data = Bytes::from(vec![0x77; obj_size]);
        let calls = Arc::new(AtomicUsize::new(0));
        let (service, addr, server_handle) = spawn_http2_backend_service(
            SlowBackend {
                data: data.clone(),
                delay: Duration::from_millis(250),
                calls: Arc::clone(&calls),
            },
            ByteSize::mib(32),
            ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                admission_timeout: Duration::from_millis(100),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let make_req = || h2_get_req(addr, "h2-cold-nosize", "obj", 0, obj_size - 1, None);

        // Four concurrent cold reads without C0-Object-Size on a 2-page budget with a backend
        // slower than admission_timeout: foyer coalesces the download with zero response bytes
        // held during S3 IO, then all 4 share one exact 1 MiB lease once fetched.
        let (r0, r1, r2, r3) = tokio::join!(
            client.send_request(make_req()),
            client.send_request(make_req()),
            client.send_request(make_req()),
            client.send_request(make_req()),
        );
        let responses = [r0.unwrap(), r1.unwrap(), r2.unwrap(), r3.unwrap()];
        for resp in &responses {
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        wait_for_reserved_bytes(&service, obj_size as u64).await;

        for resp in responses {
            assert_eq!(resp.into_body().collect().await.unwrap().to_bytes(), data);
        }
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_multi_page_stream_does_not_hang_behind_stalled_streams() {
        use http_body_util::BodyExt as _;

        let obj_len = PAGE_SIZE as usize + 1024 * 1024;
        let obj_x = Bytes::from(vec![0x11; obj_len]);
        let obj_y = Bytes::from(vec![0x22; obj_len]);

        // Case 1: budget = 2 * PAGE_SIZE. Once stream B (page 0 of X) and stream Y (2-page)
        // fill the budget, a new 2-page stream X returns 503 cleanly before sending headers.
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("x".to_owned(), obj_x.clone()),
                ("y".to_owned(), obj_y.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                admission_timeout: Duration::from_millis(80),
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
        assert_eq!(service.response_admission.waiting(), 0);

        let stream_x = client.send_request(req("x", obj_len - 1)).await.unwrap();
        assert_eq!(stream_x.status(), StatusCode::SERVICE_UNAVAILABLE);

        drop((stream_b, stream_y));
        wait_for_reserved_bytes(&service, 0).await;
        driver.abort();
        server_handle.shutdown();

        // Case 2: budget = 3 * PAGE_SIZE + 1 MiB. Stream B holds 16 MiB, stream Y holds 16 MiB
        // (StreamBudget) + 1 MiB (prefetched page 1), and stream X takes the final 16 MiB
        // (leaving 0 bytes free globally). Stream X still completes both pages immediately
        // without blocking behind stalled stream Y.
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
        // Wait for stream Y's pipelined page 1 to shrink to its 1 MiB tail before opening X.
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
    async fn http2_disk_cache_hit_reserves_and_releases_response_memory() {
        use http_body_util::BodyExt as _;

        let dir = tempfile::tempdir().unwrap();
        let seg_size = 4 * 1024 * 1024usize;
        let seg_a = Bytes::from(vec![0xaa; seg_size]);
        let (backend, calls) = MapBackend::new([("a".to_owned(), seg_a.clone())]);
        let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
            backends: vec![RegisteredBackend::new("s3", backend)],
            cache: CacheConfig {
                memory_size: ByteSize::mib(32),
                disk_cache: Some(crate::cache::DiskCacheConfig {
                    kind: crate::cache::DiskCacheKind::FileSystem,
                    path: dir.path().to_path_buf(),
                    capacity: Some(ByteSize::mib(256)),
                    iouring: false,
                }),
                metrics_registry: None,
            },
            download_limits: DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_secs(1),
            },
        })
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let make_req = || h2_get_req(addr, "h2-disk", "a", 0, seg_size - 1, None);

        // Populate `a`, then evict it from memory so WriteOnEviction flushes it to disk.
        let initial = client.send_request(make_req()).await.unwrap();
        assert_eq!(initial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            initial.into_body().collect().await.unwrap().to_bytes(),
            seg_a
        );
        wait_for_reserved_bytes(&service, 0).await;
        service.cache.memory().evict_all();
        service.cache.storage().wait().await;
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        // Reading `a` now hits the disk cache without another backend call and reserves 4 MiB
        // until the slow HTTP/2 stream drains.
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
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        // Cold miss with understated C0-Object-Size fails with 409 and leaks 0 reserved bytes.
        assert_eq!(
            client
                .send_request(h2_get_req(addr, "h2-err", "cold", 0, 1023, Some(1024)))
                .await
                .unwrap()
                .status(),
            StatusCode::CONFLICT
        );
        wait_for_reserved_bytes(&service, 0).await;

        // Warm `warm` in memory via HEAD, then saturate the budget with `blocker`.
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

        // Saturated memory-hit 416 and 409 return immediately without leaking reservations.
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
        assert_eq!(service.response_admission.reserved_bytes(), PAGE_SIZE);

        drop(blocker);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http1_and_exact_reads_reserve_and_release_response_memory() {
        use http_body_util::BodyExt as _;

        let data = Bytes::from(vec![0x66; 4 * 1024 * 1024]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [("obj".to_owned(), data.clone())],
            ByteSize::mib(32),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_secs(1),
            },
        )
        .await;

        // C0-Exact over HTTP/2 reserves only the exact range length.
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

        // HTTP/1.1 GET reserves and releases cleanly when drained.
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
    async fn http2_coalesced_full_page_readers_share_single_exact_lease_at_zero_headroom() {
        use http_body_util::BodyExt as _;

        let blocker_data = Bytes::from(vec![0x11; PAGE_SIZE as usize]);
        let shared_page = Bytes::from(vec![0x22; PAGE_SIZE as usize]);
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
                admission_timeout: Duration::from_millis(120),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let full_end = PAGE_SIZE as usize - 1;
        let blocker = client
            .send_request(h2_get_req(addr, "h2-race", "blocker", 0, full_end, None))
            .await
            .unwrap();
        assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        let mut f_client = client.clone();
        let r0_fut = client.send_request(h2_get_req(addr, "h2-race", "shared", 0, full_end, None));
        let (r0, (r1, r2, r3)) = tokio::join!(r0_fut, async {
            entered.notified().await;
            let f1 =
                f_client.send_request(h2_get_req(addr, "h2-race", "shared", 0, full_end, None));
            let f2 =
                f_client.send_request(h2_get_req(addr, "h2-race", "shared", 0, full_end, None));
            let f3 =
                f_client.send_request(h2_get_req(addr, "h2-race", "shared", 0, full_end, None));
            let (r1, r2, r3, ()) = tokio::join!(f1, f2, f3, async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                release.notify_one();
            });
            (r1, r2, r3)
        });

        let responses = [r0.unwrap(), r1.unwrap(), r2.unwrap(), r3.unwrap()];
        for resp in &responses {
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        }
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;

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
    async fn http2_small_cross_page_read_reserves_bounded_slice() {
        use http_body_util::BodyExt as _;

        let total_len = 2 * PAGE_SIZE as usize;
        let data = Bytes::from(
            (0..total_len)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let cross_start = PAGE_SIZE as usize - 10;
        let cross_end = PAGE_SIZE as usize + 10;
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                (
                    "blocker".to_owned(),
                    Bytes::from(vec![0xaa; PAGE_SIZE as usize]),
                ),
                ("obj".to_owned(), data.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE + 1024,
                admission_timeout: Duration::from_millis(80),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let blocker = client
            .send_request(h2_get_req(
                addr,
                "h2-cross-page",
                "blocker",
                0,
                PAGE_SIZE as usize - 1,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        let cross = client
            .send_request(h2_get_req(
                addr,
                "h2-cross-page",
                "obj",
                cross_start,
                cross_end - 1,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(cross.status(), StatusCode::PARTIAL_CONTENT);
        assert!(service.response_admission.reserved_bytes() <= PAGE_SIZE + 40);
        assert_eq!(
            cross.into_body().collect().await.unwrap().to_bytes(),
            data.slice(cross_start..cross_end)
        );

        drop(blocker);
        wait_for_reserved_bytes(&service, 0).await;
        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_cancelled_leader_hands_off_to_follower_without_leak() {
        use http_body_util::BodyExt as _;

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
            },
        )
        .await;
        let (mut client_leader, driver_leader) =
            connect_http2_client(addr, 16 * 1024, 65_535).await;
        let (mut client_follower, driver_follower) =
            connect_http2_client(addr, 16 * 1024, 65_535).await;

        let leader_req = h2_get_req(addr, "h2-cancel", "obj", 0, seg_size - 1, Some(seg_size));
        let leader_task = tokio::spawn(async move { client_leader.send_request(leader_req).await });
        entered.notified().await;
        assert_eq!(service.response_admission.reserved_bytes(), 0);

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
        use http_body_util::BodyExt as _;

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
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;
        let mut f_client = client.clone();

        // Order A: leader sends understated C0-Object-Size (409), follower sends none (206).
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

        // Order B: leader sends valid C0-Object-Size (206), follower sends wrong size (409).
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

    fn entry_request_metric(kind: &str, typ: &str) -> u64 {
        let snapshot = metrics::gather(&[]).unwrap();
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

    #[tokio::test]
    async fn http2_pre_download_gate_rejects_after_download_admission_wait_when_saturated() {
        let full_page = Bytes::from(vec![0x5a; PAGE_SIZE as usize]);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = GatedMapBackend {
            objects: [
                ("resp-blocker".to_owned(), full_page.clone()),
                ("dl-blocker".to_owned(), full_page.clone()),
                ("queued-get".to_owned(), full_page.clone()),
                ("head-ok".to_owned(), full_page),
            ]
            .into_iter()
            .collect(),
            gate_key: Some("dl-blocker".to_owned()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        };
        let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
            backends: vec![RegisteredBackend::new("s3", backend)],
            cache: CacheConfig {
                memory_size: ByteSize::mib(64),
                disk_cache: None,
                metrics_registry: None,
            },
            download_limits: DownloadLimits {
                max_inflight_bytes: PAGE_SIZE,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_millis(80),
            },
        })
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let end = PAGE_SIZE as usize - 1;
        let head = |key| h2_req(http::Method::HEAD, addr, "h2-pregate", key, 0, end, None);
        let get = |key| h2_get_req(addr, "h2-pregate", key, 0, end, None);

        assert_eq!(
            client
                .send_request(head("resp-blocker"))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let (mut c2, mut c3) = (client.clone(), client.clone());
        let dl_blocker = client.send_request(head("dl-blocker"));
        let (dl_resp, (queued_resp, resp_blocker)) = tokio::join!(dl_blocker, async {
            entered.notified().await;
            let active_metrics = service.metrics_text().unwrap();
            let active_text = std::str::from_utf8(&active_metrics).unwrap();
            assert!(
                active_text.contains(&format!("cachey_download_memory_bytes {PAGE_SIZE}\n")),
                "{active_text}"
            );
            assert!(
                active_text.contains(&format!("cachey_download_memory_limit_bytes {PAGE_SIZE}\n")),
                "{active_text}"
            );
            let queued = c2.send_request(get("queued-get"));
            tokio::join!(queued, async {
                wait_for_entry_access("h2-pregate", 3).await;
                tokio::time::sleep(Duration::from_millis(15)).await;
                let rb = c3.send_request(get("resp-blocker")).await.unwrap();
                assert_eq!(rb.status(), StatusCode::PARTIAL_CONTENT);
                wait_for_reserved_bytes(&service, PAGE_SIZE).await;
                release.notify_one();
                rb
            })
        });

        assert_eq!(dl_resp.unwrap().status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            queued_resp.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            client.send_request(head("head-ok")).await.unwrap().status(),
            StatusCode::PARTIAL_CONTENT
        );
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(entry_request_metric("h2-pregate", "access"), 5);
        assert_eq!(entry_request_metric("h2-pregate", "download"), 3);
        let snapshot = service.metrics_text().unwrap();
        let text = std::str::from_utf8(&snapshot).unwrap();
        assert!(text.contains("cachey_download_memory_bytes 0\n"), "{text}");
        assert!(
            text.contains(
                "cachey_fetch_requests_total{kind=\"h2-pregate\",method=\"GET\",status=\"failed:init:response_overloaded\"} 1\n"
            ),
            "{text}"
        );

        drop(resp_blocker);
        wait_for_reserved_bytes(&service, 0).await;
        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_coalesced_head_survives_gated_leader_response_overload() {
        let full_page = Bytes::from(vec![0x6c; PAGE_SIZE as usize]);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = GatedMapBackend {
            objects: [
                ("resp-blocker".to_owned(), full_page.clone()),
                ("dl-blocker".to_owned(), full_page.clone()),
                ("shared".to_owned(), full_page),
            ]
            .into_iter()
            .collect(),
            gate_key: Some("dl-blocker".to_owned()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        };
        let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
            backends: vec![RegisteredBackend::new("s3", backend)],
            cache: CacheConfig {
                memory_size: ByteSize::mib(64),
                disk_cache: None,
                metrics_registry: None,
            },
            download_limits: DownloadLimits {
                max_inflight_bytes: PAGE_SIZE,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_millis(80),
            },
        })
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let kind = "h2-head-survives";
        let end = PAGE_SIZE as usize - 1;
        let head = |key| h2_req(http::Method::HEAD, addr, kind, key, 0, end, None);
        let get = |key| h2_get_req(addr, kind, key, 0, end, None);

        assert_eq!(
            client
                .send_request(head("resp-blocker"))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );

        let (mut c_get, mut c_head, mut c_block) = (client.clone(), client.clone(), client.clone());
        let dl_blocker = client.send_request(head("dl-blocker"));
        let (dl_resp, (get_resp, (head_resp, resp_blocker))) = tokio::join!(dl_blocker, async {
            entered.notified().await;
            let gated_get = c_get.send_request(get("shared"));
            tokio::join!(gated_get, async {
                wait_for_entry_access(kind, 3).await;
                let coalesced_head = c_head.send_request(head("shared"));
                tokio::join!(coalesced_head, async {
                    wait_for_entry_access(kind, 4).await;
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    let rb = c_block.send_request(get("resp-blocker")).await.unwrap();
                    assert_eq!(rb.status(), StatusCode::PARTIAL_CONTENT);
                    wait_for_reserved_bytes(&service, PAGE_SIZE).await;
                    release.notify_one();
                    rb
                })
            })
        });

        assert_eq!(dl_resp.unwrap().status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(get_resp.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(head_resp.unwrap().status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(calls.load(Ordering::Relaxed), 3);

        drop(resp_blocker);
        wait_for_reserved_bytes(&service, 0).await;
        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_coalesced_multi_page_survives_gated_leader_response_overload() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x3d; PAGE_SIZE as usize]);
        let two_pages = Bytes::from(
            (0..2 * PAGE_SIZE as usize)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let backend = GatedMapBackend {
            objects: [
                ("dl-blocker".to_owned(), full_page),
                ("multi".to_owned(), two_pages.clone()),
            ]
            .into_iter()
            .collect(),
            gate_key: Some("dl-blocker".to_owned()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        };
        let (service, addr, server_handle) = spawn_http2_service_with_config(ServiceConfig {
            backends: vec![RegisteredBackend::new("s3", backend)],
            cache: CacheConfig {
                memory_size: ByteSize::mib(64),
                disk_cache: None,
                metrics_registry: None,
            },
            download_limits: DownloadLimits {
                max_inflight_bytes: PAGE_SIZE,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            response_limits: ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                admission_timeout: Duration::from_millis(80),
            },
        })
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-multi-survives";
        let p0_end = PAGE_SIZE as usize - 1;
        let p1_start = PAGE_SIZE as usize;
        let p1_end = 2 * PAGE_SIZE as usize - 1;

        // Warm page 0 of `multi` so the multi-page stream emits 206 immediately and joins page 1.
        assert_eq!(
            client
                .send_request(h2_req(
                    http::Method::HEAD,
                    addr,
                    kind,
                    "multi",
                    0,
                    p0_end,
                    None
                ))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );

        let (mut c_single, mut c_multi) = (client.clone(), client.clone());
        let dl_blocker = client.send_request(h2_req(
            http::Method::HEAD,
            addr,
            kind,
            "dl-blocker",
            0,
            p0_end,
            None,
        ));
        let (dl_resp, (single_resp, multi_resp)) = tokio::join!(dl_blocker, async {
            entered.notified().await;
            let gated_p1 =
                c_single.send_request(h2_get_req(addr, kind, "multi", p1_start, p1_end, None));
            tokio::join!(gated_p1, async {
                wait_for_entry_access(kind, 3).await;
                // Multi-page stream reserves 1 page for StreamBudget and 1 page for page 1's
                // prefetch, saturating the 2-page budget while page 1 coalesces behind gated_p1.
                let multi = c_multi
                    .send_request(h2_get_req(addr, kind, "multi", 0, p1_end, None))
                    .await
                    .unwrap();
                assert_eq!(multi.status(), StatusCode::PARTIAL_CONTENT);
                wait_for_reserved_bytes(&service, 2 * PAGE_SIZE).await;
                wait_for_entry_access(kind, 5).await;
                release.notify_one();
                multi
            })
        });

        assert_eq!(dl_resp.unwrap().status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            single_resp.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let collected = multi_resp.into_body().collect().await.unwrap();
        assert!(collected.trailers().is_some());
        assert_eq!(collected.to_bytes(), two_pages);
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_evicted_while_waiting_refetches_and_releases_response_memory() {
        use http_body_util::BodyExt as _;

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
        let waiting_get =
            c2.send_request(h2_get_req(addr, kind, "target", 0, target_size - 1, None));
        let (resp, ()) = tokio::join!(waiting_get, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() == 0 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            service.cache.memory().evict_all();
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

    #[derive(Debug)]
    struct FallbackGateBackend {
        data: Bytes,
        entered_bad: Arc<tokio::sync::Notify>,
        release_bad: Arc<tokio::sync::Notify>,
        good_calls: Arc<AtomicUsize>,
    }

    impl Backend for FallbackGateBackend {
        type Config = ();
        type Replica = String;

        fn resolve_replica(&self, replica: &ReplicaName) -> Option<String> {
            Some(replica.to_string())
        }

        async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
            if &**request.object == "target" && request.replica == "bad" {
                self.entered_bad.notify_one();
                self.release_bad.notified().await;
                return Err(DownloadError::Unknown("primary failed".to_owned()));
            }
            if &**request.object == "target" && request.replica == "good" {
                self.good_calls.fetch_add(1, Ordering::Relaxed);
            }
            let end = request.range.end.min(self.data.len() as u64);
            Ok(ObjectPiece {
                mtime: 1_700_000_000,
                data: self.data.slice(request.range.start as usize..end as usize),
                object_size: self.data.len() as u64,
            })
        }
    }

    #[tokio::test]
    async fn http2_response_gate_does_not_suppress_fallback_after_primary_starts() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x5c; PAGE_SIZE as usize]);
        let entered_bad = Arc::new(tokio::sync::Notify::new());
        let release_bad = Arc::new(tokio::sync::Notify::new());
        let good_calls = Arc::new(AtomicUsize::new(0));
        let (service, addr, server_handle) = spawn_http2_backend_service(
            FallbackGateBackend {
                data: full_page.clone(),
                entered_bad: Arc::clone(&entered_bad),
                release_bad: Arc::clone(&release_bad),
                good_calls: Arc::clone(&good_calls),
            },
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_secs(2),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 65_535).await;

        let kind = "h2-fallback-gate";
        let end = PAGE_SIZE as usize - 1;
        let target_req = |method: http::Method| {
            http::Request::builder()
                .method(method)
                .uri(format!("http://{addr}/fetch/{kind}/target"))
                .version(http::Version::HTTP_2)
                .header(http::header::RANGE, format!("bytes=0-{end}"))
                .header("c0-replica", "bad")
                .header("c0-replica", "good")
                .body(http_body_util::Empty::new())
                .unwrap()
        };

        assert_eq!(
            client
                .send_request(h2_req(
                    http::Method::HEAD,
                    addr,
                    kind,
                    "blocker",
                    0,
                    end,
                    None
                ))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );

        let (mut c_head, mut c_block) = (client.clone(), client.clone());
        let get_fut = client.send_request(target_req(http::Method::GET));
        let (get_resp, head_resp) = tokio::join!(get_fut, async {
            entered_bad.notified().await;
            let head_fut = c_head.send_request(target_req(http::Method::HEAD));
            let (head_resp, blocker) = tokio::join!(head_fut, async {
                wait_for_entry_access(kind, 3).await;
                let blocker = c_block
                    .send_request(h2_get_req(addr, kind, "blocker", 0, end, None))
                    .await
                    .unwrap();
                assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
                wait_for_reserved_bytes(&service, PAGE_SIZE).await;
                release_bad.notify_one();
                blocker
            });
            let head_resp = head_resp.unwrap();
            assert_eq!(head_resp.status(), StatusCode::PARTIAL_CONTENT);
            drop(blocker);
            head_resp
        });

        assert_eq!(head_resp.status(), StatusCode::PARTIAL_CONTENT);
        let get_resp = get_resp.unwrap();
        assert_eq!(get_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            get_resp.into_body().collect().await.unwrap().to_bytes(),
            full_page
        );
        assert_eq!(good_calls.load(Ordering::Relaxed), 1);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_queued_waiters_wake_when_sibling_attaches_shared_lease() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x6e; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("b0".to_owned(), full_page.clone()),
                ("b1".to_owned(), full_page.clone()),
                ("hot".to_owned(), full_page.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                admission_timeout: Duration::from_secs(2),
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

        let waits_metric = || -> u64 {
            let snapshot = service.metrics_text().unwrap();
            let text = std::str::from_utf8(&snapshot).unwrap();
            text.lines()
                .find_map(|line| line.strip_prefix("cachey_response_memory_waits_total "))
                .unwrap()
                .parse()
                .unwrap()
        };
        let waits_before = waits_metric();

        // Three concurrent readers of the same hot entry (3 * 16 MiB > 32 MiB wait-queue cap)
        // share a single global queue slot; releasing one page wakes all three on the same lease.
        let (mut c1, mut c2, mut c3) = (client.clone(), client.clone(), client.clone());
        let h1_fut = c1.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let h2_fut = c2.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let h3_fut = c3.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let (h1, h2, h3, ()) = tokio::join!(h1_fut, h2_fut, h3_fut, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() < 3 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(service.response_admission.waiting(), 3);
            drop(b0);
        });

        let h1 = h1.unwrap();
        let h2 = h2.unwrap();
        let h3 = h3.unwrap();
        assert_eq!(h1.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(h2.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(h3.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(service.response_admission.waiting(), 0);
        assert_eq!(service.response_admission.reserved_bytes(), 2 * PAGE_SIZE);
        assert!(waits_metric() >= waits_before + 3);

        for resp in [h1, h2, h3] {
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
    async fn http2_queued_follower_takes_over_when_slot_leader_cancels() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x71; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("blocker".to_owned(), full_page.clone()),
                ("hot".to_owned(), full_page.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_secs(2),
            },
        )
        .await;
        let (mut client_main, driver_main) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;
        let (mut client_leader, driver_leader) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;
        let (mut client_follower, driver_follower) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-slot-handoff";
        let end = PAGE_SIZE as usize - 1;
        assert_eq!(
            client_main
                .send_request(h2_req(http::Method::HEAD, addr, kind, "hot", 0, end, None))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );
        let blocker = client_main
            .send_request(h2_get_req(addr, kind, "blocker", 0, end, None))
            .await
            .unwrap();
        assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        let leader_req = h2_get_req(addr, kind, "hot", 0, end, None);
        let leader_task = tokio::spawn(async move { client_leader.send_request(leader_req).await });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.response_admission.waiting() == 0 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let follower_fut =
            client_follower.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let (follower_resp, ()) = tokio::join!(follower_fut, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() < 2 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            leader_task.abort();
            driver_leader.abort();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() != 1 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(blocker);
        });

        let follower_resp = follower_resp.unwrap();
        assert_eq!(follower_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            follower_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes(),
            full_page
        );
        wait_for_reserved_bytes(&service, 0).await;

        driver_follower.abort();
        driver_main.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_small_reads_not_blocked_by_queued_large_waiter() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x81; PAGE_SIZE as usize]);
        let small_data = Bytes::from(vec![0x82; 64 * 1024]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("blocker".to_owned(), full_page.clone()),
                ("large-wait".to_owned(), full_page.clone()),
                ("small-warm".to_owned(), small_data.clone()),
                ("small-cold".to_owned(), small_data.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE + 8 * 1024 * 1024,
                admission_timeout: Duration::from_secs(2),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-no-hol";
        let page_end = PAGE_SIZE as usize - 1;
        let small_end = small_data.len() - 1;
        for (key, end) in [("large-wait", page_end), ("small-warm", small_end)] {
            assert_eq!(
                client
                    .send_request(h2_req(http::Method::HEAD, addr, kind, key, 0, end, None))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::PARTIAL_CONTENT
            );
        }

        // Hold 16 MiB of the 24 MiB budget (8 MiB free), then queue a 16 MiB reader.
        let blocker = client
            .send_request(h2_get_req(addr, kind, "blocker", 0, page_end, None))
            .await
            .unwrap();
        assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        let (mut c_large, mut c_small) = (client.clone(), client.clone());
        let large_fut =
            c_large.send_request(h2_get_req(addr, kind, "large-wait", 0, page_end, None));
        let (large_resp, ()) = tokio::join!(large_fut, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() == 0 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Both warm and cold 64 KiB reads must succeed immediately in the remaining 8 MiB
            // without HoL blocking behind the queued 16 MiB reader.
            for key in ["small-warm", "small-cold"] {
                let resp = c_small
                    .send_request(h2_get_req(
                        addr,
                        kind,
                        key,
                        0,
                        small_end,
                        Some(small_data.len()),
                    ))
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
                assert_eq!(
                    resp.into_body().collect().await.unwrap().to_bytes(),
                    small_data
                );
            }
            drop(blocker);
        });

        let large_resp = large_resp.unwrap();
        assert_eq!(large_resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            large_resp.into_body().collect().await.unwrap().to_bytes(),
            full_page
        );
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_small_cross_page_slice_copies_instead_of_pinning_existing_page_lease() {
        use http_body_util::BodyExt as _;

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

        // With page 0 already leased (16 MiB), a 2 KiB cross-page read must copy its 1 KiB
        // page-0 slice under its own 2 KiB StreamBudget instead of pinning page 0's 16 MiB lease.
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

    #[derive(Debug)]
    struct Page1GatedBackend {
        objects: std::collections::HashMap<String, Bytes>,
        release_p1: Arc<tokio::sync::Notify>,
        p1_released: Arc<AtomicBool>,
        p1_calls: Arc<AtomicUsize>,
    }

    impl Backend for Page1GatedBackend {
        type Config = ();
        type Replica = ();

        fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
            Some(())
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
            Ok(ObjectPiece {
                mtime: 1_700_000_000,
                data: data.slice(request.range.start as usize..end as usize),
                object_size: data.len() as u64,
            })
        }
    }

    #[tokio::test]
    async fn http2_stalled_small_cross_page_reads_bound_prefetched_backing_pages() {
        use http_body_util::BodyExt as _;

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

        // Wait for the single page-1 prefetch that fits in the 2-page budget to enter the backend;
        // the other four streams must stay parked on their local slot without starting page 1.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while p1_calls.load(Ordering::Relaxed) < 1 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(p1_calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            service.response_admission.reserved_bytes(),
            PAGE_SIZE + 5 * 4
        );

        // Once the prefetched page completes and copies its 2-byte slice, its 16 MiB backing
        // reservation shrinks down to the 2-byte copied slice.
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
    async fn http2_evicted_waiter_handoff_preserves_single_queue_slot_for_followers() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x93; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("blocker".to_owned(), full_page.clone()),
                ("hot".to_owned(), full_page.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE,
                admission_timeout: Duration::from_secs(2),
            },
        )
        .await;
        let (mut client_main, driver_main) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;
        let (mut client_leader, driver_leader) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;
        let (client_followers, driver_followers) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-evict-handoff";
        let end = PAGE_SIZE as usize - 1;
        assert_eq!(
            client_main
                .send_request(h2_req(http::Method::HEAD, addr, kind, "hot", 0, end, None))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );
        let blocker = client_main
            .send_request(h2_get_req(addr, kind, "blocker", 0, end, None))
            .await
            .unwrap();
        assert_eq!(blocker.status(), StatusCode::PARTIAL_CONTENT);
        wait_for_reserved_bytes(&service, PAGE_SIZE).await;

        let leader_req = h2_get_req(addr, kind, "hot", 0, end, None);
        let leader_task = tokio::spawn(async move { client_leader.send_request(leader_req).await });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while service.response_admission.waiting() < 1 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let (mut f1, mut f2, mut f3) = (
            client_followers.clone(),
            client_followers.clone(),
            client_followers,
        );
        let r1 = f1.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let r2 = f2.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let r3 = f3.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let (r1, r2, r3, ()) = tokio::join!(r1, r2, r3, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() < 4 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Evict `hot`, then cancel the leader: all 3 followers must preserve shared election
            // on the 1-page wait-queue budget without returning 503.
            service.cache.memory().evict_all();
            leader_task.abort();
            driver_leader.abort();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() != 3 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert_eq!(service.response_admission.waiting(), 3);
            drop(blocker);
        });

        for resp in [r1.unwrap(), r2.unwrap(), r3.unwrap()] {
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(
                resp.into_body().collect().await.unwrap().to_bytes(),
                full_page
            );
        }
        wait_for_reserved_bytes(&service, 0).await;

        driver_followers.abort();
        driver_main.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_evicted_stale_lease_preserves_single_queue_slot_for_waiters() {
        use http_body_util::BodyExt as _;

        let full_page = Bytes::from(vec![0x96; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [("hot".to_owned(), full_page.clone())],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: 2 * PAGE_SIZE,
                admission_timeout: Duration::from_secs(2),
            },
        )
        .await;
        let (mut client_main, driver_main) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;
        let (client_waiters, driver_waiters) =
            connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-evict-stale-lease";
        let end = PAGE_SIZE as usize - 1;
        assert_eq!(
            client_main
                .send_request(h2_req(http::Method::HEAD, addr, kind, "hot", 0, end, None))
                .await
                .unwrap()
                .status(),
            StatusCode::PARTIAL_CONTENT
        );
        let hot_key = CacheKey {
            kind: ObjectKind::new(kind).unwrap(),
            object: ObjectKey::new("hot").unwrap(),
            range: 0..PAGE_SIZE,
        };
        let hot_slot = Arc::clone(
            &service
                .cache
                .memory()
                .get(&hot_key)
                .unwrap()
                .value()
                .egress_lease,
        );

        let blocker_permit = service
            .response_admission
            .try_acquire(PAGE_SIZE)
            .expect("blocker permit");
        let stale_permit = service
            .response_admission
            .try_acquire(PAGE_SIZE)
            .expect("stale permit");
        assert_eq!(service.response_admission.reserved_bytes(), 2 * PAGE_SIZE);

        let (mut w1, mut w2, mut w3, mut w4) = (
            client_waiters.clone(),
            client_waiters.clone(),
            client_waiters.clone(),
            client_waiters,
        );
        let r1 = w1.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let r2 = w2.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let r3 = w3.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let r4 = w4.send_request(h2_get_req(addr, kind, "hot", 0, end, None));
        let (r1, r2, r3, r4, ()) = tokio::join!(r1, r2, r3, r4, async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while service.response_admission.waiting() < 4 {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Evict `hot`, then attach a lease to the evicted slot: all 4 woken waiters must
            // ignore the stale lease and stay under one global wait-queue leader instead of
            // overflowing the 2-page waiting_bytes cap.
            service.cache.memory().evict_all();
            let stale_lease = hot_slot.attach(stale_permit, PAGE_SIZE as usize);
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert_eq!(service.response_admission.waiting(), 4);
            drop(stale_lease);
            drop(blocker_permit);
        });

        for resp in [r1.unwrap(), r2.unwrap(), r3.unwrap(), r4.unwrap()] {
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            assert_eq!(
                resp.into_body().collect().await.unwrap().to_bytes(),
                full_page
            );
        }
        wait_for_reserved_bytes(&service, 0).await;

        driver_waiters.abort();
        driver_main.abort();
        server_handle.shutdown();
    }

    #[tokio::test]
    async fn http2_cold_small_slice_with_known_object_size_uses_exact_copy_budget() {
        use http_body_util::BodyExt as _;

        let slice_len = 64 * 1024usize;
        let big_object = Bytes::from(vec![0x94; 2 * PAGE_SIZE as usize]);
        let blocker_data = Bytes::from(vec![0x95; PAGE_SIZE as usize]);
        let (service, addr, server_handle, _) = spawn_http2_map_service(
            [
                ("blocker".to_owned(), blocker_data),
                ("big".to_owned(), big_object.clone()),
            ],
            ByteSize::mib(64),
            ResponseLimits {
                max_inflight_bytes: PAGE_SIZE + slice_len as u64,
                admission_timeout: Duration::from_millis(200),
            },
        )
        .await;
        let (mut client, driver) = connect_http2_client(addr, 16 * 1024, 256 * 1024).await;

        let kind = "h2-known-copy";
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

        // Exactly 64 KiB remain free; with known C0-Object-Size = 32 MiB guaranteeing a detached
        // copy, a cold 64 KiB read must pass the gate and succeed with 206.
        let cold_slice = client
            .send_request(h2_get_req(
                addr,
                kind,
                "big",
                0,
                slice_len - 1,
                Some(big_object.len()),
            ))
            .await
            .unwrap();
        assert_eq!(cold_slice.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            cold_slice.into_body().collect().await.unwrap().to_bytes(),
            big_object.slice(0..slice_len)
        );

        drop(blocker);
        wait_for_reserved_bytes(&service, 0).await;

        driver.abort();
        server_handle.shutdown();
    }
}
