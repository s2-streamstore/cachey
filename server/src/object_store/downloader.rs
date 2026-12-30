use std::{
    ops::Range,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::{
    select,
    time::{Instant, sleep_until},
};
use tracing::warn;

use crate::{
    object_store::{
        ReplicaMetrics,
        admission::{
            AcquireError, CopyPermit, DownloadAdmission, ReplicaAdmission, ReplicaAdmissionMetrics,
            acquire_copy,
        },
        budget::AttemptBudget,
        config::{DownloadLimits, DownloadPolicy, DownloadPolicyOverrides, ReplicaLimits},
        stats::{LatencyModel, Outcome, ProbePermit, ReplicaStats, RequestTimeline},
    },
    service::{MAX_OBJECT_SIZE, PAGE_SIZE, SlidingThroughput},
    types::{Checksum, ObjectKey, Priority, ReplicaList, ReplicaName},
};

mod replicas;
#[cfg(feature = "s3")]
mod s3;
mod timeline;

pub use timeline::HedgePhase;
use timeline::{HedgeTimer, ReplicaDeadline};

#[derive(Debug, Clone, thiserror::Error)]
pub enum DownloadError {
    /// The backend does not recognize a requested replica name. This ends the read.
    #[error("Unknown replica for the selected backend")]
    UnknownReplica,
    #[error("Invalid object state: {0}")]
    InvalidObjectState(String),
    #[error("No such key")]
    NoSuchKey,
    #[error("Invalid range ({requested:?}) for object of size {object_size:?}")]
    RangeNotSatisfied {
        requested: Range<u64>,
        object_size: Option<u64>,
    },
    #[error("Object size {object_size} exceeds maximum supported size {max_object_size}")]
    ObjectTooLarge {
        object_size: u64,
        max_object_size: u64,
    },
    #[error("Invalid object-store response: {0}")]
    InvalidResponse(String),
    #[error("Body streaming: {0}")]
    BodyStreaming(String),
    #[error("Object store overloaded: {0}")]
    Overloaded(String),
    #[error("Download admission did not become available before the deadline")]
    AdmissionTimeout,
    #[error("Download needs {requested_bytes} bytes; admission allows at most {limit_bytes}")]
    AdmissionExhausted {
        requested_bytes: u64,
        limit_bytes: u64,
    },
    #[error("Replica {replica} download timed out after {timeout:?}")]
    Timeout {
        replica: ReplicaName,
        /// Duration before timeout, excluding admission for a timed-out copy, or total elapsed
        /// download time when the download deadline expired before an untried replica could start.
        timeout: Duration,
    },
    /// An observed conflict ends the read immediately, cancelling all outstanding copies.
    #[error("Conflicting object metadata or checksum")]
    Conflict,
    #[error("Unknown error: {0}")]
    Unknown(String),
}

impl DownloadError {
    /// Another copy cannot resolve these failures.
    fn ends_read(&self) -> bool {
        matches!(
            self,
            Self::AdmissionExhausted { .. } | Self::Conflict | Self::UnknownReplica
        )
    }

    /// Global admission is shared across replicas, so global admission failures do not fall back;
    /// per-replica admission timeouts are handled separately as `AcquireError::ReplicaTimeout`.
    fn should_attempt_fallback_replica(&self) -> bool {
        match self {
            Self::AdmissionTimeout
            | Self::AdmissionExhausted { .. }
            | Self::Conflict
            | Self::UnknownReplica => false,
            Self::InvalidObjectState(_)
            | Self::NoSuchKey
            | Self::RangeNotSatisfied { .. }
            | Self::ObjectTooLarge { .. }
            | Self::InvalidResponse(_)
            | Self::BodyStreaming(_)
            | Self::Overloaded(_)
            | Self::Timeout { .. }
            | Self::Unknown(_) => true,
        }
    }

    /// Another copy from the same replica would return the same error.
    fn repeats_within_replica(&self) -> bool {
        match self {
            Self::InvalidObjectState(_)
            | Self::NoSuchKey
            | Self::RangeNotSatisfied { .. }
            | Self::ObjectTooLarge { .. }
            | Self::Conflict
            | Self::UnknownReplica => true,
            Self::InvalidResponse(_)
            | Self::BodyStreaming(_)
            | Self::Overloaded(_)
            | Self::AdmissionTimeout
            | Self::AdmissionExhausted { .. }
            | Self::Timeout { .. }
            | Self::Unknown(_) => false,
        }
    }

    /// The SDK cannot retry body transfer failures. Length mismatches are not retried here.
    fn should_retry_same_replica(&self) -> bool {
        matches!(self, Self::BodyStreaming(_))
    }

    fn health_outcome(&self, expected: Duration, expired_budget: Option<Duration>) -> Outcome {
        match self {
            Self::Overloaded(_) => Outcome::Overload,
            Self::InvalidResponse(_) | Self::BodyStreaming(_) | Self::Unknown(_) => {
                Outcome::Failure
            }
            Self::Timeout { timeout, .. }
                if expired_budget.map_or(*timeout, |budget| (*timeout).max(budget)) >= expected =>
            {
                Outcome::Failure
            }
            _ => Outcome::Neutral,
        }
    }
}

/// Request metadata passed to [`Backend::prepare_request`] once before cache lookup.
#[non_exhaustive]
pub struct PrepareRequest<'a, B: Backend + ?Sized> {
    pub object: &'a ObjectKey,
    /// Full caller-requested byte range (`start < end <= MAX_RANGE_END`), unclipped by
    /// `object_size`. May span multiple cache pages or start at or past `object_size` (those
    /// ranges fail later with `RangeNotSatisfied` if `prepare_request` succeeds).
    pub byterange: &'a Range<u64>,
    /// Expected full object size from `C0-Object-Size`, when provided by the caller.
    pub object_size: Option<u64>,
    /// Expected whole-object checksum from `C0-Checksum`, when provided. Already validated by
    /// Cachey's single-page checksum rules before `prepare_request` runs.
    pub checksum: Option<Checksum>,
    /// Whether `C0-Exact` requested this exact range as a single cache entry.
    pub exact: bool,
    /// Parsed `C0-Config` overrides, or the backend's default settings when omitted.
    pub config: &'a B::Config,
}

impl<'a, B: Backend + ?Sized> PrepareRequest<'a, B> {
    #[must_use]
    pub const fn new(
        object: &'a ObjectKey,
        byterange: &'a Range<u64>,
        config: &'a B::Config,
    ) -> Self {
        Self {
            object,
            byterange,
            object_size: None,
            checksum: None,
            exact: false,
            config,
        }
    }

    #[must_use]
    pub const fn with_object_size(mut self, object_size: Option<u64>) -> Self {
        self.object_size = object_size;
        self
    }

    #[must_use]
    pub const fn with_checksum(mut self, checksum: Option<Checksum>) -> Self {
        self.checksum = checksum;
        self
    }

    #[must_use]
    pub const fn with_exact(mut self, exact: bool) -> Self {
        self.exact = exact;
        self
    }
}

/// A storage client that reads immutable objects from the replica Cachey selects for each attempt.
/// Cachey owns admission, deadlines and hedging. Dropping the future cancels the attempt.
pub trait Backend: std::fmt::Debug + Send + Sync + 'static {
    /// Settings shared by every page and attempt. Without a header, the service reuses the
    /// registration's default settings. Use `()` for a backend without overrides.
    type Config: Default + Send + Sync + 'static;

    /// Per-replica state, such as a client handle. Use `()` if the name alone is sufficient.
    type Replica: Send + Sync + 'static;

    /// Per-request state parsed once before cache lookup and shared across all pages, retries,
    /// and hedges. Use `()` for a backend without request-level preparation.
    ///
    /// Coalesced cache fills reuse the initiating caller's prepared state across all waiters, so
    /// [`Backend::read`] must always read [`ReadRequest::range`] rather than a caller byte range
    /// captured in `Self::Request`.
    type Request: Send + Sync + 'static;

    /// Resolve each distinct name once before cache lookup. Returning `None` rejects the request.
    fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica>;

    /// Parse an explicit `C0-Config` header once before cache lookup. Clients see errors as HTTP
    /// 400.
    fn parse_config(&self, _value: &str) -> Result<Self::Config, &'static str> {
        Err("This backend does not support C0-Config")
    }

    /// Validate and parse request-level inputs once before cache lookup. Clients see errors as
    /// HTTP 400 (`ServiceError::InvalidRequest`). Coalesced cache fills share the initiating
    /// caller's prepared state across concurrent waiters.
    fn prepare_request(
        &self,
        request: PrepareRequest<'_, Self>,
    ) -> Result<Self::Request, &'static str>;

    /// Verify the response before returning the requested bytes, clipped at EOF.
    fn read(
        &self,
        request: ReadRequest<'_, Self>,
    ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send;
}

pub(super) struct IngressTracker<'a> {
    throughput: &'a Mutex<SlidingThroughput>,
    recorded_bytes: AtomicUsize,
}

impl<'a> IngressTracker<'a> {
    pub(super) const fn new(throughput: &'a Mutex<SlidingThroughput>) -> Self {
        Self {
            throughput,
            recorded_bytes: AtomicUsize::new(0),
        }
    }

    fn record(&self, bytes: usize) {
        if bytes > 0 {
            self.recorded_bytes.fetch_add(bytes, Ordering::Relaxed);
            self.throughput.lock().record(bytes);
        }
    }

    fn finish(&self, total_bytes: usize) {
        let remainder = total_bytes.saturating_sub(self.recorded_bytes.load(Ordering::Relaxed));
        self.record(remainder);
    }
}

pub struct ReadRequest<'a, B: Backend + ?Sized> {
    /// The original name used for routing, metrics and `C0-Status`.
    pub replica_name: &'a ReplicaName,
    /// The handle returned by the selected backend for this name.
    pub replica: &'a B::Replica,
    pub object: &'a ObjectKey,
    pub range: &'a Range<u64>,
    /// Expected full object size from `C0-Object-Size`, when provided by the caller.
    pub object_size: Option<u64>,
    /// Expected whole-object checksum from `C0-Checksum`, when provided.
    pub checksum: Option<Checksum>,
    pub deadline: Instant,
    pub config: &'a B::Config,
    /// State returned by [`Backend::prepare_request`] for this read.
    pub prepared: &'a B::Request,
    /// Only an early, latency-triggered hedge. Fallback and rescue copies get normal retries.
    pub is_hedge: bool,
    timeline: &'a RequestTimeline,
    ingress: &'a IngressTracker<'a>,
}

pub(crate) struct ReadAttempt<'a> {
    index: usize,
    replica_name: &'a ReplicaName,
    object: &'a ObjectKey,
    range: &'a Range<u64>,
    object_size: Option<u64>,
    checksum: Option<Checksum>,
    deadline: Instant,
    is_hedge: bool,
    timeline: &'a RequestTimeline,
    ingress: &'a IngressTracker<'a>,
}

impl<'a> ReadAttempt<'a> {
    pub(crate) fn execute<B: Backend>(
        self,
        backend: &'a B,
        config: &'a B::Config,
        replicas: &'a [B::Replica],
        prepared: &'a B::Request,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>> {
        Box::pin(backend.read(ReadRequest {
            replica_name: self.replica_name,
            replica: &replicas[self.index],
            object: self.object,
            range: self.range,
            object_size: self.object_size,
            checksum: self.checksum,
            deadline: self.deadline,
            is_hedge: self.is_hedge,
            config,
            prepared,
            timeline: self.timeline,
            ingress: self.ingress,
        }))
    }
}

impl<B: Backend + ?Sized> ReadRequest<'_, B> {
    /// Streaming backends report the validated response length before reading the body
    /// so Cachey can time a body hedge. Omit this for buffered reads so their full latency
    /// trains the first-byte and request models only.
    pub fn received_headers(&self, body_bytes: u64) {
        self.timeline.receive_headers(body_bytes);
    }

    /// Streaming backends report body bytes as they arrive from object storage so ingress
    /// throughput reflects in-flight transfers, timed-out attempts, and cancelled hedges.
    /// Backends that omit this call have their completed `ObjectPiece::data.len()` recorded
    /// automatically; bytes already reported here are not double-counted.
    pub fn received_bytes(&self, bytes: usize) {
        self.ingress.record(bytes);
    }
}

/// Wraps a [`Backend`], transforming [`DownloadError`] values returned by [`Backend::read`] while
/// preserving its replica resolution, configuration parsing, request preparation, deadline, hedge
/// flag, and latency timeline.
///
/// The mapped error drives Cachey's fallback, replica settling, retry, health, and final error
/// precedence. Errors raised by Cachey outside [`Backend::read`] (such as admission, deadline
/// timeouts, or response length/checksum validation) are not passed to `map_error`.
#[derive(Clone)]
pub struct MapError<B, F> {
    backend: B,
    map_error: F,
}

impl<B, F: Fn(DownloadError) -> DownloadError> MapError<B, F> {
    #[must_use]
    pub const fn new(backend: B, map_error: F) -> Self {
        Self { backend, map_error }
    }
}

impl<B: std::fmt::Debug, F> std::fmt::Debug for MapError<B, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MapError")
            .field("backend", &self.backend)
            .finish_non_exhaustive()
    }
}

impl<B, F> Backend for MapError<B, F>
where
    B: Backend,
    F: Fn(DownloadError) -> DownloadError + Send + Sync + 'static,
{
    type Config = B::Config;
    type Replica = B::Replica;
    type Request = B::Request;

    fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
        self.backend.resolve_replica(name)
    }

    fn parse_config(&self, value: &str) -> Result<Self::Config, &'static str> {
        self.backend.parse_config(value)
    }

    fn prepare_request(
        &self,
        request: PrepareRequest<'_, Self>,
    ) -> Result<Self::Request, &'static str> {
        self.backend.prepare_request(PrepareRequest {
            object: request.object,
            byterange: request.byterange,
            object_size: request.object_size,
            checksum: request.checksum,
            exact: request.exact,
            config: request.config,
        })
    }

    async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
        self.backend
            .read(ReadRequest {
                replica_name: request.replica_name,
                replica: request.replica,
                object: request.object,
                range: request.range,
                object_size: request.object_size,
                checksum: request.checksum,
                deadline: request.deadline,
                config: request.config,
                prepared: request.prepared,
                is_hedge: request.is_hedge,
                timeline: request.timeline,
                ingress: request.ingress,
            })
            .await
            .map_err(&self.map_error)
    }
}

pub(crate) trait PreparedRead: Send + Sync {
    fn read<'a>(
        &'a self,
        attempt: ReadAttempt<'a>,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>>;
}

pub(crate) fn resolve_replicas<B: Backend>(
    backend: &B,
    names: &ReplicaList,
) -> Result<Vec<B::Replica>, DownloadError> {
    let mut replicas = Vec::with_capacity(names.len());
    for name in names.iter() {
        replicas.push(
            backend
                .resolve_replica(name)
                .ok_or(DownloadError::UnknownReplica)?,
        );
    }
    Ok(replicas)
}

struct DirectRead<'a, B: Backend> {
    backend: &'a B,
    config: &'a B::Config,
    replicas: Vec<B::Replica>,
    prepared: &'a B::Request,
}

impl<B: Backend> PreparedRead for DirectRead<'_, B> {
    fn read<'a>(
        &'a self,
        attempt: ReadAttempt<'a>,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>> {
        attempt.execute(self.backend, self.config, &self.replicas, self.prepared)
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ObjectPiece {
    pub mtime: u32,
    /// Cache weight counts the visible bytes. Copy small slices that would otherwise
    /// keep a much larger allocation alive for the lifetime of the entry.
    pub data: Bytes,
    pub object_size: u64,
    /// Whole-object checksum already verified over `data` by the backend.
    ///
    /// Set this only when the backend has actually verified `data` against the checksum (not
    /// merely observed an unverified header). When present with the same algorithm as
    /// `C0-Checksum`, Cachey skips re-hashing `data` while still validating size/range metadata
    /// and rejecting mismatches with [`DownloadError::Conflict`].
    pub verified_checksum: Option<Checksum>,
}

impl ObjectPiece {
    #[must_use]
    pub const fn new(mtime: u32, data: Bytes, object_size: u64) -> Self {
        Self {
            mtime,
            data,
            object_size,
            verified_checksum: None,
        }
    }

    #[must_use]
    pub const fn with_verified_checksum(mut self, checksum: Option<Checksum>) -> Self {
        self.verified_checksum = checksum;
        self
    }
}

#[derive(Debug, Clone)]
pub struct DownloadOutput {
    pub piece: ObjectPiece,
    pub primary_replica_idx: usize,
    pub used_replica_idx: usize,
    /// Time to validated data, including SDK retries, hedging, and replica fallback.
    pub latency: Duration,
    /// Whether an overlapping request was started, including deadline or recovery probes.
    pub hedged: bool,
    /// The early hedge, if one started.
    pub hedge: Option<Hedge>,
}

/// An early hedge: when it fired, where it went, and whether its response was served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hedge {
    pub phase: HedgePhase,
    /// Sent to the primary copy's replica rather than a peer.
    pub same_replica: bool,
    pub won: bool,
}

impl Hedge {
    /// Phase, target, and outcome.
    #[must_use]
    pub fn labels(self) -> [&'static str; 3] {
        [
            match self.phase {
                HedgePhase::FirstByte => "first_byte",
                HedgePhase::Body => "body",
            },
            if self.same_replica { "primary" } else { "peer" },
            if self.won { "won" } else { "lost" },
        ]
    }
}

struct ReplicaOperation<'a> {
    scheduler: &'a DownloadScheduler,
    replica: &'a ReplicaName,
    bytes: u64,
    /// The replica's latency model when the copy was routed.
    model: LatencyModel,
    timeline: &'a RequestTimeline,
    deadline: &'a ReplicaDeadline,
    /// Time allowed for each unmeasured phase.
    unmeasured: Duration,
    has_escape_peers: bool,
    probe: Option<ProbePermit>,
}

impl ReplicaOperation<'_> {
    fn timeout_allowance(&self) -> Duration {
        self.model.timeout_allowance(
            self.bytes,
            self.timeline.announced_body_bytes(),
            self.unmeasured,
        )
    }

    async fn acquire_admission(&self) -> Result<CopyPermit, AcquireError> {
        let deadline = self.deadline.download();
        let allowance = self
            .timeout_allowance()
            .min(self.scheduler.policy.replica_timeout);
        let latest_start = deadline.checked_sub(allowance).unwrap_or_else(Instant::now);
        acquire_copy(
            &self.scheduler.shared.admission,
            self.scheduler.priority,
            self.scheduler.replica_admission.as_deref(),
            self.replica,
            self.bytes,
            latest_start,
            allowance,
            self.model.permit_timing(self.bytes),
            self.has_escape_peers,
        )
        .await
    }

    async fn execute(
        mut self,
        admission: Option<CopyPermit>,
        fetch: impl AsyncFnOnce(Instant) -> Result<(ObjectPiece, Instant), DownloadError>,
    ) -> Result<ObjectPiece, AcquireError> {
        let mut admission = match admission {
            Some(permit) => permit,
            None => self.acquire_admission().await?,
        };
        let now = Instant::now();
        let replica_deadline = self
            .deadline
            .admit(now, self.scheduler.policy.replica_timeout);
        let budget = replica_deadline.saturating_duration_since(now);
        if budget.is_zero() {
            return Err(AcquireError::Download(DownloadError::Timeout {
                replica: self.replica.clone(),
                timeout: budget,
            }));
        }
        admission.activate(self.model.permit_timing(self.bytes));
        let mut observation = self.scheduler.stats.begin(
            self.replica,
            self.probe.take(),
            self.timeline,
            self.bytes,
            self.timeout_allowance(),
        );
        let mut fetch = pin!(fetch(replica_deadline));
        let mut expiry = pin!(sleep_until(replica_deadline));
        let mut announced = false;
        let result = loop {
            select! {
                biased;
                result = &mut fetch => break result,
                () = &mut expiry => {
                    break Err(DownloadError::Timeout {
                        replica: self.replica.clone(),
                        timeout: budget,
                    });
                }
                // The announced length refines how long the copy should take.
                () = self.timeline.headers_received(), if !announced => {
                    announced = true;
                    observation.expect(self.timeout_allowance());
                }
            }
        };
        let error = match result {
            Ok((piece, completed_at)) => {
                admission.mark_completed();
                observation.complete(Outcome::Success {
                    bytes: piece.data.len() as u64,
                    completed_at,
                });
                return Ok(piece);
            }
            Err(error) => error,
        };
        // The backend can observe the shared deadline before the expiry timer is polled,
        // reporting an elapsed time slightly below `budget` because it started after admission.
        let expired =
            matches!(error, DownloadError::Timeout { .. }) && Instant::now() >= replica_deadline;
        let outcome =
            match error.health_outcome(self.timeout_allowance(), expired.then_some(budget)) {
                Outcome::Failure if expired && !self.deadline.report_expiry() => Outcome::Neutral,
                outcome => outcome,
            };
        observation.complete(outcome);
        Err(AcquireError::Download(error))
    }
}

#[derive(Debug)]
pub struct Downloader<B> {
    backend: Arc<B>,
    scheduler: DownloadScheduler,
}

impl<B> Clone for Downloader<B> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            scheduler: self.scheduler.clone(),
        }
    }
}

impl<B: Backend> Downloader<B> {
    pub fn new(
        backend: B,
        mut limits: DownloadLimits,
        throughput: Arc<Mutex<SlidingThroughput>>,
    ) -> eyre::Result<Self> {
        limits.validate()?;
        limits.high_priority_reserve_percent = 0;
        Ok(Self {
            backend: Arc::new(backend),
            scheduler: DownloadResources::new(limits, throughput)?.scheduler(),
        })
    }

    /// Resolves every distinct replica before starting any I/O. An unrecognized name returns
    /// [`DownloadError::UnknownReplica`], even when it only appears as a fallback.
    /// The first verified response wins. A conflict observed before then ends the read.
    ///
    /// A known object size sets how much of the range the read is expected to return, by
    /// which it is admitted and timed. The whole range is still requested, so a wrong size
    /// never shortens the download, but a range starting at or past it fails at once.
    ///
    /// Direct calls do not run [`Backend::parse_config`], [`Backend::prepare_request`], or
    /// whole-object checksum validation; use [`CacheyService`](crate::service::CacheyService) for
    /// HTTP/service validation, or [`Self::download_with_request`] to pass pre-prepared
    /// [`Backend::Request`] state explicitly.
    pub async fn download(
        &self,
        replicas: &ReplicaList,
        object: ObjectKey,
        byterange: &Range<u64>,
        object_size: Option<u64>,
        config: &B::Config,
    ) -> Result<DownloadOutput, DownloadError>
    where
        B: Backend<Request = ()>,
    {
        self.download_with_request(replicas, object, byterange, object_size, config, &())
            .await
    }

    /// Like [`Self::download`], passing pre-prepared [`Backend::Request`] state to every attempt.
    /// Does not invoke [`Backend::prepare_request`]; callers construct `prepared` directly (for
    /// example via [`Backend::prepare_request`] with [`PrepareRequest::new`]).
    pub async fn download_with_request(
        &self,
        replicas: &ReplicaList,
        object: ObjectKey,
        byterange: &Range<u64>,
        object_size: Option<u64>,
        config: &B::Config,
        prepared: &B::Request,
    ) -> Result<DownloadOutput, DownloadError> {
        let read = DirectRead {
            backend: self.backend.as_ref(),
            config,
            replicas: resolve_replicas(self.backend.as_ref(), replicas)?,
            prepared,
        };
        self.scheduler
            .download_prepared(
                DownloadRequest {
                    replicas,
                    object: &object,
                    range: byterange,
                    object_size,
                    checksum: None,
                },
                &read,
            )
            .await
    }

    /// Set the minimum latency margin a non-preferred replica (after the first) must beat the
    /// preferred replica by before routing switches away on latency or admission queue wait.
    ///
    /// Peers after the first replica are penalized by `max(latency / 2, margin)`. Defaults to
    /// [`DEFAULT_REPLICA_LOCALITY_MARGIN`](super::DEFAULT_REPLICA_LOCALITY_MARGIN) (3 ms); set
    /// [`Duration::ZERO`] for pure 1.5× relative preference.
    #[must_use]
    pub fn with_replica_locality_margin(mut self, margin: Duration) -> Self {
        self.scheduler.policy.replica_locality_margin = margin;
        self
    }

    /// Configure optional per-replica concurrency and byte admission limits on this downloader.
    pub fn with_replica_limits(mut self, limits: ReplicaLimits) -> eyre::Result<Self> {
        limits.validate()?;
        let global = Arc::clone(&self.scheduler.shared.admission);
        self.scheduler.replica_admission = limits
            .is_enabled()
            .then(|| ReplicaAdmission::new(limits, Some(global)));
        Ok(self)
    }

    pub fn observe_replica_metrics(&self, f: impl FnMut(&ReplicaName, &ReplicaMetrics)) {
        self.scheduler.observe_replica_metrics(f);
    }

    #[cfg(all(test, feature = "s3"))]
    pub(super) fn new_shared(
        backend: B,
        limits: DownloadLimits,
        throughput: Arc<Mutex<SlidingThroughput>>,
    ) -> eyre::Result<Self> {
        limits.validate()?;
        Ok(Self {
            backend: Arc::new(backend),
            scheduler: DownloadResources::new(limits, throughput)?.scheduler(),
        })
    }

    #[cfg(all(test, feature = "s3"))]
    pub(super) fn with_priority(&self, priority: Priority) -> Self {
        let mut clone = self.clone();
        clone.scheduler.priority = priority;
        clone
    }

    #[cfg(all(test, feature = "s3"))]
    pub(super) fn with_test_limits(mut self, mut limits: DownloadLimits) -> eyre::Result<Self> {
        limits.validate()?;
        limits.high_priority_reserve_percent = 0;
        let replica_locality_margin = self.scheduler.policy.replica_locality_margin;
        let resources = DownloadResources::new(limits, self.scheduler.shared.throughput.clone())?;
        self.scheduler.policy = DownloadPolicy {
            replica_locality_margin,
            ..resources.default_policy
        };
        self.scheduler.attempt_budget = resources.attempt_budget.clone();
        self.scheduler.shared = resources;
        Ok(self)
    }

    #[cfg(all(test, feature = "s3"))]
    pub(super) fn simulation_histograms(&self) -> Vec<(u64, usize)> {
        self.scheduler.stats.simulation_histograms()
    }
}

#[derive(Debug)]
pub(crate) struct DownloadResources {
    default_policy: DownloadPolicy,
    admission: Arc<DownloadAdmission>,
    attempt_budget: AttemptBudget,
    throughput: Arc<Mutex<SlidingThroughput>>,
}

impl DownloadResources {
    pub(crate) fn new(
        limits: DownloadLimits,
        throughput: Arc<Mutex<SlidingThroughput>>,
    ) -> eyre::Result<Arc<Self>> {
        limits.validate()?;
        eyre::ensure!(
            limits.normal_max_requests() >= 1,
            "normal-priority download concurrency ({}) must allow at least 1 request after {}% high-priority reserve",
            limits.normal_max_requests(),
            limits.high_priority_reserve_percent,
        );
        eyre::ensure!(
            limits.normal_max_bytes() > 0,
            "normal-priority download memory must be positive after {}% high-priority reserve",
            limits.high_priority_reserve_percent,
        );
        Ok(Arc::new(Self {
            default_policy: limits.policy(),
            admission: DownloadAdmission::new(limits),
            attempt_budget: AttemptBudget::new(limits.hedge_budget_percent),
            throughput,
        }))
    }

    pub(crate) fn download_memory(&self) -> [(Priority, u64, u64); Priority::COUNT] {
        self.admission.memory_stats()
    }

    /// Each registered client learns its own replica health and latency.
    pub(crate) fn scheduler(self: &Arc<Self>) -> DownloadScheduler {
        DownloadScheduler {
            shared: self.clone(),
            policy: self.default_policy,
            priority: Priority::Normal,
            attempt_budget: self.attempt_budget.clone(),
            replica_admission: None,
            stats: ReplicaStats::default(),
        }
    }

    pub(crate) fn scheduler_with_overrides(
        self: &Arc<Self>,
        overrides: DownloadPolicyOverrides,
        priority: Priority,
    ) -> eyre::Result<DownloadScheduler> {
        let policy = overrides.apply(self.default_policy);
        policy.validate()?;
        let replica_admission = if let Some(limits) = overrides.replica_limits {
            limits.validate()?;
            limits
                .is_enabled()
                .then(|| ReplicaAdmission::new(limits, Some(Arc::clone(&self.admission))))
        } else {
            None
        };
        Ok(DownloadScheduler {
            shared: self.clone(),
            policy,
            priority,
            attempt_budget: self
                .attempt_budget
                .with_hedge_budget(policy.hedge_budget_percent),
            replica_admission,
            stats: ReplicaStats::default(),
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct DownloadRequest<'a> {
    pub(crate) replicas: &'a ReplicaList,
    pub(crate) object: &'a ObjectKey,
    pub(crate) range: &'a Range<u64>,
    pub(crate) object_size: Option<u64>,
    pub(crate) checksum: Option<Checksum>,
}

#[derive(Debug, Clone)]
pub(crate) struct DownloadScheduler {
    shared: Arc<DownloadResources>,
    policy: DownloadPolicy,
    priority: Priority,
    attempt_budget: AttemptBudget,
    replica_admission: Option<Arc<ReplicaAdmission>>,
    stats: ReplicaStats,
}

pub(super) fn validate_checksum_metadata(
    replica: &ReplicaName,
    object: &ObjectKey,
    range: &Range<u64>,
    expected_object_size: Option<u64>,
    actual_object_size: u64,
) -> Result<(), DownloadError> {
    if let Some(expected_size) = expected_object_size
        && actual_object_size != expected_size
    {
        warn!(
            %replica,
            ?object,
            expected_size,
            actual_size = actual_object_size,
            "object size mismatch on checksummed read"
        );
        return Err(DownloadError::Conflict);
    }
    if actual_object_size > PAGE_SIZE {
        return Err(DownloadError::ObjectTooLarge {
            object_size: actual_object_size,
            max_object_size: PAGE_SIZE,
        });
    }
    if range.start != 0 || actual_object_size > range.end {
        return Err(DownloadError::InvalidObjectState(format!(
            "Whole-object checksum verification requires complete object (range {range:?}, object size {actual_object_size})"
        )));
    }
    Ok(())
}

impl DownloadScheduler {
    pub(crate) fn observe_replica_metrics(&self, f: impl FnMut(&ReplicaName, &ReplicaMetrics)) {
        self.stats.export_replica_metrics(f);
    }

    pub(crate) fn replica_limits(&self) -> Option<ReplicaLimits> {
        self.replica_admission
            .as_ref()
            .map(|admission| admission.limits())
    }

    pub(crate) fn observe_replica_admission_metrics(
        &self,
        f: impl FnMut(&ReplicaName, ReplicaAdmissionMetrics),
    ) {
        if let Some(replica_admission) = &self.replica_admission {
            replica_admission.observe_metrics(f);
        }
    }

    pub(crate) async fn download_prepared(
        &self,
        request: DownloadRequest<'_>,
        read: &dyn PreparedRead,
    ) -> Result<DownloadOutput, DownloadError> {
        if let Some(object_size) = request.object_size
            && object_size > MAX_OBJECT_SIZE
        {
            return Err(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size: MAX_OBJECT_SIZE,
            });
        }
        let end = request
            .range
            .end
            .min(request.object_size.unwrap_or(u64::MAX));
        if request.range.start >= end {
            return Err(DownloadError::RangeNotSatisfied {
                requested: request.range.clone(),
                object_size: request.object_size,
            });
        }
        let output = self
            .download_replicas(request, end - request.range.start, read)
            .await?;
        self.attempt_budget.observe_success();
        Ok(output)
    }

    pub(super) fn ingress_tracker(&self) -> IngressTracker<'_> {
        IngressTracker::new(&self.shared.throughput)
    }

    async fn fetch_piece(
        &self,
        read: &dyn PreparedRead,
        attempt: ReadAttempt<'_>,
    ) -> Result<(ObjectPiece, Instant), DownloadError> {
        let ReadAttempt {
            replica_name,
            object,
            range,
            object_size: expected_object_size,
            checksum,
            timeline,
            ingress,
            ..
        } = attempt;
        timeline.start();
        let piece = read.read(attempt).await?;
        ingress.finish(piece.data.len());
        if piece.object_size > MAX_OBJECT_SIZE {
            return Err(DownloadError::ObjectTooLarge {
                object_size: piece.object_size,
                max_object_size: MAX_OBJECT_SIZE,
            });
        }
        let end = range.end.min(piece.object_size);
        let bytes = piece.data.len() as u64;
        if range.start >= end || bytes != end - range.start {
            return Err(DownloadError::InvalidResponse(
                "Replica returned an invalid range length".into(),
            ));
        }
        if let Some(announced) = timeline.announced_body_bytes()
            && announced != bytes
        {
            return Err(DownloadError::InvalidResponse(format!(
                "Replica announced {announced} bytes but returned {bytes}"
            )));
        }
        if let Some(expected) = checksum {
            validate_checksum_metadata(
                replica_name,
                object,
                range,
                expected_object_size,
                piece.object_size,
            )?;
            crate::types::ensure_supported_checksum(expected)
                .map_err(|msg| DownloadError::InvalidObjectState(msg.to_owned()))?;
            let actual = match piece.verified_checksum {
                Some(verified)
                    if std::mem::discriminant(&verified) == std::mem::discriminant(&expected) =>
                {
                    verified
                }
                _ => crate::types::compute_matching_checksum(expected, &piece.data)
                    .map_err(|msg| DownloadError::InvalidObjectState(msg.to_owned()))?,
            };
            if actual != expected {
                warn!(
                    %replica_name,
                    ?object,
                    %expected,
                    %actual,
                    "object checksum mismatch"
                );
                return Err(DownloadError::Conflict);
            }
        }
        let completed_at = Instant::now();
        Ok((piece, completed_at))
    }
}

#[cfg(all(test, feature = "s3"))]
mod tests {
    use std::{
        collections::{HashMap, VecDeque},
        io,
        mem::discriminant,
        ops::Range,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use aws_sdk_s3::{
        config::{Credentials, Region, retry::RetryConfig},
        operation::get_object::GetObjectOutput,
        primitives::{ByteStream, SdkBody},
    };
    use aws_smithy_runtime_api::client::{
        http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
        orchestrator::{HttpRequest, HttpResponse},
        result::ConnectorError,
    };
    use bytes::Bytes;
    use bytesize::MIB;
    use futures::{StreamExt, stream};
    use http_body::Frame;
    use http_body_util::StreamBody;
    use parking_lot::Mutex;
    use rstest::rstest;
    use tokio::time::{advance, sleep, timeout};

    use super::{
        Backend, DownloadError, DownloadLimits, DownloadOutput, DownloadRequest, Downloader, Hedge,
        HedgePhase, ReplicaDeadline, ReplicaMetrics, RequestTimeline,
        s3::{ResponseTarget, map_get_object_error, read_response},
    };
    use crate::{
        object_store::{
            ReplicaLimits, S3RequestConfig,
            admission::MIN_WAIT,
            stats::{LatencyModel, Outcome, Sample},
        },
        service::{MAX_OBJECT_SIZE, PAGE_SIZE, SlidingThroughput},
        types::{Checksum, ObjectKey, Priority, ReplicaList, ReplicaName},
    };

    type S3Downloader = Downloader<aws_sdk_s3::Client>;

    impl<B> Downloader<B> {
        fn admission(&self) -> &Arc<super::DownloadAdmission> {
            &self.scheduler.shared.admission
        }

        fn budget(&self) -> &super::AttemptBudget {
            &self.scheduler.attempt_budget
        }
    }

    // Each response specifies its bucket, header delay, body delay, and body failure.
    type ResponseStep = (&'static str, u64, u64, bool);

    #[derive(Debug)]
    struct ScriptedConnector {
        responses: Mutex<VecDeque<ResponseStep>>,
        state: Arc<ScriptState>,
    }

    struct ActiveRequest(Arc<ScriptState>);

    impl Drop for ActiveRequest {
        fn drop(&mut self) {
            self.0.active.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[derive(Debug, Default)]
    struct ScriptState {
        requests: AtomicUsize,
        active: AtomicUsize,
        service_errors: Mutex<HashMap<usize, u16>>,
        /// Replaces the default error body, whose code follows the status.
        service_error_bodies: Mutex<HashMap<usize, &'static str>>,
        range_error_sizes: Mutex<HashMap<usize, u64>>,
    }

    impl HttpConnector for ScriptedConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let request_idx = self.state.requests.fetch_add(1, Ordering::SeqCst);
            self.state.active.fetch_add(1, Ordering::SeqCst);
            let active = ActiveRequest(self.state.clone());
            let service_error = self.state.service_errors.lock().get(&request_idx).copied();
            let service_error_body = self
                .state
                .service_error_bodies
                .lock()
                .get(&request_idx)
                .copied();
            let object_size = self
                .state
                .range_error_sizes
                .lock()
                .get(&request_idx)
                .copied();
            let (bucket, headers_ms, body_ms, fail_body) = self
                .responses
                .lock()
                .pop_front()
                .expect("unexpected object-store request");
            assert!(
                request.uri().contains(&format!("/{bucket}/")),
                "{}",
                request.uri()
            );
            HttpConnectorFuture::new(async move {
                sleep(Duration::from_millis(headers_ms)).await;
                if let Some(status) = service_error {
                    let code = match status {
                        404 => "NoSuchKey",
                        416 => "InvalidRange",
                        _ => "SlowDown",
                    };
                    let body = service_error_body.map_or_else(
                        || format!("<Error><Code>{code}</Code></Error>"),
                        str::to_owned,
                    );
                    let mut response =
                        HttpResponse::new(status.try_into().unwrap(), SdkBody::from(body));
                    if let Some(object_size) = object_size {
                        response
                            .headers_mut()
                            .insert("content-range", format!("bytes */{object_size}"));
                    }
                    return Ok(response);
                }
                let body = StreamBody::new(futures::stream::once(async move {
                    let _active = active;
                    sleep(Duration::from_millis(body_ms)).await;
                    if fail_body {
                        Err(io::Error::other("scripted body failure"))
                    } else {
                        Ok(Frame::data(Bytes::from_static(b"data")))
                    }
                }));
                let mut response =
                    HttpResponse::new(206.try_into().unwrap(), SdkBody::from_body_1_x(body));
                response
                    .headers_mut()
                    .insert("content-range", "bytes 0-3/4");
                response.headers_mut().insert("content-length", "4");
                Ok(response)
            })
        }
    }

    fn downloader(responses: impl IntoIterator<Item = ResponseStep>) -> S3Downloader {
        scripted_downloader(responses).0
    }

    fn s3_client_with_connector(
        connector: impl HttpConnector + 'static,
        max_attempts: u32,
    ) -> aws_sdk_s3::Client {
        let connector = SharedHttpConnector::new(connector);
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .region(Region::new("us-east-1"))
            .endpoint_url("http://s3.test")
            .force_path_style(true)
            .retry_config(
                RetryConfig::standard()
                    .with_max_attempts(max_attempts)
                    .with_initial_backoff(Duration::from_millis(1)),
            )
            .retry_partition(crate::object_store::isolated_retry_partition())
            .http_client(http_client_fn(move |_, _| connector.clone()))
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    fn downloader_with_connector(connector: impl HttpConnector + 'static) -> S3Downloader {
        Downloader::new(
            s3_client_with_connector(connector, 1),
            DownloadLimits::default(),
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap()
    }

    fn scripted_downloader(
        responses: impl IntoIterator<Item = ResponseStep>,
    ) -> (S3Downloader, Arc<ScriptState>) {
        let state = Arc::new(ScriptState::default());
        let downloader = downloader_with_connector(ScriptedConnector {
            responses: Mutex::new(responses.into_iter().collect()),
            state: state.clone(),
        });
        (downloader, state)
    }

    /// Exhaust the retry budget to test errors without a body retry.
    fn spend_retry_budget(downloader: &S3Downloader) {
        while let Some(permit) = downloader.budget().try_retry() {
            permit.start();
        }
    }

    fn spend_hedge_credit(downloader: &S3Downloader, replica: &ReplicaName) {
        drop(downloader.budget().try_hedge(replica).unwrap().start());
    }

    async fn fetch(downloader: &S3Downloader, replicas: &[&str]) -> DownloadOutput {
        fetch_with_config(downloader, replicas, &S3RequestConfig::default())
            .await
            .unwrap()
    }

    async fn fetch_with_config(
        downloader: &Downloader<impl Backend<Config = S3RequestConfig, Request = ()>>,
        replicas: &[&str],
        config: &S3RequestConfig,
    ) -> Result<DownloadOutput, DownloadError> {
        fetch_range(downloader, replicas, 0..4, None, config).await
    }

    async fn fetch_range(
        downloader: &Downloader<impl Backend<Config = S3RequestConfig, Request = ()>>,
        replicas: &[&str],
        range: Range<u64>,
        object_size: Option<u64>,
        config: &S3RequestConfig,
    ) -> Result<DownloadOutput, DownloadError> {
        let replicas =
            ReplicaList::new(replicas.iter().map(|name| ReplicaName::new(*name).unwrap())).unwrap();
        downloader
            .download(
                &replicas,
                ObjectKey::new("object").unwrap(),
                &range,
                object_size,
                config,
            )
            .await
    }

    fn seed(downloader: &S3Downloader, replica: &str, sample: Sample) {
        downloader
            .scheduler
            .stats
            .seed(&ReplicaName::new(replica).unwrap(), sample);
    }

    fn seed_latency(downloader: &Downloader<impl Backend>, replica: &str, millis: u64) {
        downloader
            .scheduler
            .stats
            .seed_latency(&ReplicaName::new(replica).unwrap(), millis);
    }

    fn record_outcome(downloader: &S3Downloader, replica: &str, outcome: Outcome) {
        downloader
            .scheduler
            .stats
            .begin(
                &ReplicaName::new(replica).unwrap(),
                None,
                &RequestTimeline::default(),
                4,
                Duration::ZERO,
            )
            .complete(outcome);
    }

    fn model(downloader: &S3Downloader, replica: &str) -> LatencyModel {
        downloader
            .scheduler
            .stats
            .model(&ReplicaName::new(replica).unwrap())
    }

    /// The uncapped body tail for the 4-byte objects tests read.
    fn object_body_tail(downloader: &S3Downloader, replica: &str) -> Option<Duration> {
        model(downloader, replica).body.tail(4)
    }

    /// The uncapped time to first byte for the 4-byte objects tests read.
    fn object_first_byte_tail(downloader: &S3Downloader, replica: &str) -> Option<Duration> {
        model(downloader, replica).first_byte.tail(4)
    }

    async fn metrics(downloader: &Downloader<impl Backend>, replica: &str) -> ReplicaMetrics {
        advance(Duration::from_secs(1)).await;
        let mut found = None;
        downloader.observe_replica_metrics(|name, metrics| {
            if &**name == replica {
                found = Some(metrics.clone());
            }
        });
        found.expect("replica observation")
    }

    #[tokio::test]
    async fn rejects_mismatched_or_missing_response_ranges() {
        for header in [
            None,
            Some("bytes 1-10/100"),
            Some("bytes 0-4/100"),
            Some("bytes 0-99/100"),
            Some("bytes */50"),
        ] {
            let output = GetObjectOutput::builder()
                .set_content_range(header.map(str::to_owned))
                .build();
            let result = eval_read_response_output(0..10, None, None, output).await;
            assert!(
                matches!(result, Err(DownloadError::InvalidResponse(_))),
                "{header:?}: {result:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejects_short_bodies_and_stops_reading_excess_data() {
        let excess = stream::iter([Ok::<_, io::Error>(Frame::data(Bytes::from_static(
            b"01234567890",
        )))])
        .chain(stream::pending());
        for body in [
            SdkBody::from("short"),
            SdkBody::from_body_1_x(StreamBody::new(excess)),
        ] {
            let output = GetObjectOutput::builder()
                .content_range("bytes 0-9/100")
                .body(ByteStream::new(body))
                .build();
            let result = timeout(
                Duration::from_millis(1),
                eval_read_response_output(0..10, None, None, output),
            )
            .await
            .expect("excess data must be rejected without waiting for the rest of the body");
            assert!(matches!(result, Err(DownloadError::InvalidResponse(_))));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejects_objects_exceeding_max_object_size() {
        let downloader = downloader([]);
        let output = GetObjectOutput::builder()
            .content_range(format!("bytes 0-3/{}", MAX_OBJECT_SIZE + 1))
            .body(ByteStream::new(pending_sdk_body()))
            .build();
        let result = timeout(
            Duration::from_millis(1),
            eval_read_response_output(0..4, None, None, output),
        )
        .await
        .expect("oversized object must be rejected before reading the body");
        assert!(matches!(
            result,
            Err(DownloadError::ObjectTooLarge {
                object_size,
                max_object_size,
            }) if object_size == MAX_OBJECT_SIZE + 1 && max_object_size == MAX_OBJECT_SIZE
        ));

        let at_limit = GetObjectOutput::builder()
            .content_range(format!("bytes 0-3/{MAX_OBJECT_SIZE}"))
            .body(ByteStream::from_static(b"data"))
            .build();
        let piece = eval_read_response_output(0..4, None, None, at_limit)
            .await
            .expect("MAX_OBJECT_SIZE is supported");
        assert_eq!(piece.object_size, MAX_OBJECT_SIZE);

        let result = fetch_range(
            &downloader,
            &["primary"],
            0..4,
            Some(MAX_OBJECT_SIZE + 1),
            &S3RequestConfig::default(),
        )
        .await;
        assert!(matches!(result, Err(DownloadError::ObjectTooLarge { .. })));
    }

    #[rstest]
    #[case::largest_first_fallback_zero(Some(17), Some(0), Some(17))]
    #[case::largest_first_fallback_unknown(Some(17), None, Some(17))]
    #[case::largest_last(Some(0), Some(17), Some(17))]
    #[case::all_unknown(None, None, None)]
    #[tokio::test(start_paused = true)]
    async fn replica_range_errors_retain_size_across_misses(
        #[case] primary_size: Option<u64>,
        #[case] fallback_size: Option<u64>,
        #[case] expected_size: Option<u64>,
    ) {
        let (downloader, script) = scripted_downloader([
            ("primary", 1, 0, false),
            ("peer", 1, 0, false),
            ("fallback", 1, 0, false),
        ]);
        script
            .service_errors
            .lock()
            .extend([(0, 416), (1, 404), (2, 416)]);
        if let Some(size) = primary_size {
            script.range_error_sizes.lock().insert(0, size);
        }
        if let Some(size) = fallback_size {
            script.range_error_sizes.lock().insert(2, size);
        }
        let replicas = ReplicaList::new(
            ["primary", "peer", "fallback"].map(|name| ReplicaName::new(name).unwrap()),
        )
        .unwrap();
        let error = downloader
            .download(
                &replicas,
                ObjectKey::new("object").unwrap(),
                &(32..64),
                None,
                &S3RequestConfig::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                DownloadError::RangeNotSatisfied { ref requested, object_size }
                    if requested == &(32..64) && object_size == expected_size
            ),
            "{error:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
    }

    #[rstest]
    #[case::overload_before_range(
        &[("primary", 1, 0, false), ("peer", 1, 0, false)],
        &[(0, 503), (1, 416)],
        false,
    )]
    #[case::overload_between_ranges(
        &[("primary", 1, 0, false), ("peer", 1, 0, false), ("fallback", 1, 0, false)],
        &[(0, 416), (1, 503), (2, 416)],
        false,
    )]
    #[case::timeout_after_range(
        &[("primary", 1, 0, false), ("peer", 500, 0, false)],
        &[(0, 416)],
        true,
    )]
    #[case::range_after_timeout(
        &[("primary", 500, 0, false), ("peer", 1, 0, false)],
        &[(1, 416)],
        true,
    )]
    #[tokio::test(start_paused = true)]
    async fn unsatisfied_range_does_not_mask_peer_overload_or_timeout(
        #[case] steps: &[ResponseStep],
        #[case] statuses: &[(usize, u16)],
        #[case] expect_timeout: bool,
    ) {
        let (downloader, script) = scripted_downloader(steps.iter().copied());
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(50),
                download_timeout: Duration::from_millis(200),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        script
            .service_errors
            .lock()
            .extend(statuses.iter().copied());
        let replicas: Vec<&str> = ["primary", "peer", "fallback"]
            .into_iter()
            .take(steps.len())
            .collect();
        let error = fetch_with_config(&downloader, &replicas, &S3RequestConfig::default())
            .await
            .unwrap_err();
        if expect_timeout {
            assert!(matches!(error, DownloadError::Timeout { .. }), "{error:?}");
        } else {
            assert!(matches!(error, DownloadError::Overloaded(_)), "{error:?}");
        }
        assert_eq!(script.requests.load(Ordering::SeqCst), steps.len());
    }

    #[rstest]
    #[case::miss(404)]
    #[case::range(416)]
    #[tokio::test(start_paused = true)]
    async fn deadline_expiry_after_partial_error_returns_timeout(#[case] status: u16) {
        let (downloader, script) = scripted_downloader([("local", 100, 0, false)]);
        script.service_errors.lock().insert(0, status);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(100),
                download_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        // Make peer infeasible so no deadline rescue is scheduled before local finishes.
        seed_latency(&downloader, "peer", 500);
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(
                result,
                Err(DownloadError::Timeout { ref replica, timeout })
                    if &**replica == "peer" && timeout == Duration::from_millis(100)
            ),
            "status {status}: {result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn denied_overload_rescue_does_not_mask_later_deadline_timeout() {
        let (downloader, script) =
            scripted_downloader([("local", 1100, 0, false), ("peer", 100, 0, false)]);
        script.service_errors.lock().extend([(0, 404), (1, 416)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(1200),
                download_timeout: Duration::from_millis(1200),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        // `peer` rescue fires at ~400ms during the 1s overload window (denied for lack of retry
        // credit); `fallback` is infeasible so no rescue runs for it.
        seed_latency(&downloader, "local", 10);
        seed_latency(&downloader, "peer", 500);
        seed_latency(&downloader, "fallback", 1500);
        for replica in ["local", "peer", "fallback"] {
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        spend_retry_budget(&downloader);

        let result = fetch_with_config(
            &downloader,
            &["local", "peer", "fallback"],
            &S3RequestConfig::default(),
        )
        .await;
        assert!(
            matches!(
                result,
                Err(DownloadError::Timeout { ref replica, timeout })
                    if &**replica == "fallback" && timeout == Duration::from_millis(1200)
            ),
            "{result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn misses_ranges_and_overload_are_recognised_by_status_or_code() {
        let missing = DownloadError::NoSuchKey;
        let unsatisfied = DownloadError::RangeNotSatisfied {
            requested: 0..4,
            object_size: Some(0),
        };
        let overloaded = DownloadError::Overloaded(String::new());
        let unknown = DownloadError::Unknown(String::new());
        for (status, body, expected) in [
            (503, "<Error><Code>SlowDown</Code></Error>", &overloaded),
            (
                503,
                "<Error><Code>ServiceUnavailable</Code></Error>",
                &overloaded,
            ),
            (503, "", &overloaded),
            (429, "", &overloaded),
            (
                429,
                "<html><body>Too Many Requests</body></html>",
                &overloaded,
            ),
            (
                400,
                "<Error><Code>TooManyRequests</Code></Error>",
                &overloaded,
            ),
            (404, "", &missing),
            (404, "<html><body>Not Found</body></html>", &missing),
            (404, "<Error><Code>NoSuchBucket</Code></Error>", &unknown),
            (416, "", &unsatisfied),
            (
                416,
                "<html><body>Range Not Satisfiable</body></html>",
                &unsatisfied,
            ),
            (500, "<Error><Code>InternalError</Code></Error>", &unknown),
            (500, "", &unknown),
            (502, "<html><body>Bad Gateway</body></html>", &unknown),
        ] {
            let (downloader, script) = scripted_downloader([("bucket", 1, 0, false)]);
            script.service_errors.lock().insert(0, status);
            script.service_error_bodies.lock().insert(0, body);
            let result =
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
            let error = result.as_ref().err();
            assert_eq!(
                error.map(discriminant),
                Some(discriminant(expected)),
                "{status} {body:?}: {result:?}"
            );
            if let Some(DownloadError::RangeNotSatisfied {
                requested,
                object_size,
            }) = error
            {
                assert_eq!((requested, *object_size), (&(0..4), Some(0)));
            }
            if let Some(DownloadError::Overloaded(message)) = error {
                assert!(
                    message.starts_with(&format!("HTTP {status}: ")),
                    "{message}"
                );
            }
            let failed = !matches!(
                expected,
                DownloadError::NoSuchKey | DownloadError::RangeNotSatisfied { .. }
            );
            assert_eq!(
                metrics(&downloader, "bucket").await.consecutive_failures,
                u32::from(failed),
                "{status} {body:?}"
            );
        }
    }

    #[test]
    fn sdk_and_connector_timeouts_preserve_replica_and_duration() {
        let replica = ReplicaName::new("bucket").unwrap();
        let elapsed = Duration::from_millis(10);
        for error in [
            aws_sdk_s3::error::SdkError::timeout_error(io::Error::from(io::ErrorKind::TimedOut)),
            aws_sdk_s3::error::SdkError::dispatch_failure(ConnectorError::timeout(Box::new(
                io::Error::from(io::ErrorKind::TimedOut),
            ))),
        ] {
            let error = map_get_object_error(&replica, &(0..4), elapsed, error);
            assert!(matches!(
                error,
                DownloadError::Timeout { replica: actual, timeout }
                    if actual == replica && timeout == elapsed
            ));
        }
    }

    #[tokio::test]
    async fn invalid_request_ranges_do_not_reach_the_backend() {
        let (downloader, script) = scripted_downloader([]);
        for (range, object_size) in [
            (Range { start: 10, end: 10 }, None),
            (Range { start: 10, end: 1 }, None),
            (10..20, Some(10)),
        ] {
            let result = fetch_range(
                &downloader,
                &["bucket"],
                range,
                object_size,
                &S3RequestConfig::default(),
            )
            .await;
            assert!(matches!(
                result,
                Err(DownloadError::RangeNotSatisfied { .. })
            ));
        }
        assert_eq!(script.requests.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn constructor_rejects_invalid_limits_without_panicking() {
        let downloader = downloader([]);
        for (max_inflight_bytes, download_timeout) in [
            (0, Duration::from_secs(1)),
            (u64::MAX, Duration::from_secs(1)),
            (4, Duration::ZERO),
            (4, Duration::MAX),
        ] {
            let limits = DownloadLimits {
                download_timeout,
                max_inflight_bytes,
                ..DownloadLimits::default()
            };
            assert!(
                Downloader::new(downloader.backend.as_ref().clone(), limits, Arc::default())
                    .is_err(),
                "{limits:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn buffered_reads_learn_when_to_hedge_and_cancel_the_loser() {
        use super::{ObjectPiece, ReadRequest};

        #[derive(Debug)]
        struct Buffered {
            resolutions: AtomicUsize,
        }

        impl Backend for Buffered {
            type Config = Duration;
            type Replica = usize;
            type Request = ();

            fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
                self.resolutions.fetch_add(1, Ordering::Relaxed);
                ["local", "peer"]
                    .iter()
                    .position(|&zone| zone == name.as_ref())
            }

            fn prepare_request(
                &self,
                _: super::PrepareRequest<'_, Self>,
            ) -> Result<(), &'static str> {
                Ok(())
            }

            async fn read(
                &self,
                request: ReadRequest<'_, Self>,
            ) -> Result<ObjectPiece, DownloadError> {
                if request.is_hedge {
                    assert_eq!(*request.replica, 1);
                    if &**request.object == "conflict" {
                        return Err(DownloadError::Conflict);
                    }
                } else {
                    assert_eq!(*request.replica, 0);
                    sleep(*request.config).await;
                }
                Ok(ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
            }
        }

        for key in ["slow", "conflict"] {
            let downloader = Downloader::new(
                Buffered {
                    resolutions: AtomicUsize::new(0),
                },
                DownloadLimits {
                    max_inflight_requests: 2,
                    ..DownloadLimits::default()
                },
                Arc::new(Mutex::new(SlidingThroughput::default())),
            )
            .unwrap();
            let replicas = ReplicaList::new(
                ["local", "peer", "local"].map(|name| ReplicaName::new(name).unwrap()),
            )
            .unwrap();
            let read = async |key: &str, ms| {
                downloader
                    .download(
                        &replicas,
                        ObjectKey::new(key).unwrap(),
                        &(0..4),
                        None,
                        &Duration::from_millis(ms),
                    )
                    .await
            };
            assert!(!read("warm", 10).await.unwrap().hedged);
            let start = tokio::time::Instant::now();
            let result = read(key, 1000).await;
            assert_eq!(downloader.backend.resolutions.load(Ordering::Relaxed), 4);
            assert_eq!(start.elapsed(), Duration::from_millis(10));
            if key == "conflict" {
                assert!(matches!(result, Err(DownloadError::Conflict)));
            } else {
                assert_eq!(
                    result.unwrap().hedge,
                    Some(Hedge {
                        phase: HedgePhase::FirstByte,
                        same_replica: false,
                        won: true,
                    })
                );
            }
            let _first = downloader
                .admission()
                .try_acquire(Priority::Normal, 4)
                .unwrap();
            assert!(
                downloader
                    .admission()
                    .try_acquire(Priority::Normal, 4)
                    .is_some()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn body_transfer_sets_the_next_hedge_delay() {
        let downloader = downloader([("bucket", 10, 190, false), ("bucket", 10, 190, false)]);
        let first = fetch(&downloader, &["bucket"]).await;
        assert_eq!(first.latency, Duration::from_millis(200));
        let second = fetch(&downloader, &["bucket"]).await;
        assert!(
            !second.hedged,
            "a normal body transfer should not trigger a hedge"
        );
        assert_eq!(second.piece.data, Bytes::from_static(b"data"));
    }

    #[tokio::test(start_paused = true)]
    async fn header_stalls_superseded_by_hedges_keep_being_hedged() {
        let mut responses = vec![("bucket", 10, 90, false)];
        for _ in 0..8 {
            responses.extend([("bucket", 1_000, 0, false), ("bucket", 10, 40, false)]);
        }
        let downloader = downloader(responses)
            .with_test_limits(DownloadLimits {
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            })
            .unwrap();
        fetch(&downloader, &["bucket"]).await;
        for _ in 0..8 {
            let output = fetch(&downloader, &["bucket"]).await;
            assert!(output.hedged);
            assert_eq!(output.latency, Duration::from_millis(60));
            advance(Duration::from_secs(1)).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_copy_releases_its_admission_while_its_peer_continues() {
        for (primary, hedge, elapsed_ms) in [
            (("bucket", 5, 300, false), ("bucket", 1, 1, true), 305),
            (("bucket", 5, 120, true), ("bucket", 1, 300, false), 396),
        ] {
            let (downloader, script) =
                scripted_downloader([("bucket", 10, 90, false), primary, hedge]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    max_inflight_requests: 2,
                    max_inflight_bytes: 8,
                    ..DownloadLimits::default()
                })
                .unwrap();
            fetch(&downloader, &["bucket"]).await;
            let (output, admitted_during_peer) =
                tokio::join!(fetch(&downloader, &["bucket"]), async {
                    sleep(Duration::from_millis(150)).await;
                    downloader
                        .admission()
                        .try_acquire(Priority::Normal, 4)
                        .is_some()
                });
            assert!(output.hedged);
            assert_eq!(output.latency, Duration::from_millis(elapsed_ms));
            assert!(admitted_during_peer);
            assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_conclusive_hedge_error_does_not_hide_its_peers_overload() {
        let (downloader, script) = scripted_downloader([
            ("bucket", 10, 90, false),
            ("bucket", 50, 0, false),
            ("bucket", 60, 0, false),
        ]);
        script.service_errors.lock().extend([(1, 503), (2, 404)]);
        fetch(&downloader, &["bucket"]).await;
        let result = fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::NoSuchKey)),
            "{result:?}"
        );
        let metrics = metrics(&downloader, "bucket").await;
        assert!(metrics.deprioritized);
        assert_eq!(metrics.consecutive_failures, 1);
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_failing_after_headers_is_retried_against_its_replica() {
        let (downloader, script) =
            scripted_downloader([("bucket", 5, 5, true), ("bucket", 5, 5, false)]);
        let output = fetch(&downloader, &["bucket"]).await;
        assert_eq!(output.latency, Duration::from_millis(20));
        assert!(!output.hedged);
        assert!(metrics(&downloader, "bucket").await.deprioritized);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_retries_a_failed_body_once_and_only_within_the_retry_budget() {
        for funded in [true, false] {
            let (downloader, script) =
                scripted_downloader([("bucket", 5, 5, true), ("bucket", 5, 5, true)]);
            if funded {
                for _ in 0..20 {
                    downloader.budget().observe_success();
                }
            } else {
                spend_retry_budget(&downloader);
            }
            let result =
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
            assert!(
                matches!(result, Err(DownloadError::BodyStreaming(_))),
                "{result:?}"
            );
            assert_eq!(
                script.requests.load(Ordering::SeqCst),
                if funded { 2 } else { 1 }
            );
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    /// Another read queued for the only admission slot takes it when the body fails.
    #[tokio::test(start_paused = true)]
    async fn a_body_retry_never_queues_for_admission() {
        let (downloader, script) = scripted_downloader([("bucket", 5, 5, true)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 1,
                ..DownloadLimits::default()
            })
            .unwrap();
        let config = S3RequestConfig::default();
        let start = tokio::time::Instant::now();
        let (result, _queued) = tokio::join!(
            fetch_with_config(&downloader, &["bucket"], &config),
            async {
                sleep(Duration::from_millis(1)).await;
                downloader
                    .admission()
                    .acquire(
                        Priority::Normal,
                        4,
                        start + Duration::from_secs(60),
                        Some(Duration::from_secs(60)),
                    )
                    .await
                    .unwrap()
            },
        );
        assert!(
            matches!(result, Err(DownloadError::BodyStreaming(_))),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), Duration::from_millis(10));
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        assert!(downloader.budget().try_retry().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_stall_shared_by_a_same_replica_hedge_counts_once() {
        let (downloader, script) =
            scripted_downloader([("bucket", 1_000, 0, false), ("bucket", 1_000, 0, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(200),
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "bucket", 10);
        let result = fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::Timeout { .. })),
            "{result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn backend_timeouts_share_only_the_replica_deadline_failure() {
        use super::{ObjectPiece, ReadRequest};

        #[derive(Debug)]
        struct TimedOut(Arc<AtomicUsize>);

        impl Backend for TimedOut {
            type Config = S3RequestConfig;
            type Replica = ();
            type Request = ();

            fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
                Some(())
            }

            fn prepare_request(
                &self,
                _: super::PrepareRequest<'_, Self>,
            ) -> Result<(), &'static str> {
                Ok(())
            }

            async fn read(
                &self,
                request: ReadRequest<'_, Self>,
            ) -> Result<ObjectPiece, DownloadError> {
                self.0.fetch_add(1, Ordering::Relaxed);
                let start = tokio::time::Instant::now();
                let deadline = request
                    .config
                    .operation_timeout
                    .map_or(request.deadline, |timeout| {
                        request.deadline.min(start + timeout)
                    });
                tokio::time::sleep_until(deadline).await;
                Err(DownloadError::Timeout {
                    replica: request.replica_name.clone(),
                    timeout: start.elapsed(),
                })
            }
        }

        for (operation_timeout, failures) in [(None, 1), (Some(Duration::from_millis(35)), 2)] {
            let attempts = Arc::new(AtomicUsize::new(0));
            let downloader = Downloader::new(
                TimedOut(attempts.clone()),
                DownloadLimits {
                    replica_timeout: Duration::from_millis(100),
                    ..DownloadLimits::default()
                },
                Arc::default(),
            )
            .unwrap();
            seed_latency(&downloader, "bucket", 10);
            let config = S3RequestConfig {
                operation_timeout,
                ..S3RequestConfig::default()
            };
            let result = fetch_with_config(&downloader, &["bucket"], &config).await;
            assert!(matches!(result, Err(DownloadError::Timeout { .. })));
            assert_eq!(attempts.load(Ordering::Relaxed), 2);
            assert_eq!(
                metrics(&downloader, "bucket").await.consecutive_failures,
                failures
            );
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum StallMode {
        HangForever,
        ObserveDeadline {
            announce_headers: bool,
            start_lag: Duration,
        },
    }

    #[derive(Debug)]
    struct DelayedTestBackend {
        delays: HashMap<&'static str, Option<Duration>>,
        calls: Arc<Mutex<HashMap<String, usize>>>,
        stall_mode: StallMode,
        fail_local_after: Option<Duration>,
    }

    impl Backend for DelayedTestBackend {
        type Config = ();
        type Replica = Option<Duration>;
        type Request = ();

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Self::Replica> {
            self.delays.get(name.as_ref()).copied()
        }

        fn prepare_request(&self, _: super::PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(
            &self,
            request: super::ReadRequest<'_, Self>,
        ) -> Result<super::ObjectPiece, DownloadError> {
            *self
                .calls
                .lock()
                .entry(request.replica_name.to_string())
                .or_default() += 1;
            if let Some(fail_after) = self.fail_local_after
                && &**request.replica_name == "local"
            {
                sleep(fail_after).await;
                return Err(DownloadError::BodyStreaming("reset".into()));
            }
            match *request.replica {
                Some(delay) => {
                    sleep(delay).await;
                    Ok(super::ObjectPiece::new(0, Bytes::from_static(b"data"), 4))
                }
                None => match self.stall_mode {
                    StallMode::HangForever => std::future::pending().await,
                    StallMode::ObserveDeadline {
                        announce_headers,
                        start_lag,
                    } => {
                        sleep(start_lag).await;
                        let started = tokio::time::Instant::now();
                        if announce_headers {
                            request.received_headers(4);
                        }
                        tokio::time::sleep_until(request.deadline).await;
                        Err(DownloadError::Timeout {
                            replica: request.replica_name.clone(),
                            timeout: started.elapsed(),
                        })
                    }
                },
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn backend_deadline_timeout_just_below_budget_still_deprioritizes_cold_replica() {
        let lag = Duration::from_micros(100);
        // Streaming cold read after headers: expected = unmeasured * 2 = 250ms == budget,
        // while started.elapsed() is 249.9ms due to the 100us lag after admission.
        for announce_headers in [false, true] {
            let downloader = Downloader::new(
                DelayedTestBackend {
                    delays: HashMap::from([("local", None)]),
                    calls: Arc::default(),
                    stall_mode: StallMode::ObserveDeadline {
                        announce_headers,
                        start_lag: lag,
                    },
                    fail_local_after: None,
                },
                DownloadLimits {
                    replica_timeout: Duration::from_millis(250),
                    download_timeout: Duration::from_secs(2),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                },
                Arc::default(),
            )
            .unwrap();
            let replicas = ReplicaList::from(ReplicaName::new("local").unwrap());
            let result = downloader
                .download(
                    &replicas,
                    ObjectKey::new("obj").unwrap(),
                    &(0..4),
                    None,
                    &(),
                )
                .await;
            assert!(
                matches!(result, Err(DownloadError::Timeout { timeout, .. }) if timeout < Duration::from_millis(250)),
                "announce_headers={announce_headers}: {result:?}"
            );
            let observed = metrics(&downloader, "local").await;
            assert!(
                observed.deprioritized,
                "announce_headers={announce_headers}: {observed:?}"
            );
            assert_eq!(observed.consecutive_failures, 1);
        }

        // A fallback with only 10ms remaining (< 300ms tail) must stay neutral even
        // when its backend observes `request.deadline` expiring.
        let downloader = Downloader::new(
            DelayedTestBackend {
                delays: HashMap::from([("local", None), ("peer", None)]),
                calls: Arc::default(),
                stall_mode: StallMode::ObserveDeadline {
                    announce_headers: false,
                    start_lag: lag,
                },
                fail_local_after: Some(Duration::from_millis(240)),
            },
            DownloadLimits {
                replica_timeout: Duration::from_millis(250),
                download_timeout: Duration::from_millis(250),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            Arc::default(),
        )
        .unwrap();
        seed_latency(&downloader, "peer", 300);
        let replicas =
            ReplicaList::new(["local", "peer"].map(|name| ReplicaName::new(name).unwrap()))
                .unwrap();
        let result = downloader
            .download(
                &replicas,
                ObjectKey::new("obj").unwrap(),
                &(0..4),
                None,
                &(),
            )
            .await;
        assert!(matches!(result, Err(DownloadError::BodyStreaming(_))));
        let peer = metrics(&downloader, "peer").await;
        assert!(!peer.deprioritized, "{peer:?}");
        assert_eq!(peer.consecutive_failures, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn backend_deadline_timeout_deduplicates_same_replica_hedge_expiry() {
        let downloader = Downloader::new(
            DelayedTestBackend {
                delays: HashMap::from([("local", None)]),
                calls: Arc::default(),
                stall_mode: StallMode::ObserveDeadline {
                    announce_headers: false,
                    start_lag: Duration::from_micros(100),
                },
                fail_local_after: None,
            },
            DownloadLimits {
                replica_timeout: Duration::from_millis(250),
                download_timeout: Duration::from_secs(2),
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            },
            Arc::default(),
        )
        .unwrap();
        seed_latency(&downloader, "local", 10);
        let replicas = ReplicaList::from(ReplicaName::new("local").unwrap());
        let result = downloader
            .download(
                &replicas,
                ObjectKey::new("obj").unwrap(),
                &(0..4),
                None,
                &(),
            )
            .await;
        assert!(matches!(result, Err(DownloadError::Timeout { .. })));
        let local = metrics(&downloader, "local").await;
        assert!(local.deprioritized);
        assert_eq!(local.consecutive_failures, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shared_resources_isolate_per_backend_timeouts_and_deprioritize_cold_replica() {
        use super::{DownloadPolicyOverrides, DownloadResources};

        async fn download_unit(
            downloader: &Downloader<DelayedTestBackend>,
            replicas: &[&str],
            key: &str,
        ) -> Result<DownloadOutput, DownloadError> {
            let replicas =
                ReplicaList::new(replicas.iter().map(|name| ReplicaName::new(*name).unwrap()))
                    .unwrap();
            let key = ObjectKey::new(key).unwrap();
            downloader
                .download(&replicas, key, &(0..4), Some(4), &())
                .await
        }

        let lag = Duration::from_micros(100);

        for (native_download_timeout, stall_mode) in [
            (Some(Duration::from_secs(2)), StallMode::HangForever),
            (None, StallMode::HangForever),
            (
                Some(Duration::from_secs(2)),
                StallMode::ObserveDeadline {
                    announce_headers: false,
                    start_lag: lag,
                },
            ),
            (
                Some(Duration::from_secs(2)),
                StallMode::ObserveDeadline {
                    announce_headers: true,
                    start_lag: lag,
                },
            ),
        ] {
            let resources =
                DownloadResources::new(DownloadLimits::default(), Arc::default()).unwrap();
            let s3 = Downloader {
                backend: Arc::new(DelayedTestBackend {
                    delays: HashMap::from([
                        ("slow", Some(Duration::from_secs(1))),
                        ("stalled", None),
                    ]),
                    calls: Arc::default(),
                    stall_mode: StallMode::HangForever,
                    fail_local_after: None,
                }),
                scheduler: resources.scheduler(),
            };
            let native_calls = Arc::new(Mutex::new(HashMap::new()));
            let native_overrides = DownloadPolicyOverrides {
                replica_timeout: Some(Duration::from_millis(250)),
                download_timeout: native_download_timeout,
                hedge_budget_percent: None,
                replica_locality_margin: None,
                replica_limits: None,
            };
            let native = Downloader {
                backend: Arc::new(DelayedTestBackend {
                    delays: HashMap::from([
                        ("az_a", None),
                        ("az_b", Some(Duration::from_millis(5))),
                    ]),
                    calls: Arc::clone(&native_calls),
                    stall_mode,
                    fail_local_after: None,
                }),
                scheduler: resources
                    .scheduler_with_overrides(native_overrides, Priority::Normal)
                    .unwrap(),
            };

            let first = download_unit(&native, &["az_a", "az_b"], "k1")
                .await
                .expect("fallback succeeds on cold pod");
            assert_eq!((first.primary_replica_idx, first.used_replica_idx), (0, 1));
            assert_eq!(first.latency, Duration::from_millis(255));

            let az_a = metrics(&native, "az_a").await;
            assert!(
                az_a.deprioritized && az_a.consecutive_failures == 1 && az_a.error_rate > 0.0,
                "native_download_timeout={native_download_timeout:?}, stall_mode={stall_mode:?}: {az_a:?}"
            );

            let second = download_unit(&native, &["az_a", "az_b"], "k2")
                .await
                .expect("second read hits healthy peer directly");
            assert_eq!(
                (second.primary_replica_idx, second.used_replica_idx),
                (1, 1)
            );
            assert_eq!(second.latency, Duration::from_millis(5));
            assert_eq!(native_calls.lock().get("az_a").copied(), Some(1));
            assert_eq!(native_calls.lock().get("az_b").copied(), Some(2));

            let s3_ok = download_unit(&s3, &["slow"], "s1")
                .await
                .expect("s3 1s read succeeds");
            assert_eq!(s3_ok.latency, Duration::from_secs(1));

            let start = tokio::time::Instant::now();
            let s3_err = download_unit(&s3, &["stalled"], "s2").await.unwrap_err();
            assert!(matches!(s3_err, DownloadError::Timeout { .. }));
            assert_eq!(start.elapsed(), Duration::from_secs(5));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_known_object_size_admits_a_page_read_at_the_size_it_returns() {
        let (downloader, _) = scripted_downloader([("local", 1, 0, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_bytes: MIB,
                ..DownloadLimits::default()
            })
            .unwrap();
        let read = async |object_size| {
            fetch_range(
                &downloader,
                &["local"],
                0..16 * MIB,
                object_size,
                &S3RequestConfig::default(),
            )
            .await
        };
        assert!(matches!(
            read(None).await,
            Err(DownloadError::AdmissionExhausted { .. })
        ));
        assert_eq!(read(Some(4)).await.unwrap().piece.data.len(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn an_understated_object_size_is_measured_at_the_returned_length() {
        let (downloader, _) = scripted_downloader([("local", 1, 0, false)]);
        fetch_range(
            &downloader,
            &["local"],
            0..16 * MIB,
            Some(2),
            &S3RequestConfig::default(),
        )
        .await
        .unwrap();
        let request = model(&downloader, "local").request;
        assert!(request.tail(4).is_some());
        assert_eq!(request.tail(16 * MIB), None);
    }

    /// Once headers announce a small object, a page read is overdue by the standard of
    /// small objects rather than of the large pages that dominate its request tail.
    #[tokio::test(start_paused = true)]
    async fn a_page_read_of_a_small_object_is_judged_by_its_announced_length() {
        let page = 16 * MIB;
        let (downloader, _) = scripted_downloader([
            ("local", 10, 1_000, false),
            ("local", 10, 1_000, false),
            ("local", 10, 1_000, false),
            ("peer", 10, 5, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for (replica, count, first_byte_ms, body_bytes, body_ms) in [
            ("local", 5, 10, 4, 1),
            ("local", 3, 10, page, 400),
            ("peer", 1, 45, 4, 5),
        ] {
            for _ in 0..count {
                seed(
                    &downloader,
                    replica,
                    Sample {
                        requested_bytes: page,
                        first_byte: Duration::from_millis(first_byte_ms),
                        body_bytes,
                        body: Some(Duration::from_millis(body_ms)),
                    },
                );
            }
        }
        let read = async |replicas: &[&str]| {
            fetch_range(
                &downloader,
                replicas,
                0..page,
                None,
                &S3RequestConfig::default(),
            )
            .await
            .unwrap()
        };
        let (.., output) = tokio::join!(
            read(&["local"]),
            read(&["local"]),
            read(&["local"]),
            async {
                sleep(Duration::from_millis(200)).await;
                read(&["local", "peer"]).await
            }
        );
        assert_eq!(output.used_replica_idx, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_primary_failure_survives_its_hedges_timeout() {
        let (downloader, script) =
            scripted_downloader([("bucket", 1, 92, true), ("bucket", 300, 0, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(200),
                ..DownloadLimits::default()
            })
            .unwrap();
        seed(&downloader, "bucket", Sample::from_millis(10, 4, 90));
        let start = tokio::time::Instant::now();
        let result = fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::BodyStreaming(_))),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), Duration::from_millis(200));
        assert!(metrics(&downloader, "bucket").await.deprioritized);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn timeouts_allow_an_unmeasured_body_beyond_the_first_byte_tail() {
        for (headers, budget_ms, counts) in
            [(false, 28, false), (true, 28, false), (true, 50, true)]
        {
            let downloader = downloader([]);
            seed_latency(&downloader, "bucket", 30);
            let replica = ReplicaName::new("bucket").unwrap();
            let timeline = RequestTimeline::default();
            let result = super::ReplicaOperation {
                scheduler: &downloader.scheduler,
                replica: &replica,
                bytes: 4,
                model: model(&downloader, "bucket"),
                timeline: &timeline,
                deadline: &ReplicaDeadline::new(
                    tokio::time::Instant::now() + Duration::from_millis(budget_ms),
                ),
                unmeasured: Duration::from_millis(20),
                has_escape_peers: false,
                probe: None,
            }
            .execute(None, async |_| {
                timeline.start();
                sleep(Duration::from_millis(10)).await;
                if headers {
                    timeline.receive_headers(16 * MIB);
                }
                std::future::pending().await
            })
            .await;
            assert!(
                matches!(
                    result,
                    Err(super::AcquireError::Download(DownloadError::Timeout { .. }))
                ),
                "{result:?}"
            );
            assert_eq!(
                metrics(&downloader, "bucket").await.deprioritized,
                counts,
                "headers: {headers}, budget: {budget_ms}ms"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_timeout_does_not_mask_the_primarys_failure() {
        let (downloader, script) = scripted_downloader([
            ("bucket", 10, 200, false),
            ("bucket", 20, 30, true),
            ("bucket", 1_000, 0, false),
        ]);
        fetch(&downloader, &["bucket"]).await;
        spend_retry_budget(&downloader);
        let config = S3RequestConfig {
            operation_timeout: Some(Duration::from_millis(50)),
            ..S3RequestConfig::default()
        };
        let result = fetch_with_config(&downloader, &["bucket"], &config).await;
        assert!(
            matches!(result, Err(DownloadError::BodyStreaming(_))),
            "{result:?}"
        );
        assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_past_its_replicas_deadline_spends_no_retry_credit() {
        let (downloader, script) =
            scripted_downloader([("local", 5, 5, true), ("peer", 1_000, 0, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(100),
                download_timeout: Duration::from_secs(1),
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 2);
        let start = tokio::time::Instant::now();
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::BodyStreaming(_))),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), Duration::from_millis(102));
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert!(downloader.budget().try_retry().is_some());
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    /// An unmeasured body needs half the replica's share of the download timeout.
    #[tokio::test(start_paused = true)]
    async fn a_body_retry_shares_its_replicas_deadline() {
        for (replica_timeout_ms, elapsed_ms, requests) in [(100, 86, 2), (400, 401, 3)] {
            let (downloader, script) = scripted_downloader([
                ("local", 1, 0, false),
                ("peer", 5, 80, true),
                ("peer", 1_000, 0, false),
            ]);
            script.service_errors.lock().insert(0, 404);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(replica_timeout_ms),
                    download_timeout: Duration::from_secs(1),
                    ..DownloadLimits::default()
                })
                .unwrap();
            let start = tokio::time::Instant::now();
            let result =
                fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default())
                    .await;
            assert!(
                matches!(result, Err(DownloadError::BodyStreaming(_))),
                "{result:?}"
            );
            assert_eq!(start.elapsed(), Duration::from_millis(elapsed_ms));
            assert_eq!(script.requests.load(Ordering::SeqCst), requests);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
            assert_eq!(
                downloader.budget().try_retry().is_some(),
                requests == 2,
                "{replica_timeout_ms}ms"
            );
        }
    }

    /// Both bodies fail, but only the peer has enough time left for another request.
    #[tokio::test(start_paused = true)]
    async fn a_body_retry_goes_to_a_failed_replica_with_time_left() {
        let (downloader, script) = scripted_downloader([
            ("local", 10, 440, true),
            ("peer", 10, 100, true),
            ("peer", 10, 20, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(500),
                ..DownloadLimits::default()
            })
            .unwrap();
        for replica in ["local", "peer"] {
            seed(&downloader, replica, Sample::from_millis(20, 4, 80));
        }
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.latency, Duration::from_millis(480));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    /// The local primary's body hedge is due at 59ms, after a rescue gave the peer a copy at 58ms.
    fn hedge_after_rescue(responses: [ResponseStep; 3]) -> (S3Downloader, Arc<ScriptState>) {
        let (downloader, script) = scripted_downloader(responses);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(150),
                ..DownloadLimits::default()
            })
            .unwrap();
        for (first_byte_ms, body_ms) in [(30, 2), (2, 30), (29, 29)] {
            seed(
                &downloader,
                "local",
                Sample::from_millis(first_byte_ms, 4, body_ms),
            );
        }
        seed_latency(&downloader, "peer", 55);
        (downloader, script)
    }

    #[tokio::test(start_paused = true)]
    async fn a_hedge_does_not_return_to_a_primary_reporting_overload() {
        let (downloader, script) = hedge_after_rescue([
            ("local", 29, 1_000, false),
            ("peer", 1_000, 0, false),
            ("local", 0, 0, false),
        ]);
        record_outcome(&downloader, "local", Outcome::Overload);
        for _ in 0..2 {
            record_outcome(&downloader, "peer", Outcome::Failure);
        }
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::Timeout { .. })),
            "{result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_same_replica_miss_ends_the_read_once_no_other_replica_can_serve_it() {
        let (downloader, script) = hedge_after_rescue([
            ("local", 29, 1_000, false),
            ("peer", 1, 0, false),
            ("local", 1, 0, false),
        ]);
        script.service_errors.lock().extend([(1, 404), (2, 404)]);
        let start = tokio::time::Instant::now();
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::NoSuchKey)),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), Duration::from_millis(60));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn settling_a_replica_releases_capacity_for_another_replicas_rescue() {
        for (status, failed_copy) in [(404, 0), (404, 1), (416, 0), (416, 1)] {
            let (downloader, script) = scripted_downloader([
                ("local", if failed_copy == 0 { 20 } else { 1000 }, 0, false),
                ("local", if failed_copy == 1 { 1 } else { 1000 }, 0, false),
                ("peer", 1000, 0, false),
                ("third", 1, 1, false),
            ]);
            script.service_errors.lock().insert(failed_copy, status);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    download_timeout: Duration::from_millis(300),
                    max_inflight_requests: 2,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for (replica, millis) in [("local", 10), ("peer", 20), ("third", 30)] {
                seed_latency(&downloader, replica, millis);
            }
            for replica in ["peer", "third"] {
                record_outcome(&downloader, replica, Outcome::Overload);
            }
            let output = fetch(&downloader, &["local", "peer", "third"]).await;
            assert_eq!(output.used_replica_idx, 2);
            assert!(output.latency < Duration::from_millis(300));
            assert_eq!(script.requests.load(Ordering::SeqCst), 4);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
            assert_eq!(metrics(&downloader, "local").await.consecutive_failures, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_primary_finishing_with_or_before_its_hedge_wins_and_is_measured() {
        for hedge_body_ms in [190, 40] {
            let downloader = downloader([
                ("bucket", 10, 90, false),
                ("bucket", 10, 140, false),
                ("bucket", 10, hedge_body_ms, false),
            ]);
            fetch(&downloader, &["bucket"]).await;

            let output = fetch(&downloader, &["bucket"]).await;
            assert!(output.hedged);
            assert_eq!(
                output.hedge,
                Some(Hedge {
                    phase: HedgePhase::Body,
                    same_replica: true,
                    won: false,
                })
            );
            assert_eq!(output.latency, Duration::from_millis(150));
            assert_eq!(output.piece.data, Bytes::from_static(b"data"));

            let metrics = metrics(&downloader, "bucket").await;
            assert_eq!(
                object_first_byte_tail(&downloader, "bucket"),
                Some(Duration::from_millis(10))
            );
            assert_eq!(
                object_body_tail(&downloader, "bucket"),
                Some(Duration::from_millis(140))
            );
            assert!(metrics.error_rate.abs() < f64::EPSILON);
            assert_eq!(metrics.consecutive_failures, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn header_stalls_count_once_they_outlast_the_complete_request_tail() {
        for (replica_timeout_ms, counts) in [(300, false), (500, true)] {
            let (downloader, script) = scripted_downloader([("bucket", 1_000, 0, false)]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(replica_timeout_ms),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed(&downloader, "bucket", Sample::from_millis(5, 4 * MIB, 400));
            assert!(matches!(
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await,
                Err(DownloadError::Timeout { .. })
            ));
            assert_eq!(
                metrics(&downloader, "bucket").await.deprioritized,
                counts,
                "{replica_timeout_ms}ms"
            );
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn either_peer_recovers_a_body_failure_that_still_counts_against_the_replica() {
        for (primary, hedge, elapsed_ms) in [
            (("bucket", 10, 100, true), ("bucket", 10, 20, false), 130),
            (("bucket", 10, 190, false), ("bucket", 5, 10, true), 200),
        ] {
            let downloader = downloader([("bucket", 10, 90, false), primary, hedge]);
            fetch(&downloader, &["bucket"]).await;
            let output = fetch(&downloader, &["bucket"]).await;
            assert!(output.hedged);
            assert_eq!(output.latency, Duration::from_millis(elapsed_ms));
            assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_accounts_for_both_replicas_without_double_counting_failure() {
        let downloader = downloader([
            ("primary", 10, 90, false),
            ("primary", 10, 100, true),
            ("fallback", 10, 20, false),
        ]);
        fetch(&downloader, &["primary"]).await;
        let output = fetch(&downloader, &["primary", "fallback"]).await;
        assert_eq!(output.used_replica_idx, 1);
        assert!(output.hedged, "the failed first replica started a hedge");
        assert_eq!(output.latency, Duration::from_millis(130));
        let primary = metrics(&downloader, "primary").await;
        assert_eq!(primary.consecutive_failures, 1);
        assert_eq!(
            object_body_tail(&downloader, "primary"),
            Some(Duration::from_millis(90))
        );
        assert_eq!(
            object_body_tail(&downloader, "fallback"),
            Some(Duration::from_millis(20))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn download_deadline_caps_single_replica_and_fallback() {
        for replicas in [&["primary"][..], &["primary", "fallback"][..]] {
            let (downloader, script) =
                scripted_downloader(replicas.iter().map(|replica| (*replica, 10, 1_000, false)));
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(500),
                    download_timeout: Duration::from_millis(300),
                    ..DownloadLimits::default()
                })
                .unwrap();
            let start = tokio::time::Instant::now();
            let error = fetch_with_config(&downloader, replicas, &S3RequestConfig::default())
                .await
                .unwrap_err();
            assert!(matches!(error, DownloadError::Timeout { .. }));
            assert_eq!(start.elapsed(), Duration::from_millis(300));
            assert_eq!(script.requests.load(Ordering::SeqCst), replicas.len());
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
            for replica in replicas {
                assert_eq!(metrics(&downloader, replica).await.consecutive_failures, 1);
                let model = model(&downloader, replica);
                assert!(model.request.tail(4).is_none());
                assert_eq!(model.first_byte.tail(4), Some(Duration::from_millis(10)));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn replica_deadline_includes_sdk_retries_and_backoff() {
        let (downloader, script) =
            scripted_downloader(std::iter::repeat_n(("bucket", 40, 0, false), 5));
        script
            .service_errors
            .lock()
            .extend((0..5).map(|index| (index, 503)));
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(50),
                ..DownloadLimits::default()
            })
            .unwrap();
        let config = S3RequestConfig {
            max_attempts: Some(5),
            initial_backoff: Some(Duration::from_secs(1)),
            max_backoff: Some(Duration::from_secs(1)),
            ..S3RequestConfig::default()
        };
        let start = tokio::time::Instant::now();
        let error = fetch_with_config(&downloader, &["bucket"], &config)
            .await
            .unwrap_err();
        assert!(matches!(error, DownloadError::Timeout { .. }));
        assert_eq!(start.elapsed(), Duration::from_millis(50));
        assert!(script.requests.load(Ordering::SeqCst) <= 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
        assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cold_replica_headers_are_bounded_without_hedging() {
        let (downloader, script) = scripted_downloader([("bucket", 1_000, 10, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(50),
                ..DownloadLimits::default()
            })
            .unwrap();
        let start = tokio::time::Instant::now();
        assert!(matches!(
            fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await,
            Err(DownloadError::Timeout { .. })
        ));
        assert_eq!(start.elapsed(), Duration::from_millis(50));
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn same_replica_hedges_need_the_request_tail_before_the_replica_deadline() {
        // Timer rounding reaches the replica deadline. A later deadline must also leave
        // time for a fresh request.
        for (body_tail_us, body_ms, replica_timeout_ms, requests) in [
            (90_000, 90, 100, 1),
            (90_000, 400, 100, 1),
            (89_500, 90, 100, 1),
            (89_500, 400, 100, 1),
            (89_500, 400, 199, 1),
            (89_500, 400, 200, 2),
        ] {
            let responses = [("bucket", 10, body_ms, false), ("bucket", 0, 0, false)];
            let (downloader, script) = scripted_downloader(responses.into_iter().take(requests));
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(replica_timeout_ms),
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed(
                &downloader,
                "bucket",
                Sample {
                    requested_bytes: 4,
                    first_byte: Duration::from_millis(10),
                    body_bytes: 4,
                    body: Some(Duration::from_micros(body_tail_us)),
                },
            );
            let result =
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
            if body_ms == 90 {
                assert_eq!(result.unwrap().latency, Duration::from_millis(100));
            } else if requests == 1 {
                assert!(matches!(result, Err(DownloadError::Timeout { .. })));
            } else {
                assert!(result.unwrap().hedged);
            }
            assert_eq!(script.requests.load(Ordering::SeqCst), requests);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sdk_timeouts_respect_elapsed_time_and_allow_fallback() {
        for attempt_timeout in [false, true] {
            for timeout_ms in [10, 100] {
                let (downloader, script) =
                    scripted_downloader([("local", 1000, 0, false), ("peer", 0, 2, false)]);
                let downloader = downloader
                    .with_test_limits(DownloadLimits {
                        hedge_budget_percent: 0,
                        ..DownloadLimits::default()
                    })
                    .unwrap();
                seed_latency(&downloader, "local", 50);
                let duration = Some(Duration::from_millis(timeout_ms));
                let config = S3RequestConfig {
                    operation_timeout: if attempt_timeout { None } else { duration },
                    operation_attempt_timeout: if attempt_timeout { duration } else { None },
                    ..S3RequestConfig::default()
                };
                let output = fetch_with_config(&downloader, &["local", "peer"], &config)
                    .await
                    .unwrap();
                assert_eq!(output.used_replica_idx, 1);
                assert_eq!(output.latency, Duration::from_millis(timeout_ms + 2));
                assert_eq!(
                    metrics(&downloader, "local").await.deprioritized,
                    timeout_ms >= 50
                );
                assert_eq!(script.requests.load(Ordering::SeqCst), 2);
                assert_eq!(script.active.load(Ordering::SeqCst), 0);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn sdk_timeout_does_not_cancel_a_viable_hedged_peer() {
        for (primary, hedge, elapsed_ms) in [
            (("local", 100, 0, false), ("local", 7, 0, false), 12),
            (("local", 0, 20, false), ("local", 100, 0, false), 20),
        ] {
            let downloader = downloader([primary, hedge]);
            seed_latency(&downloader, "local", 5);
            let output = fetch_with_config(
                &downloader,
                &["local"],
                &S3RequestConfig {
                    operation_timeout: Some(Duration::from_millis(10)),
                    ..S3RequestConfig::default()
                },
            )
            .await
            .unwrap();
            assert_eq!(output.latency, Duration::from_millis(elapsed_ms));
            assert!(output.hedged);
            assert_eq!(metrics(&downloader, "local").await.consecutive_failures, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shared_slowdown_bounds_hedges_across_downloader_clones() {
        let responses = [("bucket", 10, 90, false)]
            .into_iter()
            .chain(std::iter::repeat_n(("bucket", 10, 490, false), 101));
        let (downloader, script) = scripted_downloader(responses);
        fetch(&downloader, &["bucket"]).await;
        let replicas = ReplicaList::from(ReplicaName::new("bucket").unwrap());
        let requests = (0..100).map(|index| {
            let downloader = downloader.clone();
            let replicas = &replicas;
            async move {
                downloader
                    .download(
                        replicas,
                        ObjectKey::new(format!("object-{index}")).unwrap(),
                        &(0..4),
                        None,
                        &S3RequestConfig::default(),
                    )
                    .await
                    .unwrap()
            }
        });
        let outputs = futures::future::join_all(requests).await;
        assert_eq!(outputs.iter().filter(|output| output.hedged).count(), 1);
        assert!(
            outputs
                .iter()
                .all(|output| output.latency == Duration::from_millis(500))
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 102);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn budget_denial_preserves_primary_failure_and_fallback() {
        let (downloader, script) = scripted_downloader([
            ("primary", 10, 90, false),
            ("primary", 10, 110, true),
            ("fallback", 10, 10, false),
        ]);
        fetch(&downloader, &["primary"]).await;
        spend_hedge_credit(&downloader, &ReplicaName::new("primary").unwrap());
        let output = fetch(&downloader, &["primary", "fallback"]).await;
        assert!(!output.hedged);
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.latency, Duration::from_millis(140));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(
            metrics(&downloader, "primary").await.consecutive_failures,
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_releases_hedge_capacity_for_later_downloads() {
        let (downloader, script) = scripted_downloader([
            ("bucket", 10, 90, false),
            ("bucket", 10, 1_000, false),
            ("bucket", 10, 1_000, false),
            ("bucket", 10, 90, false),
            ("bucket", 10, 190, false),
            ("bucket", 10, 20, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            })
            .unwrap();
        let _occupied = downloader
            .budget()
            .try_hedge(&ReplicaName::new("bucket").unwrap())
            .unwrap();
        fetch(&downloader, &["bucket"]).await;
        assert!(
            timeout(Duration::from_millis(150), fetch(&downloader, &["bucket"]))
                .await
                .is_err()
        );
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
        let replica_metrics = metrics(&downloader, "bucket").await;
        assert_eq!(replica_metrics.consecutive_failures, 0);
        assert!(replica_metrics.error_rate.abs() < f64::EPSILON);
        assert!(!fetch(&downloader, &["bucket"]).await.hedged);
        let output = fetch(&downloader, &["bucket"]).await;
        assert!(output.hedged);
        assert_eq!(output.latency, Duration::from_millis(130));
        assert_eq!(script.requests.load(Ordering::SeqCst), 6);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn small_announced_bodies_allow_hedges_and_retries_after_large_reads() {
        for fail_body in [false, true] {
            let (downloader, script) = scripted_downloader([
                ("bucket", 5, if fail_body { 10 } else { 1000 }, fail_body),
                ("bucket", 5, 1, false),
            ]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(100),
                    hedge_budget_percent: if fail_body { 0 } else { 5 },
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed(&downloader, "bucket", Sample::from_millis(5, 16 * MIB, 200));
            let output = fetch(&downloader, &["bucket"]).await;
            assert!(output.latency < Duration::from_millis(30));
            assert_eq!(output.hedged, !fail_body);
            assert_eq!(script.requests.load(Ordering::SeqCst), 2);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn small_announced_bodies_can_time_out_after_large_reads() {
        let downloader = downloader([("bucket", 5, 1000, false)])
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed(&downloader, "bucket", Sample::from_millis(5, 16 * MIB, 200));
        let result = fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
        assert!(matches!(result, Err(DownloadError::Timeout { .. })));
        assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hedges_do_not_retry_but_primary_sdk_retries_remain() {
        let (downloader, script) = scripted_downloader([
            ("bucket", 10, 0, false),
            ("bucket", 10, 200, false),
            ("bucket", 10, 0, false),
        ]);
        script.service_errors.lock().extend([(0, 503), (2, 503)]);
        seed_latency(&downloader, "bucket", 100);
        let config = S3RequestConfig {
            max_attempts: Some(3),
            initial_backoff: Some(Duration::from_millis(1)),
            max_backoff: Some(Duration::from_millis(1)),
            ..S3RequestConfig::default()
        };
        let output = fetch_with_config(&downloader, &["bucket"], &config)
            .await
            .unwrap();
        assert!(output.hedged);
        assert!(
            (Duration::from_millis(220)..=Duration::from_millis(225)).contains(&output.latency)
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
        assert_eq!(metrics(&downloader, "bucket").await.consecutive_failures, 1);
    }
    #[tokio::test(start_paused = true)]
    async fn two_failed_copies_leave_the_third_available_without_hedge_credits() {
        let (downloader, script) = scripted_downloader([
            ("local", 1, 1, true),
            ("peer", 1, 1, true),
            ("third", 1, 5, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        let output = fetch(&downloader, &["local", "peer", "third"]).await;
        assert_eq!(output.used_replica_idx, 2);
        assert_eq!(output.latency, Duration::from_millis(10));
        assert!(!output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_rescue_reaches_third_copy_while_two_others_stall() {
        let (downloader, script) = scripted_downloader([
            ("local", 0, 1000, false),
            ("peer", 0, 1000, false),
            ("third", 0, 150, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(500),
                download_timeout: Duration::from_millis(500),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for (replica, millis) in [("local", 10), ("peer", 60), ("third", 150)] {
            seed_latency(&downloader, replica, millis);
        }
        let output = fetch(&downloader, &["local", "peer", "third"]).await;
        assert_eq!(output.used_replica_idx, 2);
        assert!(output.latency < Duration::from_millis(500));
        assert!(output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
        assert!(
            downloader
                .admission()
                .try_acquire(Priority::Normal, 4)
                .is_some()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn tight_deadline_rescue_preserves_a_viable_primary_and_covers_a_stall() {
        for primary_body_ms in [250, 1000] {
            let (downloader, script) = scripted_downloader([
                ("local", 0, primary_body_ms, false),
                ("peer", 0, 300, false),
                ("third", 0, 300, false),
            ]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    download_timeout: Duration::from_millis(400),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for (replica, latency) in [("local", 250), ("peer", 300), ("third", 300)] {
                seed_latency(&downloader, replica, latency);
            }
            let output = fetch(&downloader, &["local", "peer", "third"]).await;
            if primary_body_ms == 250 {
                assert_eq!(output.used_replica_idx, 0);
                assert_eq!(output.latency, Duration::from_millis(250));
            } else {
                assert_ne!(output.used_replica_idx, 0);
                assert!(output.latency < Duration::from_millis(400));
            }
            assert!(output.hedged);
            assert_eq!(script.requests.load(Ordering::SeqCst), 3);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_probe_keeps_a_working_copy_available_without_hedge_credits() {
        let (downloader, script) =
            scripted_downloader([("local", 0, 1000, false), ("peer", 0, 5, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 3);
        seed_latency(&downloader, "peer", 5);
        record_outcome(&downloader, "local", Outcome::Failure);
        advance(Duration::from_secs(37)).await;
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.primary_replica_idx, 0);
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.latency, Duration::from_millis(15));
        assert!(metrics(&downloader, "local").await.deprioritized);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_distant_healthy_copy_does_not_displace_feasible_impaired_copies() {
        let (downloader, script) = scripted_downloader([("local", 0, 10, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for (replica, millis) in [("local", 10), ("peer", 60), ("third", 150)] {
            seed_latency(&downloader, replica, millis);
        }
        for replica in ["local", "peer"] {
            record_outcome(&downloader, replica, Outcome::Failure);
        }
        let output = fetch(&downloader, &["local", "peer", "third"]).await;
        assert_eq!(output.used_replica_idx, 0);
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn error_in_one_copy_does_not_cancel_an_existing_viable_copy() {
        let (downloader, script) = scripted_downloader([
            ("local", 0, 40, false),
            ("peer", 0, 1, true),
            ("third", 0, 50, false),
        ]);
        for (replica, millis) in [("local", 10), ("peer", 20), ("third", 30)] {
            seed_latency(&downloader, replica, millis);
        }
        let output = fetch(&downloader, &["local", "peer", "third"]).await;
        assert_eq!(output.used_replica_idx, 0);
        assert_eq!(output.latency, Duration::from_millis(40));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert!(metrics(&downloader, "peer").await.deprioritized);
        assert_eq!(
            model(&downloader, "peer").request.tail(4),
            Some(Duration::from_millis(20))
        );
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_rescue_does_not_cancel_the_primarys_body_hedge() {
        let (downloader, script) = scripted_downloader([
            ("local", 5, 1_000, false),
            ("peer", 1, 0, false),
            ("local", 0, 5, false),
        ]);
        script.service_errors.lock().insert(1, 404);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(100),
                ..DownloadLimits::default()
            })
            .unwrap();
        seed(&downloader, "local", Sample::from_millis(10, 4, 40));
        seed_latency(&downloader, "peer", 60);
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 0);
        assert!(output.hedged);
        assert_eq!(output.latency, Duration::from_millis(50));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fallback_with_too_little_time_does_not_poison_its_health() {
        let (downloader, script) =
            scripted_downloader([("local", 0, 99, true), ("peer", 0, 5, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 99);
        seed_latency(&downloader, "peer", 100);
        assert!(
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default())
                .await
                .is_err()
        );
        assert!(!metrics(&downloader, "peer").await.deprioritized);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn admission_and_unstarted_expiry_do_not_affect_backend_health() {
        let (downloader, script) = scripted_downloader([]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 1,
                max_inflight_bytes: 4,
                download_timeout: Duration::from_millis(10),
                ..DownloadLimits::default()
            })
            .unwrap();
        let permit = downloader
            .admission()
            .try_acquire(Priority::Normal, 4)
            .unwrap();
        let result = fetch_with_config(&downloader, &["local"], &S3RequestConfig::default()).await;
        assert!(matches!(result, Err(DownloadError::AdmissionTimeout)));
        let result = super::ReplicaOperation {
            scheduler: &downloader.scheduler,
            replica: &ReplicaName::new("local").unwrap(),
            bytes: 4,
            model: model(&downloader, "local"),
            timeline: &RequestTimeline::default(),
            deadline: &ReplicaDeadline::new(tokio::time::Instant::now()),
            unmeasured: Duration::from_millis(5),
            has_escape_peers: false,
            probe: None,
        }
        .execute(Some(super::CopyPermit::from_global(permit)), async |_| {
            unreachable!("expired before dispatch")
        })
        .await;
        assert!(matches!(
            result,
            Err(super::AcquireError::Download(DownloadError::Timeout { .. }))
        ));
        assert_eq!(script.requests.load(Ordering::SeqCst), 0);
        let local = metrics(&downloader, "local").await;
        assert!(!local.deprioritized);
        assert_eq!(local.consecutive_failures, 0);
        assert!(local.error_rate.abs() < f64::EPSILON);
        assert!(
            downloader
                .admission()
                .try_acquire(Priority::Normal, 4)
                .is_some()
        );
    }
    #[tokio::test(start_paused = true)]
    async fn widespread_overload_limits_extra_attempts_but_keeps_initial_reads() {
        let (downloader, script) = scripted_downloader([
            ("local", 1, 0, false),
            ("peer", 1, 0, false),
            ("third", 1, 0, false),
        ]);
        script
            .service_errors
            .lock()
            .extend((0..3).map(|index| (index, 503)));
        for replica in ["local", "peer", "third"] {
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        for _ in 0..2 {
            assert!(matches!(
                fetch_with_config(
                    &downloader,
                    &["local", "peer", "third"],
                    &S3RequestConfig::default()
                )
                .await,
                Err(DownloadError::Overloaded(_))
            ));
        }
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cross_copy_hedge_has_one_sdk_attempt_while_the_primary_can_finish() {
        let (downloader, script) =
            scripted_downloader([("local", 0, 40, false), ("peer", 1, 0, false)]);
        seed_latency(&downloader, "local", 10);
        seed_latency(&downloader, "peer", 20);
        script.service_errors.lock().insert(1, 503);
        let config = S3RequestConfig {
            max_attempts: Some(3),
            initial_backoff: Some(Duration::from_millis(1)),
            max_backoff: Some(Duration::from_millis(1)),
            ..S3RequestConfig::default()
        };
        let output = fetch_with_config(&downloader, &["local", "peer"], &config)
            .await
            .unwrap();
        assert_eq!(output.used_replica_idx, 0);
        assert!(output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn recovery_probe_cannot_take_the_working_copys_only_admission_slot() {
        let (downloader, script) = scripted_downloader([("peer", 0, 5, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 1,
                max_inflight_bytes: 4,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 3);
        seed_latency(&downloader, "peer", 5);
        record_outcome(&downloader, "local", Outcome::Failure);
        advance(Duration::from_secs(37)).await;
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.primary_replica_idx, 1);
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.latency, Duration::from_millis(5));
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_probe_denied_admission_can_use_the_next_opportunity() {
        let (downloader, script) =
            scripted_downloader([("peer", 0, 5, false), ("local", 0, 3, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 2,
                max_inflight_bytes: 8,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 3);
        seed_latency(&downloader, "peer", 5);
        record_outcome(&downloader, "local", Outcome::Failure);
        advance(Duration::from_secs(37)).await;

        let occupied = downloader
            .admission()
            .try_acquire(Priority::Normal, 4)
            .unwrap();
        assert_eq!(
            fetch(&downloader, &["local", "peer"])
                .await
                .used_replica_idx,
            1
        );
        drop(occupied);

        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.primary_replica_idx, 0);
        assert_eq!(output.used_replica_idx, 0);
        assert_eq!(output.latency, Duration::from_millis(3));
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_copies_that_never_start_are_not_reported_as_hedges() {
        let (downloader, script) = scripted_downloader([("local", 0, 90, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 1,
                max_inflight_bytes: 4,
                download_timeout: Duration::from_millis(100),
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 10);
        seed_latency(&downloader, "peer", 20);
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 0);
        assert!(!output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn primary_latency_does_not_consume_a_fallbacks_reserved_time() {
        let (downloader, script) =
            scripted_downloader([("local", 0, 1000, false), ("peer", 0, 150, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(500),
                replica_timeout: Duration::from_millis(500),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 400);
        seed_latency(&downloader, "peer", 150);
        record_outcome(&downloader, "peer", Outcome::Failure);
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 1);
        assert!(output.latency < Duration::from_millis(500));
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn malformed_response_falls_back_and_deprioritizes_its_replica() {
        let (downloader, script) =
            scripted_downloader([("local", 1, 2, false), ("peer", 1, 2, false)]);
        script.service_errors.lock().insert(0, 206);
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert!(metrics(&downloader, "local").await.deprioritized);
    }

    #[tokio::test(start_paused = true)]
    async fn missing_replicas_do_not_hide_backend_failures() {
        for missing in [&[0][..], &[1][..], &[0, 1][..]] {
            let (downloader, script) =
                scripted_downloader([("local", 1, 1, true), ("peer", 1, 1, true)]);
            spend_retry_budget(&downloader);
            script
                .service_errors
                .lock()
                .extend(missing.iter().map(|index| (*index, 404)));
            let result =
                fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default())
                    .await;
            if missing.len() == 2 {
                assert!(matches!(result, Err(DownloadError::NoSuchKey)));
            } else {
                assert!(
                    matches!(result, Err(DownloadError::BodyStreaming(_))),
                    "{result:?}"
                );
            }
            assert_eq!(script.requests.load(Ordering::SeqCst), 2);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[rstest]
    #[case::miss(404)]
    #[case::range(416)]
    #[tokio::test(start_paused = true)]
    async fn overload_retry_denial_does_not_report_a_partial_miss_or_range_error(
        #[case] status: u16,
    ) {
        let (downloader, script) = scripted_downloader([
            ("local", 1, 0, false),
            ("local", 1, 0, false),
            ("peer", 1, 0, false),
        ]);
        script
            .service_errors
            .lock()
            .extend((0..3).map(|index| (index, status)));
        for replica in ["local", "peer"] {
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        downloader.budget().try_retry().unwrap().start();
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::Overloaded(_))),
            "{result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);

        advance(Duration::from_secs(1)).await;
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        if status == 404 {
            assert!(
                matches!(result, Err(DownloadError::NoSuchKey)),
                "{result:?}"
            );
        } else {
            assert!(
                matches!(result, Err(DownloadError::RangeNotSatisfied { .. })),
                "{result:?}"
            );
        }
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn denied_rescue_does_not_mask_the_active_copys_timeout() {
        let (downloader, script) = scripted_downloader([("local", 200, 0, false)]);
        let download_timeout = Duration::from_millis(100);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout,
                replica_timeout: download_timeout,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for replica in ["local", "peer"] {
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        downloader.budget().try_retry().unwrap().start();
        let start = tokio::time::Instant::now();
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::Timeout { ref replica, timeout })
                if &**replica == "local" && timeout == download_timeout),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), download_timeout);
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn download_expiry_records_timeouts_for_copies_given_enough_time() {
        let (downloader, script) = scripted_downloader([
            ("local", 1000, 0, false),
            ("peer", 1000, 0, false),
            ("third", 1000, 0, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(100),
                replica_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for (replica, latency) in [("local", 3), ("peer", 5), ("third", 6)] {
            seed_latency(&downloader, replica, latency);
        }
        let result = fetch_with_config(
            &downloader,
            &["local", "peer", "third"],
            &S3RequestConfig::default(),
        )
        .await;
        assert!(matches!(result, Err(DownloadError::Timeout { .. })));
        for replica in ["local", "peer", "third"] {
            assert!(
                metrics(&downloader, replica).await.deprioritized,
                "{replica}"
            );
        }
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_timeouts_preserve_backend_failures() {
        for peer_latency in [5, 150] {
            let (downloader, script) =
                scripted_downloader([("local", 0, 2, true), ("peer", 200, 0, false)]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    download_timeout: Duration::from_millis(100),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed_latency(&downloader, "local", 2);
            seed_latency(&downloader, "peer", peer_latency);
            let start = tokio::time::Instant::now();
            let result =
                fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default())
                    .await;
            assert!(
                matches!(result, Err(DownloadError::BodyStreaming(_))),
                "{result:?}"
            );
            assert_eq!(start.elapsed(), Duration::from_millis(100));
            assert_eq!(script.requests.load(Ordering::SeqCst), 2);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_can_succeed_despite_a_historical_tail_beyond_the_deadline() {
        let (downloader, script) =
            scripted_downloader([("local", 0, 2, true), ("peer", 5, 0, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 2);
        seed_latency(&downloader, "peer", 150);
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.latency, Duration::from_millis(7));
        assert_eq!(output.piece.data, Bytes::from_static(b"data"));
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    /// A fallback waits for admission while it could still finish in time; a body retry
    /// against the same replica does not wait.
    #[tokio::test(start_paused = true)]
    async fn fallback_admission_timeout_preserves_backend_failure_but_overrides_missing() {
        let download_timeout = Duration::from_millis(100);
        // The peer's 5 ms reads must start 5 ms before the download deadline.
        let latest_start = Duration::from_millis(95);
        for (replicas, missing, elapsed) in [
            (&["local", "peer"][..], false, latest_start),
            (&["local", "peer"], true, latest_start),
            (&["local"], false, Duration::from_millis(2)),
        ] {
            let (downloader, script) = scripted_downloader([("local", 2, 0, true)]);
            if missing {
                script.service_errors.lock().insert(0, 404);
            }
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    download_timeout,
                    max_inflight_requests: 1,
                    max_inflight_bytes: 4,
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed_latency(&downloader, "local", 2);
            seed_latency(&downloader, "peer", 5);
            let start = tokio::time::Instant::now();
            let read = async {
                let result =
                    fetch_with_config(&downloader, replicas, &S3RequestConfig::default()).await;
                assert_eq!(start.elapsed(), elapsed);
                result
            };
            let competing_read = async {
                sleep(Duration::from_millis(1)).await;
                let permit = downloader
                    .admission()
                    .acquire(
                        Priority::Normal,
                        4,
                        start + download_timeout,
                        Some(download_timeout),
                    )
                    .await
                    .unwrap();
                sleep(download_timeout).await;
                drop(permit);
            };
            let (result, ()) = tokio::join!(read, competing_read);
            if missing {
                assert!(
                    matches!(result, Err(DownloadError::AdmissionTimeout)),
                    "{result:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(DownloadError::BodyStreaming(_))),
                    "{result:?}"
                );
            }
            assert_eq!(script.requests.load(Ordering::SeqCst), 1);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
            assert!(
                downloader
                    .admission()
                    .try_acquire(Priority::Normal, 4)
                    .is_some()
            );
        }
    }

    /// Behind a standing queue, a read far from its deadline waits only as long as it is
    /// expected to take (capped at `replica_timeout`), or long enough not to shed short
    /// reads. Another replica's copy would wait in the same queue, so it does not fall back.
    #[tokio::test(start_paused = true)]
    async fn a_read_behind_a_standing_queue_gives_up_long_before_a_distant_deadline() {
        let replica_timeout = Duration::from_secs(5);
        for (latency, waited) in [
            (5, MIN_WAIT),
            (150, Duration::from_millis(150)),
            (12_000, replica_timeout),
        ] {
            let (downloader, _) = scripted_downloader([]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout,
                    download_timeout: Duration::from_secs(30),
                    max_inflight_requests: 1,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for replica in ["bucket", "peer"] {
                seed_latency(&downloader, replica, latency);
            }
            let held = downloader
                .admission()
                .try_acquire(Priority::Normal, 4)
                .unwrap();
            let far = tokio::time::Instant::now() + Duration::from_secs(60);
            // Hand off once at 50 ms so the queue stands continuously for BURST_WINDOW (100 ms)
            // while head_wait stays 50 ms (< MIN_WAIT), verifying the standing-queue wait cap.
            let mut w1 = std::pin::pin!(async {
                let _p = downloader
                    .admission()
                    .acquire(Priority::Normal, 4, far, Some(Duration::from_secs(60)))
                    .await
                    .unwrap();
                sleep(Duration::from_secs(60)).await;
            });
            let mut w2 = std::pin::pin!(async {
                sleep(Duration::from_millis(50)).await;
                let _p = downloader
                    .admission()
                    .acquire(Priority::Normal, 4, far, Some(Duration::from_secs(60)))
                    .await
                    .unwrap();
                sleep(Duration::from_secs(60)).await;
            });
            let releaser = async {
                sleep(Duration::from_millis(50)).await;
                drop(held);
                std::future::pending::<()>().await;
            };
            let read = async {
                sleep(Duration::from_millis(100)).await;
                let start = tokio::time::Instant::now();
                let result = fetch_with_config(
                    &downloader,
                    &["bucket", "peer"],
                    &S3RequestConfig::default(),
                )
                .await;
                (result, start.elapsed())
            };
            let (result, elapsed) = tokio::select! {
                biased;
                read = read => read,
                () = &mut w1 => unreachable!("slot stays held"),
                () = &mut w2 => unreachable!("slot stays held"),
                () = releaser => unreachable!(),
            };
            assert!(matches!(result, Err(DownloadError::AdmissionTimeout)));
            assert_eq!(elapsed, waited, "{latency}ms");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queueing_waits_while_full_replica_timeout_remains() {
        let replica_timeout = Duration::from_secs(5);
        let download_timeout = Duration::from_secs(10);
        for tail_ms in [8_000, 12_000] {
            let (downloader, script) = scripted_downloader([("bucket", 4_900, 0, false)]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout,
                    download_timeout,
                    max_inflight_requests: 1,
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            seed_latency(&downloader, "bucket", tail_ms);
            let held = downloader
                .admission()
                .try_acquire(Priority::Normal, 4)
                .unwrap();
            let start = tokio::time::Instant::now();
            let result =
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
            assert!(
                matches!(result, Err(DownloadError::AdmissionTimeout)),
                "tail={tail_ms}ms: {result:?}"
            );
            assert_eq!(
                start.elapsed(),
                download_timeout.saturating_sub(replica_timeout),
                "tail={tail_ms}ms"
            );

            let (output, ()) = tokio::join!(fetch(&downloader, &["bucket"]), async move {
                sleep(Duration::from_secs(4)).await;
                drop(held);
            });
            assert_eq!(
                output.latency,
                Duration::from_millis(8_900),
                "tail={tail_ms}ms"
            );
            assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn completed_header_stalls_do_not_disable_future_hedges() {
        let (downloader, script) = scripted_downloader([
            ("bucket", 1000, 90, false),
            ("bucket", 1000, 90, false),
            ("bucket", 10, 90, false),
        ]);
        let replica = ReplicaName::new("bucket").unwrap();
        for _ in 0..50 {
            seed(&downloader, "bucket", Sample::from_millis(10, 4, 90));
        }
        spend_hedge_credit(&downloader, &replica);
        let first = fetch(&downloader, &["bucket"]).await;
        assert!(!first.hedged);
        advance(Duration::from_secs(1)).await;
        for _ in 0..20 {
            downloader.budget().observe_success();
        }
        let second = fetch(&downloader, &["bucket"]).await;
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert!(second.hedged);
        assert_eq!(
            second.hedge,
            Some(Hedge {
                phase: HedgePhase::FirstByte,
                same_replica: true,
                won: true,
            })
        );
        // The hedge waits 1.25 times the 10 ms p95, rounded up to the timer's millisecond.
        assert_eq!(second.latency, Duration::from_millis(113));
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_health_uses_uncapped_predictions() {
        let downloader = downloader([("bucket", 10, 400, false)])
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for _ in 0..50 {
            seed(&downloader, "bucket", Sample::from_millis(10, 4, 40));
        }
        seed(&downloader, "bucket", Sample::from_millis(10, 4, 400));
        let result = fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
        assert!(matches!(result, Err(DownloadError::Timeout { .. })));
        let observed = metrics(&downloader, "bucket").await;
        assert_eq!(observed.consecutive_failures, 0, "{observed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_overloaded_peer_does_not_block_a_same_replica_hedge() {
        let (downloader, script) =
            scripted_downloader([("local", 1000, 0, false), ("local", 10, 0, false)]);
        seed_latency(&downloader, "local", 10);
        seed_latency(&downloader, "peer", 10);
        record_outcome(&downloader, "peer", Outcome::Overload);

        let output = fetch(&downloader, &["local", "peer"]).await;
        assert_eq!(output.latency, Duration::from_millis(20));
        assert_eq!(output.used_replica_idx, 0);
        assert!(output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn hedging_prefers_an_eligible_untried_peer_to_the_primary() {
        let (downloader, script) =
            scripted_downloader([("local", 1000, 0, false), ("other", 10, 0, false)]);
        for replica in ["local", "peer", "other"] {
            seed_latency(&downloader, replica, 10);
        }
        record_outcome(&downloader, "peer", Outcome::Overload);
        for _ in 0..2 {
            record_outcome(&downloader, "other", Outcome::Failure);
        }

        let output = fetch(&downloader, &["local", "peer", "other"]).await;
        assert_eq!(output.latency, Duration::from_millis(20));
        assert_eq!(output.used_replica_idx, 2);
        assert!(output.hedged);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn hedges_skip_peers_that_cannot_finish_within_the_download_or_replica_timeout() {
        for limits in [
            DownloadLimits {
                download_timeout: Duration::from_millis(500),
                ..DownloadLimits::default()
            },
            DownloadLimits {
                replica_timeout: Duration::from_millis(500),
                ..DownloadLimits::default()
            },
        ] {
            let (downloader, script) =
                scripted_downloader([("local", 1_000, 0, false), ("local", 10, 0, false)]);
            let downloader = downloader.with_test_limits(limits).unwrap();
            seed_latency(&downloader, "local", 10);
            seed_latency(&downloader, "distant", 2_000);
            let output = fetch(&downloader, &["local", "distant"]).await;
            assert_eq!(output.used_replica_idx, 0);
            assert!(output.hedged);
            assert_eq!(output.latency, Duration::from_millis(20));
            assert_eq!(script.requests.load(Ordering::SeqCst), 2);
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unbounded_max_attempts_override_is_clamped_before_sdk_execution() {
        let (downloader, script) = scripted_downloader([("bucket", 0, 0, false)]);
        let config = S3RequestConfig {
            max_attempts: Some(u32::MAX),
            operation_attempt_timeout: Some(Duration::from_millis(u64::MAX)),
            ..S3RequestConfig::default()
        };
        let output = fetch_with_config(&downloader, &["bucket"], &config)
            .await
            .unwrap();
        assert_eq!(output.piece.data, Bytes::from_static(b"data"));
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn rescues_skip_destinations_that_become_infeasible_after_scheduling() {
        for (degraded_ms, scheduled_overloaded, fire_overloaded, launches) in [
            (60_000, false, false, false),
            (60_000, true, true, false),
            (300, false, false, false),
            (300, false, true, false),
            (300, true, true, true),
        ] {
            let (downloader, script) = scripted_downloader([
                ("local", 0, 1_000, false),
                ("peer", 0, 1_000, false),
                ("third", 0, 150, false),
            ]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(500),
                    download_timeout: Duration::from_millis(500),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for (replica, millis) in [("local", 10), ("peer", 60), ("third", 150)] {
                seed_latency(&downloader, replica, millis);
            }
            if scheduled_overloaded {
                record_outcome(&downloader, "third", Outcome::Overload);
            }
            let config = S3RequestConfig::default();
            let (result, ()) = tokio::join!(
                fetch_with_config(&downloader, &["local", "peer", "third"], &config),
                async {
                    sleep(Duration::from_millis(150)).await;
                    for _ in 0..4 {
                        seed_latency(&downloader, "third", degraded_ms);
                    }
                    if fire_overloaded {
                        record_outcome(&downloader, "third", Outcome::Overload);
                    }
                    let tail = model(&downloader, "third").request.tail(4).unwrap();
                    assert!(
                        tail >= Duration::from_millis(degraded_ms),
                        "third must reflect its degraded tail before launch: {tail:?}"
                    );
                }
            );
            if launches {
                assert_eq!(result.unwrap().used_replica_idx, 2);
                assert_eq!(script.requests.load(Ordering::SeqCst), 3);
            } else {
                assert!(
                    matches!(result, Err(DownloadError::Timeout { .. })),
                    "degraded: {degraded_ms}ms, scheduled_overloaded: {scheduled_overloaded}, fire_overloaded: {fire_overloaded}: {result:?}"
                );
                assert_eq!(
                    script.requests.load(Ordering::SeqCst),
                    2,
                    "degraded: {degraded_ms}ms, scheduled_overloaded: {scheduled_overloaded}, fire_overloaded: {fire_overloaded}"
                );
            }
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_overloaded_rescue_keeps_its_schedule_time_budget_after_overload_expires() {
        let (downloader, script) = scripted_downloader([
            ("local", 0, 4_000, false),
            ("peer", 0, 4_000, false),
            ("third", 0, 500, false),
        ]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                replica_timeout: Duration::from_secs(3),
                download_timeout: Duration::from_secs(3),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for replica in ["local", "peer", "third"] {
            seed_latency(&downloader, replica, 1_500);
        }
        // Overloaded at schedule time, so third is staggered to 2 s (1 s remaining < 1.5 s tail).
        // Overload expires after 1 s, before the rescue fires, yet the rescue still launches.
        record_outcome(&downloader, "third", Outcome::Overload);
        let output = fetch(&downloader, &["local", "peer", "third"]).await;
        assert_eq!(output.used_replica_idx, 2);
        assert_eq!(output.latency, Duration::from_millis(2_500));
        assert_eq!(script.requests.load(Ordering::SeqCst), 3);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn post_header_replica_timeouts_deprioritize_replicas_with_anticorrelated_phases() {
        for (first_byte_ms, replica_timeout_ms, deprioritized) in
            [(50, 500, true), (300, 500, true), (50, 300, false)]
        {
            let (downloader, script) =
                scripted_downloader([("bucket", first_byte_ms, 1_000, false)]);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    replica_timeout: Duration::from_millis(replica_timeout_ms),
                    download_timeout: Duration::from_secs(1),
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for _ in 0..4 {
                seed(&downloader, "bucket", Sample::from_millis(300, 4, 50));
                seed(&downloader, "bucket", Sample::from_millis(50, 4, 300));
            }
            let replica_model = model(&downloader, "bucket");
            assert_eq!(
                replica_model.request.tail(4),
                Some(Duration::from_millis(350))
            );
            assert_eq!(
                replica_model.first_byte.tail(4).unwrap() + replica_model.body.tail(4).unwrap(),
                Duration::from_millis(600)
            );
            let result =
                fetch_with_config(&downloader, &["bucket"], &S3RequestConfig::default()).await;
            assert!(
                matches!(result, Err(DownloadError::Timeout { .. })),
                "{result:?}"
            );
            let observed = metrics(&downloader, "bucket").await;
            assert_eq!(
                observed.deprioritized, deprioritized,
                "first_byte: {first_byte_ms}ms, replica_timeout: {replica_timeout_ms}ms"
            );
            assert_eq!(observed.consecutive_failures, u32::from(deprioritized));
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn overload_fallback_does_not_burn_retry_credit_without_admission() {
        for missing in [false, true] {
            let (downloader, script) = scripted_downloader([("local", 2, 0, true)]);
            if missing {
                script.service_errors.lock().insert(0, 404);
            }
            let download_timeout = Duration::from_millis(100);
            let downloader = downloader
                .with_test_limits(DownloadLimits {
                    download_timeout,
                    max_inflight_requests: 1,
                    max_inflight_bytes: 4,
                    hedge_budget_percent: 0,
                    ..DownloadLimits::default()
                })
                .unwrap();
            for replica in ["local", "peer"] {
                seed_latency(&downloader, replica, 5);
                record_outcome(&downloader, replica, Outcome::Overload);
            }
            let start = tokio::time::Instant::now();
            let competing_read = async {
                sleep(Duration::from_millis(1)).await;
                let permit = downloader
                    .admission()
                    .acquire(
                        Priority::Normal,
                        4,
                        start + download_timeout,
                        Some(download_timeout),
                    )
                    .await
                    .unwrap();
                sleep(download_timeout).await;
                drop(permit);
            };
            let config = S3RequestConfig::default();
            let (result, ()) = tokio::join!(
                fetch_with_config(&downloader, &["local", "peer"], &config),
                competing_read
            );
            if missing {
                assert!(
                    matches!(result, Err(DownloadError::AdmissionTimeout)),
                    "{result:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(DownloadError::BodyStreaming(_))),
                    "{result:?}"
                );
            }
            assert_eq!(script.requests.load(Ordering::SeqCst), 1);
            assert!(
                downloader.budget().try_retry().is_some(),
                "missing: {missing}: retry credit must not be burned without admission"
            );
            assert_eq!(script.active.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn overload_rescue_does_not_burn_retry_credit_without_admission() {
        let (downloader, script) = scripted_downloader([("local", 200, 0, false)]);
        let download_timeout = Duration::from_millis(100);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                download_timeout,
                replica_timeout: download_timeout,
                max_inflight_requests: 1,
                max_inflight_bytes: 4,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        for replica in ["local", "peer"] {
            seed_latency(&downloader, replica, 10);
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        let result =
            fetch_with_config(&downloader, &["local", "peer"], &S3RequestConfig::default()).await;
        assert!(
            matches!(result, Err(DownloadError::Timeout { ref replica, .. }) if &**replica == "local"),
            "{result:?}"
        );
        assert_eq!(script.requests.load(Ordering::SeqCst), 1);
        assert!(
            downloader.budget().try_retry().is_some(),
            "retry credit must not be burned by a rescue without admission"
        );
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_probe_backup_uses_reserved_admission_during_widespread_overload() {
        let (downloader, script) =
            scripted_downloader([("local", 5, 1_000, false), ("peer", 0, 5, false)]);
        let downloader = downloader
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 2,
                max_inflight_bytes: 8,
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            })
            .unwrap();
        seed_latency(&downloader, "local", 3);
        seed_latency(&downloader, "peer", 5);
        record_outcome(&downloader, "local", Outcome::Failure);
        advance(Duration::from_secs(37)).await;
        let (output, ()) = tokio::join!(fetch(&downloader, &["local", "peer"]), async {
            sleep(Duration::from_millis(1)).await;
            for replica in ["local", "peer"] {
                record_outcome(&downloader, replica, Outcome::Overload);
            }
        });
        assert_eq!(output.primary_replica_idx, 0);
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(script.requests.load(Ordering::SeqCst), 2);
        assert_eq!(script.active.load(Ordering::SeqCst), 0);
    }

    #[derive(Debug)]
    struct CompleteAfterTimer {
        requests: Arc<AtomicUsize>,
        primary_missing: bool,
        budget: Arc<std::sync::OnceLock<crate::object_store::budget::AttemptBudget>>,
        hedge_replica: Option<ReplicaName>,
        saw_credit_spent: Arc<std::sync::atomic::AtomicBool>,
    }

    impl HttpConnector for CompleteAfterTimer {
        fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
            let request_idx = self.requests.fetch_add(1, Ordering::SeqCst);
            let primary_missing = self.primary_missing;
            let budget = self.budget.clone();
            let hedge_replica = self.hedge_replica.clone();
            let saw_credit_spent = self.saw_credit_spent.clone();
            let start = tokio::time::Instant::now();
            HttpConnectorFuture::new(async move {
                if request_idx == 0 {
                    // Return Pending on the first poll after the timer fires so the follow-up is
                    // pushed unpolled, then finish on the next poll before it can start.
                    let mut armed = false;
                    std::future::poll_fn(|_| {
                        if tokio::time::Instant::now() > start {
                            if armed {
                                return std::task::Poll::Ready(());
                            }
                            armed = true;
                        }
                        std::task::Poll::Pending
                    })
                    .await;
                    let budget = budget.get().expect("budget initialized");
                    let spent = match &hedge_replica {
                        Some(replica) => budget.try_hedge(replica).is_none(),
                        None => budget.try_retry().is_none(),
                    };
                    saw_credit_spent.store(spent, Ordering::SeqCst);
                    if primary_missing {
                        return Ok(HttpResponse::new(
                            404.try_into().unwrap(),
                            SdkBody::from("<Error><Code>NoSuchKey</Code></Error>"),
                        ));
                    }
                }
                let mut response =
                    HttpResponse::new(206.try_into().unwrap(), SdkBody::from("data"));
                response
                    .headers_mut()
                    .insert("content-range", "bytes 0-3/4");
                response.headers_mut().insert("content-length", "4");
                Ok(response)
            })
        }
    }

    fn complete_after_timer_downloader(
        primary_missing: bool,
        limits: DownloadLimits,
        hedge_replica: Option<&str>,
    ) -> (
        S3Downloader,
        Arc<AtomicUsize>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let requests = Arc::new(AtomicUsize::new(0));
        let budget = Arc::new(std::sync::OnceLock::new());
        let saw_credit_spent = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let downloader = downloader_with_connector(CompleteAfterTimer {
            requests: requests.clone(),
            primary_missing,
            budget: budget.clone(),
            hedge_replica: hedge_replica.map(|name| ReplicaName::new(name).unwrap()),
            saw_credit_spent: saw_credit_spent.clone(),
        })
        .with_test_limits(limits)
        .unwrap();
        budget.set(downloader.budget().clone()).unwrap();
        (downloader, requests, saw_credit_spent)
    }

    #[tokio::test(start_paused = true)]
    async fn unpolled_hedge_refunds_credit_and_omits_outcome() {
        struct Case {
            primary_missing: bool,
            overload_peer: bool,
            expected_used: usize,
            expected_requests: usize,
            hedge_target: &'static str,
        }

        for case in [
            Case {
                primary_missing: false,
                overload_peer: false,
                expected_used: 0,
                expected_requests: 1,
                hedge_target: "peer",
            },
            Case {
                primary_missing: true,
                overload_peer: true,
                expected_used: 1,
                expected_requests: 2,
                hedge_target: "local",
            },
        ] {
            let (downloader, requests, saw_credit_spent) = complete_after_timer_downloader(
                case.primary_missing,
                DownloadLimits::default(),
                Some(case.hedge_target),
            );
            for replica in ["local", "peer"] {
                seed_latency(&downloader, replica, 10);
            }
            if case.overload_peer {
                record_outcome(&downloader, "peer", Outcome::Overload);
            }
            let output = fetch(&downloader, &["local", "peer"]).await;
            assert!(
                saw_credit_spent.load(Ordering::SeqCst),
                "primary_missing: {}: follow-up hedge must have spent credit before primary finished",
                case.primary_missing
            );
            assert_eq!(requests.load(Ordering::SeqCst), case.expected_requests);
            assert_eq!(output.used_replica_idx, case.expected_used);
            assert!(!output.hedged);
            assert_eq!(output.hedge, None);
            assert!(
                downloader
                    .budget()
                    .try_hedge(&ReplicaName::new(case.hedge_target).unwrap())
                    .is_some(),
                "primary_missing: {}: unpolled hedge must refund its credit",
                case.primary_missing
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn unpolled_overload_rescue_refunds_retry_credit() {
        let (downloader, requests, saw_credit_spent) = complete_after_timer_downloader(
            false,
            DownloadLimits {
                download_timeout: Duration::from_millis(100),
                replica_timeout: Duration::from_millis(100),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            None,
        );
        for replica in ["local", "peer"] {
            seed_latency(&downloader, replica, 10);
            record_outcome(&downloader, replica, Outcome::Overload);
        }
        let output = fetch(&downloader, &["local", "peer"]).await;
        assert!(
            saw_credit_spent.load(Ordering::SeqCst),
            "overload rescue must have spent retry credit before primary finished"
        );
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(output.used_replica_idx, 0);
        assert!(!output.hedged);
        assert!(downloader.budget().try_retry().is_some());
    }

    const CRC_123456789: Checksum = Checksum::Crc64Nvme(0xae8b_1486_0a79_9888);
    const B64_123456789: &str = "rosUhgp5mIg=";

    fn pending_sdk_body() -> SdkBody {
        SdkBody::from_body_1_x(StreamBody::new(stream::pending::<
            Result<Frame<Bytes>, io::Error>,
        >()))
    }

    async fn eval_read_response_output(
        range: Range<u64>,
        object_size: Option<u64>,
        checksum: Option<Checksum>,
        output: GetObjectOutput,
    ) -> Result<super::ObjectPiece, DownloadError> {
        let bucket = ReplicaName::new("bucket").unwrap();
        let object = ObjectKey::new("object").unwrap();
        read_response(
            ResponseTarget {
                bucket: &bucket,
                object: &object,
                range: &range,
                object_size,
                checksum,
            },
            output,
            None,
            |_| {},
            |_| {},
        )
        .await
    }

    #[rstest]
    #[case::no_header(Some(9), Some(CRC_123456789), None)]
    #[case::matching_header(Some(9), Some(CRC_123456789), Some(B64_123456789))]
    #[case::multipart_header(Some(9), Some(CRC_123456789), Some("rosUhgp5mIg=-2"))]
    #[case::undecodable_header(Some(9), Some(CRC_123456789), Some("not-base64"))]
    #[case::unverified_size_mismatch(Some(8), None, Some(B64_123456789))]
    #[tokio::test]
    async fn read_response_accepts_checksum_headers_and_preserves_unverified_size(
        #[case] expected_size: Option<u64>,
        #[case] checksum: Option<Checksum>,
        #[case] header_crc: Option<&str>,
    ) {
        let output = GetObjectOutput::builder()
            .content_range("bytes 0-8/9")
            .set_checksum_crc64_nvme(header_crc.map(str::to_owned))
            .body(ByteStream::from_static(b"123456789"))
            .build();
        let piece = eval_read_response_output(0..16, expected_size, checksum, output)
            .await
            .unwrap();
        assert_eq!(
            (
                piece.data.as_ref(),
                piece.object_size,
                piece.verified_checksum,
            ),
            (&b"123456789"[..], 9, None)
        );
    }

    #[rstest]
    #[case::header_mismatch(0..16, "bytes 0-8/9".to_owned(), Some(9), Some("AAAAAAAAAAA="), |e: &DownloadError| matches!(e, DownloadError::Conflict))]
    #[case::size_mismatch(0..16, "bytes 0-8/9".to_owned(), Some(8), None, |e: &DownloadError| matches!(e, DownloadError::Conflict))]
    #[case::oversized_before_header(
        0..PAGE_SIZE,
        format!("bytes 0-{}/{}", PAGE_SIZE - 1, PAGE_SIZE + 1),
        None,
        Some("AAAAAAAAAAA="),
        |e: &DownloadError| matches!(e, DownloadError::ObjectTooLarge { object_size, max_object_size: PAGE_SIZE } if *object_size == PAGE_SIZE + 1)
    )]
    #[case::partial_range(0..16, "bytes 0-15/32".to_owned(), None, Some("AAAAAAAAAAA="), |e: &DownloadError| matches!(e, DownloadError::InvalidObjectState(_)))]
    #[case::nonzero_start(1..9, "bytes 1-8/9".to_owned(), Some(9), Some("AAAAAAAAAAA="), |e: &DownloadError| matches!(e, DownloadError::InvalidObjectState(_)))]
    #[tokio::test(start_paused = true)]
    async fn read_response_rejects_checksum_errors_before_streaming(
        #[case] range: Range<u64>,
        #[case] content_range: String,
        #[case] expected_size: Option<u64>,
        #[case] header_crc: Option<&str>,
        #[case] check: fn(&DownloadError) -> bool,
    ) {
        let output = GetObjectOutput::builder()
            .content_range(content_range)
            .set_checksum_crc64_nvme(header_crc.map(str::to_owned))
            .body(ByteStream::new(pending_sdk_body()))
            .build();
        let err = timeout(
            Duration::from_millis(1),
            eval_read_response_output(range, expected_size, Some(CRC_123456789), output),
        )
        .await
        .expect("must fail before reading body")
        .unwrap_err();
        assert!(check(&err), "{err:?}");
    }

    #[derive(Debug)]
    struct QueuedConnector {
        responses: Mutex<VecDeque<(&'static str, HttpResponse)>>,
        ranges_seen: Arc<Mutex<Vec<String>>>,
    }

    impl HttpConnector for QueuedConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let range = request.headers().get("range").expect("range header");
            self.ranges_seen.lock().push(range.to_owned());
            let (bucket, response) = self.responses.lock().pop_front().expect("unexpected req");
            assert!(request.uri().contains(&format!("/{bucket}/")));
            HttpConnectorFuture::new(async move { Ok(response) })
        }
    }

    fn resp_206_body(
        len: usize,
        headers: &[(&'static str, &'static str)],
        body: SdkBody,
    ) -> HttpResponse {
        let mut resp = HttpResponse::new(206.try_into().unwrap(), body);
        resp.headers_mut()
            .insert("content-range", format!("bytes 0-{}/{len}", len - 1));
        resp.headers_mut().insert("content-length", len.to_string());
        for &(name, value) in headers {
            resp.headers_mut().insert(name, value);
        }
        resp
    }

    fn resp_206(headers: &[(&'static str, &'static str)], body: &'static str) -> HttpResponse {
        resp_206_body(body.len(), headers, SdkBody::from(body))
    }

    fn s3_error_resp(status: u16, code: &str, content_range: Option<&str>) -> HttpResponse {
        let mut response = HttpResponse::new(
            status.try_into().unwrap(),
            SdkBody::from(format!("<Error><Code>{code}</Code></Error>")),
        );
        if let Some(content_range) = content_range {
            response
                .headers_mut()
                .insert("content-range", content_range.to_owned());
        }
        response
    }

    async fn download_with_checksum_config<B: Backend<Request = ()>>(
        downloader: &Downloader<B>,
        replicas: &[&str],
        object_size: Option<u64>,
        checksum: Option<Checksum>,
        config: &B::Config,
    ) -> Result<super::DownloadOutput, DownloadError> {
        let replicas =
            ReplicaList::new(replicas.iter().map(|name| ReplicaName::new(*name).unwrap())).unwrap();
        let read = super::DirectRead {
            backend: downloader.backend.as_ref(),
            config,
            replicas: super::resolve_replicas(downloader.backend.as_ref(), &replicas).unwrap(),
            prepared: &(),
        };
        let object = ObjectKey::new("chunk").unwrap();
        let range = 0..PAGE_SIZE;
        downloader
            .scheduler
            .download_prepared(
                DownloadRequest {
                    replicas: &replicas,
                    object: &object,
                    range: &range,
                    object_size,
                    checksum,
                },
                &read,
            )
            .await
    }

    async fn download_with_checksum<B: Backend<Request = ()>>(
        downloader: &Downloader<B>,
        replicas: &[&str],
        object_size: Option<u64>,
        checksum: Option<Checksum>,
    ) -> Result<super::DownloadOutput, DownloadError> {
        download_with_checksum_config(
            downloader,
            replicas,
            object_size,
            checksum,
            &B::Config::default(),
        )
        .await
    }

    #[rstest]
    #[case::zero_byte_plug_falls_back(
        vec![
            ("zone-a", s3_error_resp(416, "InvalidRange", Some("bytes */0"))),
            ("zone-b", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789")),
        ],
        true
    )]
    #[case::transit_corruption_falls_back(
        vec![
            ("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "987654321")),
            ("zone-b", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789")),
        ],
        true
    )]
    #[case::crc64nvme_takes_priority_over_crc32(
        vec![
            (
                "zone-a",
                resp_206(
                    &[
                        ("x-amz-checksum-crc32", "AV8CAQ=="),
                        ("x-amz-checksum-crc64nvme", B64_123456789),
                    ],
                    "987654321",
                ),
            ),
            ("zone-b", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789")),
        ],
        true
    )]
    #[case::wrong_length_header_falls_back(
        vec![
            ("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", "AA==")], "123456789")),
            ("zone-b", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789")),
        ],
        true
    )]
    #[case::body_mismatch_conflicts(
        vec![("zone-a", resp_206(&[], "987654321"))],
        false
    )]
    #[case::header_mismatch_conflicts(
        vec![("zone-a", resp_206_body(9, &[("x-amz-checksum-crc64nvme", "AAAAAAAAAAA=")], pending_sdk_body()))],
        false
    )]
    #[tokio::test(start_paused = true)]
    async fn s3_crc64nvme_fallback_and_conflict(
        #[case] responses: Vec<(&'static str, HttpResponse)>,
        #[case] expect_fallback: bool,
    ) {
        let ranges_seen = Arc::new(Mutex::new(Vec::new()));
        let downloader = downloader_with_connector(QueuedConnector {
            responses: Mutex::new(responses.into()),
            ranges_seen: Arc::clone(&ranges_seen),
        });
        let result = timeout(
            Duration::from_millis(50),
            download_with_checksum(
                &downloader,
                &["zone-a", "zone-b"],
                Some(9),
                Some(CRC_123456789),
            ),
        )
        .await
        .expect("must not hang on pending body");

        let expected_range = format!("bytes=0-{}", PAGE_SIZE - 1);
        if expect_fallback {
            let output = result.expect("fallback should succeed from zone-b");
            assert_eq!(
                (
                    output.used_replica_idx,
                    output.piece.data.as_ref(),
                    output.piece.verified_checksum,
                ),
                (1, &b"123456789"[..], Some(CRC_123456789))
            );
            assert_eq!(
                *ranges_seen.lock(),
                vec![expected_range.clone(), expected_range]
            );
        } else {
            assert!(matches!(result, Err(DownloadError::Conflict)), "{result:?}");
            assert_eq!(*ranges_seen.lock(), vec![expected_range]);
        }
    }

    fn zero_byte_as_missing_downloader(
        responses: Vec<(&'static str, HttpResponse)>,
    ) -> Downloader<impl Backend<Config = S3RequestConfig, Request = ()>> {
        let client = s3_client_with_connector(
            QueuedConnector {
                responses: Mutex::new(responses.into()),
                ranges_seen: Arc::new(Mutex::new(Vec::new())),
            },
            1,
        );
        Downloader::new(
            super::MapError::new(client, |err| match err {
                DownloadError::RangeNotSatisfied {
                    object_size: Some(0),
                    ..
                } => DownloadError::NoSuchKey,
                other => other,
            }),
            DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap()
    }

    #[derive(Debug)]
    struct MapErrorInnerBackend(tokio::time::Instant);

    impl Backend for MapErrorInnerBackend {
        type Config = u16;
        type Replica = u32;
        type Request = u8;

        fn resolve_replica(&self, name: &ReplicaName) -> Option<u32> {
            (&**name == "zone-a").then_some(7)
        }

        fn parse_config(&self, value: &str) -> Result<u16, &'static str> {
            value.parse().map_err(|_| "bad config")
        }

        fn prepare_request(
            &self,
            request: super::PrepareRequest<'_, Self>,
        ) -> Result<u8, &'static str> {
            assert_eq!(
                (
                    &**request.object,
                    request.byterange,
                    request.object_size,
                    request.checksum,
                    request.exact,
                    *request.config,
                ),
                ("chunk", &(0..9), Some(9), Some(CRC_123456789), true, 42)
            );
            Ok(9)
        }

        fn read(
            &self,
            request: super::ReadRequest<'_, Self>,
        ) -> impl Future<Output = Result<super::ObjectPiece, DownloadError>> {
            assert_eq!(
                (
                    &**request.replica_name,
                    *request.replica,
                    &**request.object,
                    request.range,
                    request.object_size,
                    request.checksum,
                    request.deadline,
                    *request.config,
                    *request.prepared,
                ),
                (
                    "zone-a",
                    7,
                    "chunk",
                    &(0..9),
                    Some(9),
                    Some(CRC_123456789),
                    self.0,
                    42,
                    9,
                )
            );
            request.received_headers(9);
            request.received_bytes(9);
            let result = if request.is_hedge {
                Err(DownloadError::RangeNotSatisfied {
                    requested: request.range.clone(),
                    object_size: Some(0),
                })
            } else {
                Ok(super::ObjectPiece::new(
                    0,
                    Bytes::from_static(b"123456789"),
                    9,
                ))
            };
            std::future::ready(result)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn map_error_forwards_all_fields_and_transforms_errors() {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let wrapper = super::MapError::new(MapErrorInnerBackend(deadline), |err| {
            // Calling a method on `err` ensures `MapError::new` infers the closure parameter type.
            if err.repeats_within_replica()
                && matches!(
                    err,
                    DownloadError::RangeNotSatisfied {
                        object_size: Some(0),
                        ..
                    }
                )
            {
                DownloadError::NoSuchKey
            } else {
                err
            }
        });

        let replica_name = ReplicaName::new("zone-a").unwrap();
        let replica = wrapper.resolve_replica(&replica_name).unwrap();
        assert_eq!(replica, 7);
        assert_eq!(
            wrapper.resolve_replica(&ReplicaName::new("other").unwrap()),
            None
        );

        let config = wrapper.parse_config("42").unwrap();
        assert_eq!(config, 42);
        let object = ObjectKey::new("chunk").unwrap();
        let prepared = wrapper
            .prepare_request(
                super::PrepareRequest::new(&object, &(0..9), &config)
                    .with_object_size(Some(9))
                    .with_checksum(Some(CRC_123456789))
                    .with_exact(true),
            )
            .unwrap();
        assert_eq!(prepared, 9);

        let range = 0..9;
        for is_hedge in [false, true] {
            let timeline = RequestTimeline::default();
            let throughput = Mutex::new(SlidingThroughput::default());
            let ingress = super::IngressTracker::new(&throughput);
            let attempt = super::ReadAttempt {
                index: 0,
                replica_name: &replica_name,
                object: &object,
                range: &range,
                object_size: Some(9),
                checksum: Some(CRC_123456789),
                deadline,
                is_hedge,
                timeline: &timeline,
                ingress: &ingress,
            };
            let result = attempt
                .execute(&wrapper, &config, &[replica], &prepared)
                .await;
            assert_eq!(timeline.announced_body_bytes(), Some(9));
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!((throughput.lock().bps(Duration::from_secs(1)) - 9.0).abs() < 1e-9);
            if is_hedge {
                assert!(
                    matches!(result, Err(DownloadError::NoSuchKey)),
                    "{result:?}"
                );
            } else {
                assert_eq!(result.unwrap().data.as_ref(), b"123456789");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn map_error_s3_wrapper_trains_body_model_and_applies_mapped_health() {
        let replicas =
            ReplicaList::new(["zone-a", "zone-b"].map(|name| ReplicaName::new(name).unwrap()))
                .unwrap();
        let object = ObjectKey::new("chunk").unwrap();
        let config = S3RequestConfig::default();

        let payload = vec![b'x'; 4096];
        let resp_4k = || resp_206_body(payload.len(), &[], SdkBody::from(payload.clone()));
        let client = s3_client_with_connector(
            QueuedConnector {
                responses: Mutex::new(VecDeque::from([
                    ("zone-a", s3_error_resp(503, "SlowDown", None)),
                    ("zone-b", resp_4k()),
                    ("zone-b", resp_4k()),
                ])),
                ranges_seen: Arc::new(Mutex::new(Vec::new())),
            },
            1,
        );
        // Mapping a health-affecting `Overloaded` error to `NoSuchKey` proves replica health
        // tracks the mapped error rather than the inner backend's error.
        let downloader = Downloader::new(
            super::MapError::new(client, |err| match err {
                DownloadError::Overloaded(_) => DownloadError::NoSuchKey,
                other => other,
            }),
            DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap();
        let output = downloader
            .download(
                &replicas,
                object.clone(),
                &(0..PAGE_SIZE),
                Some(4096),
                &config,
            )
            .await
            .expect("should fall back from mapped error to zone-b");
        assert_eq!(output.used_replica_idx, 1);
        assert_eq!(output.piece.data.as_ref(), payload.as_slice());

        // Second read after refit interval verifies MapError preserved the streaming body model.
        advance(Duration::from_secs(1)).await;
        let zone_b_only = ReplicaList::from(ReplicaName::new("zone-b").unwrap());
        downloader
            .download(&zone_b_only, object, &(0..PAGE_SIZE), Some(4096), &config)
            .await
            .unwrap();
        let zone_a = metrics(&downloader, "zone-a").await;
        let zone_b = metrics(&downloader, "zone-b").await;
        assert_eq!(zone_a.consecutive_failures, 0);
        assert!(!zone_a.deprioritized);
        assert!(zone_b.body_hedge_delays[0].is_some());
    }

    #[rstest]
    #[case::trimmed_with_zero_byte_plug(0..PAGE_SIZE, None, DownloadError::NoSuchKey)]
    #[case::nonzero_offset_with_content_range(
        200..300,
        Some("bytes */100"),
        DownloadError::RangeNotSatisfied { requested: 200..300, object_size: Some(100) },
    )]
    #[case::nonzero_offset_without_content_range(
        200..300,
        None,
        DownloadError::RangeNotSatisfied { requested: 200..300, object_size: None },
    )]
    #[tokio::test(start_paused = true)]
    async fn map_error_maps_only_zero_byte_plugs_to_no_such_key(
        #[case] range: Range<u64>,
        #[case] content_range: Option<&str>,
        #[case] expected: DownloadError,
    ) {
        let replicas = ReplicaList::new(
            ["zone-a", "zone-b", "zone-c"].map(|name| ReplicaName::new(name).unwrap()),
        )
        .unwrap();
        let downloader = zero_byte_as_missing_downloader(vec![
            ("zone-a", s3_error_resp(416, "InvalidRange", content_range)),
            ("zone-b", s3_error_resp(404, "NoSuchKey", None)),
            ("zone-c", s3_error_resp(404, "NoSuchKey", None)),
        ]);
        let err = downloader
            .download(
                &replicas,
                ObjectKey::new("chunk").unwrap(),
                &range,
                None,
                &S3RequestConfig::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(discriminant(&err), discriminant(&expected), "{err:?}");
        assert_eq!(err.to_string(), expected.to_string());
    }

    #[rstest]
    #[case::sdk_crc64nvme(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(Some(CRC_123456789)),
    )]
    #[case::sdk_crc64nvme_with_config_override(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789"))],
        1,
        S3RequestConfig { max_attempts: Some(1), ..S3RequestConfig::default() },
        Some(CRC_123456789),
        Ok(Some(CRC_123456789)),
    )]
    #[case::sdk_retry_after_503(
        vec![
            ("zone-a", s3_error_resp(503, "SlowDown", None)),
            ("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789")),
        ],
        2,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(Some(CRC_123456789)),
    )]
    #[case::missing_header_hashes_in_fetch_piece(
        vec![("zone-a", resp_206(&[], "123456789"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(None),
    )]
    #[case::multipart_header_hashes_in_fetch_piece(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", "rosUhgp5mIg=-2")], "123456789"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(None),
    )]
    #[case::multipart_header_corrupt_body_conflicts(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", "rosUhgp5mIg=-2")], "987654321"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Err(()),
    )]
    #[case::whitespace_header_falls_back_to_local_hash(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", " rosUhgp5mIg=")], "123456789"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(None),
    )]
    #[case::whitespace_header_corrupt_body_conflicts(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", " rosUhgp5mIg=")], "987654321"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Err(()),
    )]
    #[case::other_sdk_algo_matches(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc32", "y/Q5Jg==")], "123456789"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Ok(None),
    )]
    #[case::other_sdk_algo_conflicts(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc32", "AV8CAQ==")], "987654321"))],
        1,
        S3RequestConfig::default(),
        Some(CRC_123456789),
        Err(()),
    )]
    #[case::unchecksummed_leaves_verified_checksum_none(
        vec![("zone-a", resp_206(&[("x-amz-checksum-crc64nvme", B64_123456789)], "123456789"))],
        1,
        S3RequestConfig::default(),
        None,
        Ok(None),
    )]
    #[tokio::test(start_paused = true)]
    async fn s3_checksum_verification_modes(
        #[case] responses: Vec<(&'static str, HttpResponse)>,
        #[case] max_attempts: u32,
        #[case] req_config: S3RequestConfig,
        #[case] checksum: Option<Checksum>,
        #[case] expected: Result<Option<Checksum>, ()>,
    ) {
        let client = s3_client_with_connector(
            QueuedConnector {
                responses: Mutex::new(responses.into()),
                ranges_seen: Arc::new(Mutex::new(Vec::new())),
            },
            max_attempts,
        );
        let downloader = Downloader::new(
            client,
            DownloadLimits::default(),
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap();
        let result =
            download_with_checksum_config(&downloader, &["zone-a"], Some(9), checksum, &req_config)
                .await;
        match expected {
            Ok(expected_verified) => {
                assert_eq!(result.unwrap().piece.verified_checksum, expected_verified);
            }
            Err(()) => assert!(matches!(result, Err(DownloadError::Conflict)), "{result:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn s3_config_override_applies_delta_and_inherits_client_defaults() {
        #[derive(Debug)]
        struct RecordingConnector {
            responses: Mutex<VecDeque<HttpResponse>>,
            uris: Arc<Mutex<Vec<String>>>,
        }

        impl HttpConnector for RecordingConnector {
            fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
                self.uris.lock().push(request.uri().to_owned());
                let response = self.responses.lock().pop_front().expect("unexpected req");
                HttpConnectorFuture::new(async move { Ok(response) })
            }
        }

        // Overriding max_attempts=1 suppresses retries while preserving force_path_style(true).
        let uris = Arc::new(Mutex::new(Vec::new()));
        let downloader = Downloader::new(
            s3_client_with_connector(
                RecordingConnector {
                    responses: Mutex::new(VecDeque::from([
                        s3_error_resp(503, "SlowDown", None),
                        resp_206(&[], "123456789"),
                    ])),
                    uris: uris.clone(),
                },
                2,
            ),
            DownloadLimits::default(),
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap();
        let err = download_with_checksum_config(
            &downloader,
            &["zone-a"],
            Some(9),
            None,
            &S3RequestConfig {
                max_attempts: Some(1),
                ..S3RequestConfig::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, DownloadError::Overloaded(_)), "{err:?}");
        assert_eq!(uris.lock().len(), 1);
        assert!(
            uris.lock()[0].starts_with("http://s3.test/zone-a/"),
            "{:?}",
            uris.lock()
        );

        // Overriding force_path_style=false uses virtual-hosted addressing while inheriting
        // the client's 2-attempt retry configuration.
        let uris = Arc::new(Mutex::new(Vec::new()));
        let downloader = Downloader::new(
            s3_client_with_connector(
                RecordingConnector {
                    responses: Mutex::new(VecDeque::from([
                        s3_error_resp(503, "SlowDown", None),
                        resp_206(&[], "123456789"),
                    ])),
                    uris: uris.clone(),
                },
                2,
            ),
            DownloadLimits::default(),
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap();
        let out = download_with_checksum_config(
            &downloader,
            &["zone-a"],
            Some(9),
            None,
            &S3RequestConfig {
                force_path_style: Some(false),
                read_timeout: Some(Duration::from_secs(2)),
                ..S3RequestConfig::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(out.piece.data.as_ref(), b"123456789");
        assert_eq!(uris.lock().len(), 2);
        assert!(
            uris.lock()[0].starts_with("http://zone-a.s3.test/"),
            "{:?}",
            uris.lock()
        );
    }

    #[rstest]
    #[case::matching_verified_skips_rehash(b"987654321", Some(CRC_123456789), Some(9), true)]
    #[case::unverified_hashes_and_rejects_mismatch(b"987654321", None, Some(9), false)]
    #[case::mismatched_verified_conflicts(
        b"123456789",
        Some(Checksum::Crc64Nvme(0)),
        Some(9),
        false
    )]
    #[case::metadata_still_validated(b"123456789", Some(CRC_123456789), Some(8), false)]
    #[tokio::test(start_paused = true)]
    async fn fetch_piece_verified_checksum_handling(
        #[case] data: &'static [u8],
        #[case] verified_checksum: Option<Checksum>,
        #[case] expected_size: Option<u64>,
        #[case] expect_ok: bool,
    ) {
        use super::ObjectPiece;

        #[derive(Debug)]
        struct FixedPieceBackend(&'static [u8], Option<Checksum>);

        impl Backend for FixedPieceBackend {
            type Config = ();
            type Replica = ();
            type Request = ();

            fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
                Some(())
            }

            fn prepare_request(
                &self,
                _: super::PrepareRequest<'_, Self>,
            ) -> Result<(), &'static str> {
                Ok(())
            }

            fn read(
                &self,
                _: super::ReadRequest<'_, Self>,
            ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> {
                std::future::ready(Ok(ObjectPiece::new(
                    0,
                    Bytes::from_static(self.0),
                    self.0.len() as u64,
                )
                .with_verified_checksum(self.1)))
            }
        }

        let downloader = Downloader::new(
            FixedPieceBackend(data, verified_checksum),
            DownloadLimits::default(),
            Arc::new(Mutex::new(SlidingThroughput::default())),
        )
        .unwrap();
        let result =
            download_with_checksum(&downloader, &["zone-a"], expected_size, Some(CRC_123456789))
                .await;
        if expect_ok {
            assert_eq!(result.unwrap().piece.verified_checksum, Some(CRC_123456789));
        } else {
            assert!(matches!(result, Err(DownloadError::Conflict)), "{result:?}");
        }
    }

    #[derive(Debug, Default)]
    struct TrackingState {
        delays: HashMap<&'static str, Duration>,
        active: Mutex<HashMap<String, usize>>,
        max_active: Mutex<HashMap<String, usize>>,
        calls: Mutex<HashMap<String, usize>>,
        fail_target: Mutex<Option<&'static str>>,
    }

    #[derive(Debug, Clone)]
    struct ConcurrencyTrackingBackend(Arc<TrackingState>);

    impl ConcurrencyTrackingBackend {
        fn new(delays: &[(&'static str, u64)]) -> Self {
            Self(Arc::new(TrackingState {
                delays: delays
                    .iter()
                    .map(|&(name, ms)| (name, Duration::from_millis(ms)))
                    .collect(),
                ..TrackingState::default()
            }))
        }

        fn calls(&self, replica: &str) -> usize {
            self.0.calls.lock().get(replica).copied().unwrap_or(0)
        }

        fn max_active(&self, replica: &str) -> usize {
            self.0.max_active.lock().get(replica).copied().unwrap_or(0)
        }

        fn set_fail(&self, target: Option<&'static str>) {
            *self.0.fail_target.lock() = target;
        }
    }

    struct ActiveGuard<'a>(&'a Mutex<HashMap<String, usize>>, String);

    impl Drop for ActiveGuard<'_> {
        fn drop(&mut self) {
            if let Some(count) = self.0.lock().get_mut(&self.1) {
                *count -= 1;
            }
        }
    }

    impl Backend for ConcurrencyTrackingBackend {
        type Config = ();
        type Replica = Duration;
        type Request = ();

        fn resolve_replica(&self, name: &ReplicaName) -> Option<Duration> {
            self.0.delays.get(name.as_ref()).copied()
        }

        fn prepare_request(&self, _: super::PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        async fn read(
            &self,
            request: super::ReadRequest<'_, Self>,
        ) -> Result<super::ObjectPiece, DownloadError> {
            let replica = request.replica_name.to_string();
            *self.0.calls.lock().entry(replica.clone()).or_default() += 1;
            let active = {
                let mut map = self.0.active.lock();
                let entry = map.entry(replica.clone()).or_default();
                *entry += 1;
                *entry
            };
            self.0
                .max_active
                .lock()
                .entry(replica.clone())
                .and_modify(|max| *max = (*max).max(active))
                .or_insert(active);
            let _guard = ActiveGuard(&self.0.active, replica.clone());
            sleep(*request.replica).await;
            if *self.0.fail_target.lock() == Some(replica.as_str()) {
                return Err(DownloadError::Unknown("injected failure".to_owned()));
            }
            let len = request
                .object_size
                .unwrap_or(request.range.end - request.range.start) as usize;
            Ok(super::ObjectPiece::new(
                1,
                Bytes::from(vec![b'a'; len]),
                len as u64,
            ))
        }
    }

    fn replica_list(names: &[&str]) -> ReplicaList {
        ReplicaList::new(names.iter().map(|n| ReplicaName::new(*n).unwrap())).unwrap()
    }

    fn capped_downloader(
        delays: &[(&'static str, u64)],
        limits: DownloadLimits,
        replica_limits: ReplicaLimits,
    ) -> (
        Downloader<ConcurrencyTrackingBackend>,
        ConcurrencyTrackingBackend,
    ) {
        let backend = ConcurrencyTrackingBackend::new(delays);
        let downloader = Downloader::new(backend.clone(), limits, Arc::default())
            .unwrap()
            .with_replica_limits(replica_limits)
            .unwrap();
        (downloader, backend)
    }

    async fn read_sized(
        downloader: &Downloader<ConcurrencyTrackingBackend>,
        replicas: &[&str],
        key: impl Into<String>,
        len: u64,
        object_size: Option<u64>,
    ) -> Result<DownloadOutput, DownloadError> {
        downloader
            .download(
                &replica_list(replicas),
                ObjectKey::new(key.into()).unwrap(),
                &(0..len),
                object_size,
                &(),
            )
            .await
    }

    fn cap_one() -> ReplicaLimits {
        ReplicaLimits {
            max_inflight_requests: Some(1),
            ..ReplicaLimits::default()
        }
    }

    fn no_hedge_limits() -> DownloadLimits {
        DownloadLimits {
            replica_timeout: Duration::from_secs(5),
            download_timeout: Duration::from_secs(10),
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        }
    }

    async fn deprioritize_replica(
        dl: &Downloader<ConcurrencyTrackingBackend>,
        backend: &ConcurrencyTrackingBackend,
        replica: &'static str,
    ) {
        backend.set_fail(Some(replica));
        assert!(
            read_sized(dl, &[replica], format!("dep-{replica}"), 4096, Some(4096))
                .await
                .is_err()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn per_replica_limits_queue_outside_timing_hedging_and_replica_timeout() {
        let (downloader, backend) = capped_downloader(
            &[("z0", 40)],
            DownloadLimits {
                replica_timeout: Duration::from_millis(60),
                download_timeout: Duration::from_secs(1),
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            },
            ReplicaLimits {
                max_inflight_requests: Some(4),
                max_inflight_bytes: Some(8 * MIB),
                per_request_overhead_bytes: MIB,
            },
        );

        // Seed 40ms latency so hedges would fire if local queueing were timed.
        for i in 0..4 {
            let out = read_sized(
                &downloader,
                &["z0"],
                format!("seed-{i}"),
                2 * MIB,
                Some(2 * MIB),
            )
            .await
            .unwrap();
            assert!(!out.hedged);
        }

        // 2 MiB + 1 MiB overhead caps at 2 concurrent (bytes); 128 KiB caps at 4 (slots).
        for (prefix, size, expected_concurrency) in
            [("large", 2 * MIB, 2), ("small", 128 * 1024, 4)]
        {
            backend.0.max_active.lock().clear();
            let futs = (0..6).map(|i| {
                read_sized(
                    &downloader,
                    &["z0"],
                    format!("{prefix}-{i}"),
                    size,
                    Some(size),
                )
            });
            for out in futures::future::join_all(futs).await {
                assert!(!out.expect("queued read succeeds").hedged);
            }
            assert_eq!(backend.max_active("z0"), expected_concurrency, "{prefix}");
        }

        let mut observed = None;
        downloader.observe_replica_metrics(|r, m| {
            if r.as_ref() == "z0" {
                observed = Some(m.clone());
            }
        });
        let m = observed.unwrap();
        assert_eq!(m.error_rate, 0.0);
        assert!(!m.deprioritized);
        let median_1m = m
            .request
            .unwrap()
            .sizes
            .iter()
            .find(|s| s.bytes == MIB)
            .unwrap()
            .quantiles[0];
        assert!(
            median_1m <= Duration::from_millis(50),
            "queue polluted latency: {median_1m:?}"
        );

        // Unsized 16 MiB page read exceeds 8 MiB per-replica cap immediately.
        let oversized = read_sized(&downloader, &["z0"], "unsized", PAGE_SIZE, None).await;
        assert!(matches!(
            oversized,
            Err(DownloadError::AdmissionExhausted { requested_bytes, limit_bytes })
                if requested_bytes == PAGE_SIZE + MIB && limit_bytes == 8 * MIB
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn per_replica_saturation_steers_simultaneous_burst_to_healthy_peer_only() {
        let (downloader, backend) = capped_downloader(
            &[("z0", 10), ("z1", 20)],
            DownloadLimits {
                replica_timeout: Duration::from_millis(250),
                download_timeout: Duration::from_secs(1),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            ReplicaLimits {
                max_inflight_requests: Some(2),
                ..ReplicaLimits::default()
            },
        );

        let used: Vec<_> = futures::future::join_all((0..4).map(|i| {
            read_sized(
                &downloader,
                &["z0", "z1"],
                format!("burst-{i}"),
                4096,
                Some(4096),
            )
        }))
        .await
        .into_iter()
        .map(|r| r.unwrap().used_replica_idx)
        .collect();
        assert_eq!(used.iter().filter(|&&idx| idx == 0).count(), 2);
        assert_eq!(used.iter().filter(|&&idx| idx == 1).count(), 2);
        assert_eq!((backend.max_active("z0"), backend.max_active("z1")), (2, 2));

        // Deprioritize z1: burst past z0's cap queues on z0 instead of steering to z1.
        backend.set_fail(Some("z1"));
        assert!(
            read_sized(&downloader, &["z1"], "fail-z1", 4096, Some(4096))
                .await
                .is_err()
        );
        backend.set_fail(None);
        let z1_before = backend.calls("z1");

        for res in futures::future::join_all((0..4).map(|i| {
            read_sized(
                &downloader,
                &["z0", "z1"],
                format!("queued-{i}"),
                4096,
                Some(4096),
            )
        }))
        .await
        {
            assert_eq!(res.unwrap().used_replica_idx, 0);
        }
        assert_eq!(backend.calls("z1"), z1_before);
    }

    #[tokio::test(start_paused = true)]
    async fn global_saturation_timeout_and_oversized_interact_cleanly_with_replica_limits() {
        let limits = DownloadLimits {
            max_inflight_requests: 1,
            max_inflight_bytes: 4096,
            replica_timeout: Duration::from_millis(150),
            download_timeout: Duration::from_millis(200),
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        };
        let (downloader, backend) = capped_downloader(&[("z0", 10), ("z1", 10)], limits, cap_one());
        let ra = downloader.scheduler.replica_admission.as_ref().unwrap();
        let z0 = ReplicaName::new("z0").unwrap();

        // 1) Globally oversized fails immediately even while z0's replica slot is saturated.
        let hold_z0 = ra.try_acquire(&z0, 512).unwrap();
        let start = tokio::time::Instant::now();
        assert!(matches!(
            read_sized(&downloader, &["z0"], "big", 8192, Some(8192)).await,
            Err(DownloadError::AdmissionExhausted {
                requested_bytes: 8192,
                limit_bytes: 4096
            })
        ));
        assert_eq!(start.elapsed(), Duration::ZERO);
        drop(hold_z0);

        // 2) Brief global saturation queues on z0 without spilling to z1.
        let held = downloader
            .admission()
            .try_acquire(Priority::Normal, 1024)
            .unwrap();
        let (out, ()) = tokio::join!(
            read_sized(&downloader, &["z0", "z1"], "global-wait", 1024, Some(1024)),
            async {
                sleep(Duration::from_millis(20)).await;
                drop(held);
            }
        );
        assert_eq!((out.unwrap().used_replica_idx, backend.calls("z1")), (0, 0));

        // 3) Global admission timeout does not fall back and releases z0's replica permit.
        let _hold = downloader
            .admission()
            .try_acquire(Priority::Normal, 1024)
            .unwrap();
        let err = read_sized(&downloader, &["z0", "z1"], "timeout", 1024, Some(1024))
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout), "{err:?}");
        assert_eq!(backend.calls("z1"), 0);
        assert!(ra.try_acquire(&z0, 1024).is_some(), "replica permit leaked");
    }

    #[tokio::test(start_paused = true)]
    async fn per_replica_timeout_falls_back_neutral_and_saturated_peers_tiebreak_by_queue() {
        let (downloader, _) = capped_downloader(
            &[("z0", 300), ("z1", 10)],
            DownloadLimits {
                replica_timeout: Duration::from_millis(200),
                download_timeout: Duration::from_millis(350),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            cap_one(),
        );
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let ra = Arc::clone(downloader.scheduler.replica_admission.as_ref().unwrap());

        // Per-replica timeout on z0 falls back to z1 without penalizing z0's health.
        let hold_z0 = ra.try_acquire(&z0, 4096).unwrap();
        let hold_z1 = ra.try_acquire(&z1, 4096).unwrap();
        let (res, ()) = tokio::join!(
            read_sized(&downloader, &["z0", "z1"], "fallback", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(20)).await;
                drop(hold_z1);
            }
        );
        assert_eq!(res.unwrap().used_replica_idx, 1);
        downloader.observe_replica_metrics(|r, m| {
            if r.as_ref() == "z0" {
                assert!(m.error_rate == 0.0 && !m.deprioritized);
            }
        });
        drop(hold_z0);

        // When both replicas are saturated with equal latency, shorter wait queue wins.
        seed_latency(&downloader, "z0", 10);
        seed_latency(&downloader, "z1", 10);
        let hold_z0 = ra.try_acquire(&z0, 4096).unwrap();
        let hold_z1 = ra.try_acquire(&z1, 4096).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let waiter = tokio::spawn({
            let (ra, z0) = (Arc::clone(&ra), z0.clone());
            async move { ra.acquire(&z0, 4096, deadline).await }
        });
        tokio::task::yield_now().await;
        let (res, ()) = tokio::join!(
            read_sized(&downloader, &["z0", "z1"], "tiebreak", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(10)).await;
                drop((hold_z1, hold_z0));
            }
        );
        assert_eq!(res.unwrap().used_replica_idx, 1);
        let _ = waiter.await;
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_probe_hedge_and_overloaded_fallback_respect_per_replica_headroom() {
        let base_limits = DownloadLimits {
            replica_timeout: Duration::from_millis(400),
            download_timeout: Duration::from_secs(1),
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        };

        // 1) Recovery probe on [z0, z1, z2] with cap=1 uses pre-reserved z1, not z2.
        let (dl, backend) =
            capped_downloader(&[("z0", 5), ("z1", 10), ("z2", 20)], base_limits, cap_one());
        seed_latency(&dl, "z1", 10);
        seed_latency(&dl, "z2", 20);
        backend.set_fail(Some("z0"));
        assert!(
            read_sized(&dl, &["z0"], "deprioritize", 4096, Some(4096))
                .await
                .is_err()
        );
        sleep(Duration::from_secs(60)).await;
        let out = read_sized(&dl, &["z0", "z1", "z2"], "probe", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(
            (
                out.primary_replica_idx,
                out.used_replica_idx,
                backend.calls("z2")
            ),
            (0, 1, 0)
        );

        // 2) Early hedge skips saturated z1 to z2, and suppresses same-replica hedge when all full.
        let (dl, backend) = capped_downloader(
            &[("z0", 200), ("z1", 5), ("z2", 5)],
            DownloadLimits {
                hedge_budget_percent: 100,
                ..base_limits
            },
            cap_one(),
        );
        for (r, ms) in [("z0", 10), ("z1", 12), ("z2", 20)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(r).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = dl.scheduler.replica_admission.as_ref().unwrap();
        let _hold_z1 = ra
            .try_acquire(&ReplicaName::new("z1").unwrap(), 4096)
            .unwrap();
        let out = read_sized(&dl, &["z0", "z1", "z2"], "hedge", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(
            (out.hedged, out.used_replica_idx, backend.calls("z1")),
            (true, 2, 0)
        );

        let _hold_z2 = ra
            .try_acquire(&ReplicaName::new("z2").unwrap(), 4096)
            .unwrap();
        let z0_before = backend.calls("z0");
        let out = read_sized(&dl, &["z0", "z1", "z2"], "no-hedge", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(
            (out.hedged, out.used_replica_idx, backend.calls("z0")),
            (false, 0, z0_before + 1)
        );

        // 3) all_overloaded fallback skips ReplicaFull z1 to z2.
        let (dl, backend) =
            capped_downloader(&[("z0", 5), ("z1", 5), ("z2", 5)], base_limits, cap_one());
        let timeline = RequestTimeline::default();
        for (r, ms) in [("z0", 10), ("z1", 12), ("z2", 20)] {
            let name = ReplicaName::new(r).unwrap();
            dl.scheduler.stats.seed_latency(&name, ms);
            dl.scheduler
                .stats
                .begin(&name, None, &timeline, 4, Duration::from_secs(1))
                .complete(Outcome::Overload);
        }
        backend.set_fail(Some("z0"));
        let ra = dl.scheduler.replica_admission.as_ref().unwrap();
        let _hold_z1 = ra
            .try_acquire(&ReplicaName::new("z1").unwrap(), 4096)
            .unwrap();
        let out = read_sized(&dl, &["z0", "z1", "z2"], "overload", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!((out.used_replica_idx, backend.calls("z1")), (2, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn probe_backup_keeps_global_slot_on_reroute_and_global_overload_sheds_fast() {
        // 1) Even without ReplicaLimits, a recovery probe that reroutes mid-probe keeps its
        // reserved global slot instead of rejoining a saturated global queue.
        let (dl, backend) = capped_downloader(
            &[("z0", 10), ("z1", 10), ("z2", 25)],
            DownloadLimits {
                max_inflight_bytes: 2 * 4096,
                ..no_hedge_limits()
            },
            ReplicaLimits::default(),
        );
        assert!(dl.scheduler.replica_admission.is_none());
        seed_latency(&dl, "z1", 10);
        seed_latency(&dl, "z2", 25);
        deprioritize_replica(&dl, &backend, "z0").await;
        sleep(Duration::from_secs(60)).await;

        let z1 = ReplicaName::new("z1").unwrap();
        let start = tokio::time::Instant::now();
        let probe_read = read_sized(&dl, &["z0", "z1", "z2"], "probe-reroute", 4096, Some(4096));
        let blocker = async {
            // Queue a global waiter behind the probe's two permits, then deprioritize z1
            // while z0's probe is still in flight.
            sleep(Duration::from_millis(2)).await;
            let adm = Arc::clone(dl.admission());
            let waiter = tokio::spawn(async move {
                let _hold = adm
                    .acquire(
                        Priority::Normal,
                        4096,
                        tokio::time::Instant::now() + Duration::from_secs(5),
                        None,
                    )
                    .await
                    .unwrap();
                sleep(Duration::from_secs(1)).await;
            });
            tokio::task::yield_now().await;
            let timeline = RequestTimeline::default();
            dl.scheduler
                .stats
                .begin(&z1, None, &timeline, 4096, Duration::from_millis(50))
                .complete(Outcome::Failure);
            waiter.abort_handle()
        };
        let (out, waiter) = tokio::join!(probe_read, blocker);
        let elapsed = start.elapsed();
        let out = out.unwrap();
        assert_eq!((out.primary_replica_idx, out.used_replica_idx), (0, 2));
        assert!(
            elapsed < Duration::from_millis(100),
            "fallback lost global backup slot and waited {elapsed:?}"
        );
        waiter.abort();

        // 2) With ReplicaLimits enabled, global overload still sheds via the standing-queue
        // limit (~100 ms) instead of holding a replica slot and stalling for download_timeout.
        let (dl, _) = capped_downloader(
            &[("z0", 10)],
            DownloadLimits {
                max_inflight_bytes: 4096,
                ..no_hedge_limits()
            },
            cap_one(),
        );
        read_sized(&dl, &["z0"], "warm", 4096, Some(4096))
            .await
            .unwrap();
        let z0 = ReplicaName::new("z0").unwrap();
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let _hold_global = dl.admission().try_acquire(Priority::Normal, 4096).unwrap();

        let first = tokio::spawn({
            let dl = dl.clone();
            async move { read_sized(&dl, &["z0"], "q1", 4096, Some(4096)).await }
        });
        sleep(Duration::from_millis(200)).await;
        assert!(
            ra.headroom(&z0, 4096).has_headroom,
            "globally queued read must not hold a replica slot"
        );
        let t2 = tokio::time::Instant::now();
        let err = read_sized(&dl, &["z0"], "q2", 4096, Some(4096))
            .await
            .unwrap_err();
        let shed_elapsed = t2.elapsed();
        assert!(matches!(err, DownloadError::AdmissionTimeout), "{err:?}");
        assert!(
            shed_elapsed <= Duration::from_millis(150),
            "expected standing-queue shed near 100 ms, got {shed_elapsed:?}"
        );
        first.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_replica_queue_escapes_to_free_peer_and_fast_primary_avoids_slow_spill() {
        let base_limits = no_hedge_limits();

        // 1) When all replicas are full and primary z0 stalls while z1 frees at 5 ms,
        // non-final queue wait caps at allowance.max(MIN_WAIT) (~100 ms) and falls back to z1.
        let (dl, _) = capped_downloader(&[("z0", 10), ("z1", 10)], base_limits, cap_one());
        read_sized(&dl, &["z0"], "warm-z0", 4096, Some(4096))
            .await
            .unwrap();
        read_sized(&dl, &["z1"], "warm-z1", 4096, Some(4096))
            .await
            .unwrap();
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let _stall_z0 = ra.try_acquire(&z0, 4096).unwrap();
        let hold_z1 = ra.try_acquire(&z1, 4096).unwrap();
        let start = tokio::time::Instant::now();
        let (out, ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "escape", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(5)).await;
                drop(hold_z1);
            }
        );
        let elapsed = start.elapsed();
        assert_eq!(out.unwrap().used_replica_idx, 1);
        assert!(
            elapsed < Duration::from_millis(250),
            "stalled queue waited {elapsed:?} instead of escaping promptly"
        );

        // 2) A 2-request burst on a fast 5 ms primary queues on z0 (~10 ms) instead of
        // spilling to a feasible 2 s peer.
        let (dl, backend) = capped_downloader(&[("z0", 5), ("z1", 2000)], base_limits, cap_one());
        read_sized(&dl, &["z0"], "warm-fast", 4096, Some(4096))
            .await
            .unwrap();
        read_sized(&dl, &["z1"], "warm-slow", 4096, Some(4096))
            .await
            .unwrap();
        let z1_before = backend.calls("z1");
        let start = tokio::time::Instant::now();
        let (a, b) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "b1", 4096, Some(4096)),
            read_sized(&dl, &["z0", "z1"], "b2", 4096, Some(4096)),
        );
        assert_eq!(
            (a.unwrap().used_replica_idx, b.unwrap().used_replica_idx),
            (0, 0)
        );
        assert_eq!(backend.calls("z1"), z1_before);
        assert!(
            start.elapsed() < Duration::from_millis(50),
            "burst spilled to slow peer: {:?}",
            start.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn high_concurrency_primary_retains_microbursts_and_spills_deep_queue() {
        // High-concurrency local primary retains brief microbursts (10 ms / 8 = 1.25 ms wait <
        // 12 ms * 1.5 = 18 ms peer) and spills once queue wait exceeds the locality margin.
        let (dl, backend) = capped_downloader(
            &[("z0", 10), ("z1", 12)],
            no_hedge_limits(),
            ReplicaLimits {
                max_inflight_requests: Some(8),
                ..ReplicaLimits::default()
            },
        );
        read_sized(&dl, &["z0"], "warm-hc-z0", 4096, Some(4096))
            .await
            .unwrap();
        read_sized(&dl, &["z1"], "warm-hc-z1", 4096, Some(4096))
            .await
            .unwrap();
        let z0 = ReplicaName::new("z0").unwrap();
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let mut holds: Vec<_> = (0..8).map(|_| ra.try_acquire(&z0, 4096).unwrap()).collect();
        let z1_before = backend.calls("z1");
        let hold_to_drop = holds.pop().unwrap();
        let (micro, ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "microburst", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(2)).await;
                drop(hold_to_drop);
            }
        );
        assert_eq!(
            (micro.unwrap().used_replica_idx, backend.calls("z1")),
            (0, z1_before)
        );

        // Re-fill the 8th slot and queue 7 waiters: wait = 10ms * 8 / 8 = 10ms -> 20ms > 18ms ->
        // spills.
        holds.push(ra.try_acquire(&z0, 4096).unwrap());
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let waiters: Vec<_> = (0..7)
            .map(|_| {
                let (ra, z0) = (Arc::clone(&ra), z0.clone());
                tokio::spawn(async move { ra.acquire(&z0, 4096, wait_deadline).await })
            })
            .collect();
        tokio::task::yield_now().await;
        let spilled = read_sized(&dl, &["z0", "z1"], "deep-queue", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(spilled.used_replica_idx, 1);
        for w in waiters {
            w.abort();
        }
        drop(holds);
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_retains_local_reads_and_spills_deep_queue_or_failure() {
        let margin = Duration::from_millis(10);
        let (dl, backend) = capped_downloader(
            &[("z0", 2), ("z1", 1)],
            no_hedge_limits(),
            ReplicaLimits {
                max_inflight_requests: Some(8),
                ..ReplicaLimits::default()
            },
        );
        let dl = dl.with_replica_locality_margin(margin);
        read_sized(&dl, &["z0"], "warm-lm-z0", 4096, Some(4096))
            .await
            .unwrap();
        read_sized(&dl, &["z1"], "warm-lm-z1", 4096, Some(4096))
            .await
            .unwrap();

        // Healthy local (2 ms) stays primary despite faster remote peer (1 ms -> 11 ms adjusted).
        let z1_before = backend.calls("z1");
        for i in 0..8 {
            let out = read_sized(&dl, &["z0", "z1"], format!("local-{i}"), 4096, Some(4096))
                .await
                .unwrap();
            assert_eq!((out.primary_replica_idx, out.used_replica_idx), (0, 0));
        }
        assert_eq!(backend.calls("z1"), z1_before);

        // Brief microburst when z0 is full (estimated wait 2 ms / 8 = 0.25 ms < 9 ms remaining
        // locality margin) stays local.
        let z0 = ReplicaName::new("z0").unwrap();
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let mut holds: Vec<_> = (0..8).map(|_| ra.try_acquire(&z0, 4096).unwrap()).collect();
        let hold_to_drop = holds.pop().unwrap();
        let (micro, ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "lm-microburst", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(1)).await;
                drop(hold_to_drop);
            }
        );
        assert_eq!(
            (micro.unwrap().used_replica_idx, backend.calls("z1")),
            (0, z1_before)
        );

        // Deep queue exceeding the locality margin (wait = 2 ms * 48 / 8 = 12 ms -> 14 ms > 11 ms)
        // spills immediately to z1.
        holds.push(ra.try_acquire(&z0, 4096).unwrap());
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let waiters: Vec<_> = (0..47)
            .map(|_| {
                let (ra, z0) = (Arc::clone(&ra), z0.clone());
                tokio::spawn(async move { ra.acquire(&z0, 4096, wait_deadline).await })
            })
            .collect();
        tokio::task::yield_now().await;
        let spilled = read_sized(&dl, &["z0", "z1"], "lm-deep-queue", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(
            (spilled.primary_replica_idx, spilled.used_replica_idx),
            (1, 1)
        );
        for w in waiters {
            w.abort();
            let _ = w.await;
        }
        drop(holds);

        // Backend failure on z0 immediately fails over to z1 and deprioritizes z0.
        backend.set_fail(Some("z0"));
        let failed_over = read_sized(&dl, &["z0", "z1"], "lm-fail-1", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!(
            (
                failed_over.primary_replica_idx,
                failed_over.used_replica_idx
            ),
            (0, 1)
        );
        let next = read_sized(&dl, &["z0", "z1"], "lm-fail-2", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!((next.primary_replica_idx, next.used_replica_idx), (1, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_does_not_delay_early_hedging_on_stalled_local() {
        let (dl, _) = capped_downloader(
            &[("z0", 200), ("z1", 1)],
            DownloadLimits {
                replica_timeout: Duration::from_millis(250),
                download_timeout: Duration::from_secs(2),
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            },
            ReplicaLimits::default(),
        );
        let dl = dl.with_replica_locality_margin(Duration::from_millis(10));
        seed_latency(&dl, "z0", 2);
        seed_latency(&dl, "z1", 1);

        // z0 stays primary (1 ms + 10 ms > 2 ms), but when z0 stalls, early hedging fires at
        // z0's 2 ms first-byte hedge delay and completes via z1 well before the 10 ms margin.
        let rescued = read_sized(&dl, &["z0", "z1"], "stalled", 4, Some(4))
            .await
            .unwrap();
        assert_eq!(
            (rescued.primary_replica_idx, rescued.used_replica_idx),
            (0, 1)
        );
        assert!(rescued.hedged);
        assert!(
            rescued
                .hedge
                .is_some_and(|hedge| !hedge.same_replica && hedge.won)
        );
        assert!(
            rescued.latency < Duration::from_millis(10),
            "early hedge should rescue stalled local well before locality margin: {:?}",
            rescued.latency
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bad_peer_does_not_fail_healthy_queue_and_probe_recovers_under_full_winner() {
        // 1) Burst on healthy z0 (cap 2) with deprioritized/down z1 succeeds without spilling
        // into z1 or cutting wait short.
        let (dl, backend) = capped_downloader(
            &[("z0", 50), ("z1", 50)],
            no_hedge_limits(),
            ReplicaLimits {
                max_inflight_requests: Some(2),
                ..ReplicaLimits::default()
            },
        );
        deprioritize_replica(&dl, &backend, "z1").await;
        let z1_before = backend.calls("z1");
        let results = futures::future::join_all(
            (0..12).map(|i| read_sized(&dl, &["z0", "z1"], format!("burst-{i}"), 4096, Some(4096))),
        )
        .await;
        for res in results {
            assert_eq!(res.unwrap().used_replica_idx, 0);
        }
        assert_eq!(backend.calls("z1"), z1_before);

        // 2) Recovery probe runs on idle deprioritized z0 even when healthy winner z1 is full.
        let (dl, backend) =
            capped_downloader(&[("z0", 10), ("z1", 10)], no_hedge_limits(), cap_one());
        seed_latency(&dl, "z1", 10);
        deprioritize_replica(&dl, &backend, "z0").await;
        backend.set_fail(None);
        sleep(Duration::from_secs(60)).await;
        let z1 = ReplicaName::new("z1").unwrap();
        let _hold_z1 = dl
            .scheduler
            .replica_admission
            .as_ref()
            .unwrap()
            .try_acquire(&z1, 4096)
            .unwrap();
        let out = read_sized(&dl, &["z0", "z1"], "probe-full-winner", 4096, Some(4096))
            .await
            .unwrap();
        assert_eq!((out.primary_replica_idx, out.used_replica_idx), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn scheduled_rescue_on_saturated_replica_preserves_probe_backup_slot() {
        let (dl, backend) = capped_downloader(
            &[("z0", 5_000), ("z1", 200), ("z2", 300)],
            DownloadLimits {
                max_inflight_requests: 3,
                replica_timeout: Duration::from_secs(1),
                download_timeout: Duration::from_secs(1),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            cap_one(),
        );
        seed_latency(&dl, "z1", 200);
        seed_latency(&dl, "z2", 300);
        backend.set_fail(Some("z0"));
        let z0 = ReplicaName::new("z0").unwrap();
        dl.scheduler
            .stats
            .begin(
                &z0,
                None,
                &RequestTimeline::default(),
                4096,
                Duration::from_millis(50),
            )
            .complete(Outcome::Failure);
        backend.set_fail(None);
        sleep(Duration::from_secs(60)).await;
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let _hold_z1 = ra
            .try_acquire(&ReplicaName::new("z1").unwrap(), 4096)
            .unwrap();
        // Saturate the 3rd global slot with a queued unrelated waiter once probe+backup reserve 2.
        let global = Arc::clone(dl.admission());
        let hold_g = global.try_acquire(Priority::Normal, 4096).unwrap();
        let dl_probe = dl.clone();
        let probe_task = tokio::spawn(async move {
            read_sized(
                &dl_probe,
                &["z0", "z1", "z2"],
                "rescue-keep",
                4096,
                Some(4096),
            )
            .await
        });
        tokio::task::yield_now().await;
        // Release the 1 global slot and queue a waiter behind the probe+backup's 2 global permits.
        drop(hold_g);
        let blocker = tokio::spawn({
            let global = Arc::clone(&global);
            async move {
                let _p = global
                    .acquire(
                        Priority::Normal,
                        4096,
                        tokio::time::Instant::now() + Duration::from_secs(5),
                        None,
                    )
                    .await;
                sleep(Duration::from_secs(5)).await;
            }
        });
        let out = probe_task
            .await
            .unwrap()
            .expect("backup z2 completes using reserved slot");
        assert_eq!((out.primary_replica_idx, out.used_replica_idx), (0, 2));
        blocker.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn final_replica_wait_caps_sustained_overload_while_absorbing_short_burst() {
        let (dl, _) = capped_downloader(
            &[("z0", 50), ("z1", 50)],
            no_hedge_limits(),
            ReplicaLimits {
                max_inflight_requests: Some(2),
                ..ReplicaLimits::default()
            },
        );
        seed_latency(&dl, "z0", 50);
        seed_latency(&dl, "z1", 50);

        // Short burst fitting inside the 1s final wait cap completes without shedding.
        let mut burst = tokio::task::JoinSet::new();
        for i in 0..16 {
            let dl = dl.clone();
            burst.spawn(async move {
                read_sized(&dl, &["z0", "z1"], &format!("burst-{i}"), 4096, Some(4096)).await
            });
        }
        while let Some(res) = burst.join_next().await {
            res.unwrap().expect("short burst within 1s cap succeeds");
        }

        // Sustained backlog exceeding the 1s cap sheds excess reads near 1s rather than queueing
        // up to the 10s download timeout.
        let start = tokio::time::Instant::now();
        let mut overload = tokio::task::JoinSet::new();
        for i in 0..120 {
            let dl = dl.clone();
            overload.spawn(async move {
                let res = read_sized(
                    &dl,
                    &["z0", "z1"],
                    &format!("overload-{i}"),
                    4096,
                    Some(4096),
                )
                .await;
                (res, start.elapsed())
            });
        }
        let mut succeeded = 0usize;
        let mut shed = 0usize;
        let mut max_elapsed = Duration::ZERO;
        while let Some(res) = overload.join_next().await {
            let (out, elapsed) = res.unwrap();
            max_elapsed = max_elapsed.max(elapsed);
            match out {
                Ok(_) => succeeded += 1,
                Err(DownloadError::AdmissionTimeout) => shed += 1,
                Err(other) => panic!("unexpected error under overload: {other:?}"),
            }
        }
        assert!(
            succeeded >= 40,
            "expected useful throughput, got {succeeded}"
        );
        assert!(shed > 0, "expected excess backlog to shed near 1s");
        assert!(
            max_elapsed < Duration::from_millis(1_300),
            "expected overload waits bounded near 1s cap, got {max_elapsed:?}"
        );

        // Single saturated replica sheds right at the 1s cap instead of requeueing for 2s.
        let (dl1, backend1) = capped_downloader(&[("local", 3_000)], no_hedge_limits(), cap_one());
        seed_latency(&dl1, "local", 10);
        let mut active = std::pin::pin!(read_sized(&dl1, &["local"], "active", 4, Some(4)));
        assert!(futures::poll!(active.as_mut()).is_pending());
        let start = tokio::time::Instant::now();
        let err = read_sized(&dl1, &["local"], "queued", 4, Some(4))
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout), "{err:?}");
        assert_eq!(backend1.calls("local"), 1);
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn body_retry_outranks_requeue_on_saturated_replica() {
        #[derive(Debug, Default)]
        struct TransientPeer {
            peer_calls: AtomicUsize,
        }
        impl Backend for TransientPeer {
            type Config = ();
            type Replica = ();
            type Request = ();
            fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
                Some(())
            }
            fn prepare_request(
                &self,
                _: super::PrepareRequest<'_, Self>,
            ) -> Result<(), &'static str> {
                Ok(())
            }
            async fn read(
                &self,
                request: super::ReadRequest<'_, Self>,
            ) -> Result<super::ObjectPiece, DownloadError> {
                if request.replica_name.as_ref() == "local" {
                    if &**request.object == "target" {
                        return Err(DownloadError::NoSuchKey);
                    }
                    sleep(Duration::from_millis(200)).await;
                } else {
                    sleep(Duration::from_millis(5)).await;
                    request.received_headers(4);
                    sleep(Duration::from_millis(5)).await;
                    if self.peer_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(DownloadError::BodyStreaming("transient".to_owned()));
                    }
                }
                Ok(super::ObjectPiece::new(1, Bytes::from_static(b"data"), 4))
            }
        }
        let dl = Downloader::new(
            TransientPeer::default(),
            DownloadLimits {
                replica_timeout: Duration::from_millis(250),
                download_timeout: Duration::from_secs(5),
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            Arc::default(),
        )
        .unwrap()
        .with_replica_limits(cap_one())
        .unwrap();
        for (r, t) in [("local", 5), ("peer", 15)] {
            dl.scheduler
                .stats
                .seed(&ReplicaName::new(r).unwrap(), Sample::from_millis(t, 4, 1));
        }
        let local = replica_list(&["local"]);
        let both = replica_list(&["local", "peer"]);
        let (bg1, bg2, res) = tokio::join!(
            biased;
            dl.download(&local, ObjectKey::new("bg-1").unwrap(), &(0..4), Some(4), &()),
            dl.download(&local, ObjectKey::new("bg-2").unwrap(), &(0..4), Some(4), &()),
            dl.download(&both, ObjectKey::new("target").unwrap(), &(0..4), Some(4), &()),
        );
        bg1.unwrap();
        bg2.unwrap();
        assert_eq!(res.expect("peer body retry succeeds").used_replica_idx, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn escape_fallback_preserves_hedging_and_rescues_back_to_primary() {
        // 1) After primary z0 exits via local ReplicaTimeout, fallback z1 keeps early hedging and
        // can hedge straight back to z0 once z0 frees up instead of hanging for replica_timeout.
        let (dl_h, _) = capped_downloader(
            &[("z0", 10), ("z1", 6_000)],
            DownloadLimits {
                replica_timeout: Duration::from_secs(5),
                download_timeout: Duration::from_secs(10),
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            },
            cap_one(),
        );
        for (r, ms) in [("z0", 10), ("z1", 20)] {
            dl_h.scheduler.stats.seed(
                &ReplicaName::new(r).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let z0 = ReplicaName::new("z0").unwrap();
        let hold_z0 = dl_h
            .scheduler
            .replica_admission
            .as_ref()
            .unwrap()
            .try_acquire(&z0, 4096)
            .unwrap();
        let start = tokio::time::Instant::now();
        let (out, ()) = tokio::join!(
            read_sized(&dl_h, &["z0", "z1"], "hedge-back", 4096, Some(4096)),
            async {
                // Free z0 just after the 100ms escape wait while z1 is hung.
                sleep(Duration::from_millis(110)).await;
                drop(hold_z0);
            }
        );
        let elapsed = start.elapsed();
        let out = out.expect("hedges back to freed z0");
        assert_eq!((out.hedged, out.used_replica_idx), (true, 0));
        let hedge = out.hedge.expect("early hedge won");
        assert_eq!(
            (out.primary_replica_idx, hedge.same_replica, hedge.won),
            (1, false, true)
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "expected prompt hedge back to freed primary, got {elapsed:?}"
        );

        // 2) Even with hedging disabled and both fallbacks hung, deadline rescue recovers via z0.
        let (dl_r, _) = capped_downloader(
            &[("z0", 10), ("z1", 20_000), ("z2", 20_000)],
            no_hedge_limits(),
            cap_one(),
        );
        for (r, ms) in [("z0", 10), ("z1", 20), ("z2", 20)] {
            dl_r.scheduler.stats.seed(
                &ReplicaName::new(r).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let hold_z0 = dl_r
            .scheduler
            .replica_admission
            .as_ref()
            .unwrap()
            .try_acquire(&z0, 4096)
            .unwrap();
        let (out, ()) = tokio::join!(
            read_sized(&dl_r, &["z0", "z1", "z2"], "rescue-back", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(150)).await;
                drop(hold_z0);
            }
        );
        assert_eq!(
            out.expect("rescues via freed primary z0").used_replica_idx,
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn final_wait_allows_freed_escaped_replica_bounds_deprioritized_and_preserves_short_queue()
     {
        // 1) z0 frees after escape while z1 stays saturated: immediate fallback recovers via z0.
        let (dl, _) = capped_downloader(&[("z0", 10), ("z1", 10)], no_hedge_limits(), cap_one());
        for (name, ms) in [("z0", 10), ("z1", 10)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let hold_z0 = ra
            .try_acquire(&ReplicaName::new("z0").unwrap(), 4096)
            .unwrap();
        let _hold_z1 = ra
            .try_acquire(&ReplicaName::new("z1").unwrap(), 4096)
            .unwrap();
        let (out, ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "freed-z0", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(150)).await;
                drop(hold_z0);
            }
        );
        assert_eq!(out.expect("recovers via freed z0").used_replica_idx, 0);

        // 2) Two full deprioritized peers do not multiply the 1s final wait cap.
        let (dl, backend) = capped_downloader(
            &[("z0", 10), ("z1", 10), ("z2", 10)],
            no_hedge_limits(),
            cap_one(),
        );
        for name in ["z1", "z2"] {
            deprioritize_replica(&dl, &backend, name).await;
        }
        backend.set_fail(None);
        dl.scheduler.stats.seed(
            &ReplicaName::new("z0").unwrap(),
            Sample::from_millis(10, 4096, 0),
        );
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let _holds = ["z0", "z1", "z2"]
            .map(|r| ra.try_acquire(&ReplicaName::new(r).unwrap(), 4096).unwrap());
        let start = tokio::time::Instant::now();
        let err = read_sized(&dl, &["z0", "z1", "z2"], "dep-full", 4096, Some(4096))
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout), "{err:?}");
        assert!(
            start.elapsed() < Duration::from_millis(1_300),
            "{:?}",
            start.elapsed()
        );

        // 3) Unqueued predicted-wait rejection on deep peer z1 does not burn z0's final wait cap.
        let (dl, _) = capped_downloader(&[("z0", 50), ("z1", 400)], no_hedge_limits(), cap_one());
        for (name, ms) in [("z0", 50), ("z1", 400)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z1 = ReplicaName::new("z1").unwrap();
        let z1_timing = dl.scheduler.stats.model(&z1).permit_timing(4096);
        let _hold_z1 = ra.try_acquire_with_timing(&z1, 4096, z1_timing).unwrap();
        let far = tokio::time::Instant::now() + Duration::from_secs(10);
        // Queue 3 waiters on z1 so predicted wait (4 * 400 ms = 1600 ms) exceeds final cap (1 s).
        let z1_waiters: Vec<_> = (0..3)
            .map(|_| {
                let (ra, z1) = (Arc::clone(&ra), z1.clone());
                tokio::spawn(async move {
                    let _ = ra
                        .acquire_with_timing(
                            &z1,
                            4096,
                            far,
                            z1_timing,
                            crate::object_store::admission::WaitPolicy::Spill,
                        )
                        .await;
                })
            })
            .collect();
        tokio::task::yield_now().await;
        let mut bg = tokio::task::JoinSet::new();
        for i in 0..5 {
            let dl = dl.clone();
            bg.spawn(async move {
                let _ = read_sized(&dl, &["z0"], format!("z0-{i}"), 4096, Some(4096)).await;
            });
        }
        tokio::task::yield_now().await;
        let out = read_sized(&dl, &["z0", "z1"], "short-q", 4096, Some(4096))
            .await
            .expect("z0 drains within 1s after z1 unqueued rejection");
        assert_eq!(out.used_replica_idx, 0);
        bg.abort_all();
        for w in z1_waiters {
            w.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn global_full_body_retry_still_falls_back_to_escaped_primary() {
        use crate::object_store::admission::try_acquire_copy;

        let (dl, script) = scripted_downloader([("peer", 5, 5, true), ("local", 5, 5, false)]);
        let dl = dl
            .with_test_limits(DownloadLimits {
                max_inflight_requests: 2,
                high_priority_reserve_percent: 0,
                ..no_hedge_limits()
            })
            .unwrap()
            .with_replica_limits(cap_one())
            .unwrap();
        for (r, ms) in [("local", 5), ("peer", 15)] {
            seed(&dl, r, Sample::from_millis(ms, 4, 1));
        }
        let local = ReplicaName::new("local").unwrap();
        let hold = try_acquire_copy(
            dl.admission(),
            Priority::Normal,
            dl.scheduler.replica_admission.as_deref(),
            &local,
            4,
            None,
        )
        .into_permit()
        .unwrap();
        let start = tokio::time::Instant::now();
        let config = S3RequestConfig::default();
        let (out, (), ()) = tokio::join!(
            fetch_with_config(&dl, &["local", "peer"], &config),
            async {
                sleep(Duration::from_millis(105)).await;
                assert_eq!(script.requests.load(Ordering::SeqCst), 1);
                let permit = dl
                    .admission()
                    .acquire(
                        Priority::Normal,
                        4,
                        start + Duration::from_secs(1),
                        Some(MIN_WAIT),
                    )
                    .await
                    .unwrap();
                sleep(Duration::from_millis(30)).await;
                drop(permit);
            },
            async {
                sleep(Duration::from_millis(115)).await;
                drop(hold);
            }
        );
        assert_eq!(out.expect("falls back to local").used_replica_idx, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn full_untried_replica_prevents_false_miss_after_final_wait() {
        for (download_timeout, local_ms) in [
            (Duration::from_secs(10), 10),
            (Duration::from_millis(1200), 140),
        ] {
            let (dl, script) =
                scripted_downloader([("peer", 60, 0, false), ("local", local_ms, 0, false)]);
            script.service_errors.lock().extend([(0, 404), (1, 404)]);
            let dl = dl
                .with_test_limits(DownloadLimits {
                    download_timeout,
                    ..no_hedge_limits()
                })
                .unwrap()
                .with_replica_limits(cap_one())
                .unwrap();
            for name in ["local", "peer", "other"] {
                seed_latency(&dl, name, 10);
            }
            for name in ["peer", "other"] {
                record_outcome(&dl, name, Outcome::Failure);
            }
            let ra = dl.scheduler.replica_admission.as_ref().unwrap();
            let local = ra
                .try_acquire(&ReplicaName::new("local").unwrap(), 4)
                .unwrap();
            let _other = ra
                .try_acquire(&ReplicaName::new("other").unwrap(), 4)
                .unwrap();
            let config = S3RequestConfig::default();
            let (out, ()) = tokio::join!(
                fetch_with_config(&dl, &["local", "peer", "other"], &config),
                async {
                    sleep(Duration::from_millis(1020)).await;
                    drop(local);
                }
            );
            assert!(
                matches!(out, Err(DownloadError::AdmissionTimeout)),
                "download_timeout={download_timeout:?}: {out:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn requeued_final_wait_still_allows_hedge_to_newly_freed_replica() {
        let (dl, backend) = capped_downloader(
            &[("z0", 10), ("z1", 6000)],
            DownloadLimits {
                hedge_budget_percent: 100,
                ..no_hedge_limits()
            },
            cap_one(),
        );
        for (name, ms) in [("z0", 10), ("z1", 20)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let hold_z0 = ra
            .try_acquire(&ReplicaName::new("z0").unwrap(), 4096)
            .unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        // Establish a 400 ms pace on z1 via a real hold so 4 queued waiters predict > 1 s wait
        // and z1 initially rejects even a final wait.
        let seed_z1 = ra.try_acquire(&z1, 4096).unwrap();
        sleep(Duration::from_millis(400)).await;
        drop(seed_z1);
        let hold_z1 = ra.try_acquire(&z1, 4096).unwrap();
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut waiters: Vec<_> = (0..4)
            .map(|_| Box::pin(ra.acquire(&z1, 4096, wait_deadline)))
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }
        let (out, (), ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "available", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(300)).await;
                drop(waiters);
                drop(hold_z1);
            },
            async {
                sleep(Duration::from_millis(1110)).await;
                assert_eq!(backend.calls("z1"), 1);
                drop(hold_z0);
            }
        );
        let out = out.expect("hedges back to freed z0 after requeued final timeout");
        assert_eq!((out.hedged, out.used_replica_idx), (true, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn clustered_cancellations_on_saturated_primary_still_spill_to_peer() {
        let (dl, _) = capped_downloader(
            &[("z0", 100), ("z1", 110)],
            no_hedge_limits(),
            ReplicaLimits {
                max_inflight_requests: Some(2),
                ..ReplicaLimits::default()
            },
        );
        for (name, ms) in [("z0", 100), ("z1", 110)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z0 = ReplicaName::new("z0").unwrap();
        let timing = dl.scheduler.stats.model(&z0).permit_timing(4096);
        let _active: Vec<_> = (0..2)
            .map(|_| ra.try_acquire_with_timing(&z0, 4096, timing).unwrap())
            .collect();
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut waiters: Vec<_> = (0..8)
            .map(|_| {
                Box::pin(ra.acquire_with_timing(
                    &z0,
                    4096,
                    far,
                    timing,
                    crate::object_store::admission::WaitPolicy::Spill,
                ))
            })
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }
        // Cancel 6 queued waiters in a burst; remaining 2 waiters + 1 arrival across 2 active
        // 100 ms permits still predict 150 ms wait (250 ms > 165 ms peer) -> spills to z1.
        waiters.drain(2..);
        let out = read_sized(&dl, &["z0", "z1"], "after-cancels", 4096, Some(4096))
            .await
            .expect("spills to peer z1");
        assert_eq!(out.used_replica_idx, 1);
        drop(waiters);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_recovery_probe_does_not_mark_idle_backup_replica_overdue() {
        // z0 runs a 35 ms probe that fails while z1 holds the pre-reserved backup (20 ms median,
        // 20 ms overdue threshold, 40 ms rescue grace). At +30 ms (past z1's overdue threshold,
        // before probe failure or rescue), the idle backup on z1 must not flip overdue; when z0
        // fails at +35 ms and fallback retargets to z2, both replica and global permits activate
        // fresh with z2's 60 ms timing.
        let (dl, backend) = capped_downloader(
            &[("z0", 35), ("z1", 20), ("z2", 60)],
            DownloadLimits {
                max_inflight_requests: 2,
                high_priority_reserve_percent: 0,
                ..no_hedge_limits()
            },
            cap_one(),
        );
        for (name, ms) in [("z0", 35), ("z1", 20), ("z2", 60)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        deprioritize_replica(&dl, &backend, "z0").await;
        sleep(Duration::from_secs(60)).await;

        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z1 = ReplicaName::new("z1").unwrap();
        let z2 = ReplicaName::new("z2").unwrap();
        let probe_read = read_sized(&dl, &["z0", "z1", "z2"], "slow-probe", 4096, Some(4096));
        let inspector = async {
            // At +30 ms: past z1's 20 ms overdue_after, before z0 fails at 35 ms.
            sleep(Duration::from_millis(30)).await;
            let hr = ra.headroom(&z1, 4096);
            assert!(!hr.has_headroom, "backup still holds z1 slot");
            assert_eq!(
                hr.predicted_wait, None,
                "idle standby backup must not age into an overdue stall on z1"
            );

            // Deprioritize z1 before z0 fails at +35 ms so fallback retargets to z2.
            let timeline = RequestTimeline::default();
            dl.scheduler
                .stats
                .begin(&z1, None, &timeline, 4096, Duration::from_millis(50))
                .complete(Outcome::Failure);

            // After z0 fails at +35 ms, fail z1 so z2 (started at +35 ms) completes the read.
            sleep(Duration::from_millis(6)).await;
            backend.set_fail(Some("z1"));

            // At +39 ms (4 ms after z2 activates, before z1's 40 ms rescue): z1 is free, z2 has
            // 56 ms left on its fresh 60 ms timing, and global combines two healthy 60 ms permits
            // (30 ms, not overdue).
            sleep(Duration::from_millis(3)).await;
            assert!(ra.headroom(&z1, 4096).has_headroom);
            assert_eq!(
                ra.headroom(&z2, 4096).predicted_wait,
                Some(Duration::from_millis(56)),
                "retargeted backup should start z2 timing fresh at execution start"
            );
            let z2_timing = dl.scheduler.stats.model(&z2).permit_timing(4096);
            let fill_global = dl
                .admission()
                .try_acquire_with_timing(Priority::Normal, 4096, z2_timing)
                .unwrap();
            assert_eq!(
                dl.admission()
                    .headroom(Priority::Normal, 4096)
                    .predicted_wait,
                Some(Duration::from_millis(30)),
                "global backup permit should carry fresh z2 timing, not aged z1 timing"
            );
            drop(fill_global);
        };
        let (out, ()) = tokio::join!(probe_read, inspector);
        let out = out.expect("retargeted z2 backup completes");
        assert_eq!((out.primary_replica_idx, out.used_replica_idx), (0, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_unmeasured_copy_and_denied_hedge_credit_do_not_poison_baseline() {
        let (dl, _) = capped_downloader(
            &[("z0", 100), ("z1", 100)],
            DownloadLimits {
                max_inflight_requests: 2,
                high_priority_reserve_percent: 0,
                hedge_budget_percent: 100,
                ..no_hedge_limits()
            },
            cap_one(),
        );
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());

        // Establish 100 ms untimed baseline_hold on global and z1 via one completed read.
        read_sized(&dl, &["z1"], "seed-baseline", 4096, Some(4096))
            .await
            .unwrap();
        // Cancel an unmeasured 64 KiB read on z1 after 2 ms; incomplete release must not shrink
        // baseline_hold.
        {
            let mut cancelled = Box::pin(read_sized(
                &dl,
                &["z1"],
                "cancel-fast",
                65_536,
                Some(65_536),
            ));
            assert!(futures::poll!(cancelled.as_mut()).is_pending());
            sleep(Duration::from_millis(2)).await;
            drop(cancelled);
        }

        // Drain hedge credits, then let a measured 64 KiB read on z0 trigger a header hedge
        // targeting unmeasured z1 that gets denied credit after reserving capacity.
        dl.scheduler
            .stats
            .seed(&z0, Sample::from_millis(10, 65_536, 0));
        while let Some(permit) = dl.scheduler.attempt_budget.try_hedge(&z1) {
            drop(permit.start());
        }
        read_sized(&dl, &["z0", "z1"], "denied-hedge", 65_536, Some(65_536))
            .await
            .unwrap();

        // An active untimed hold on z1 must still inherit the full 100 ms baseline_hold (not shrunk
        // toward 2 ms or 0 ms by the cancelled copy or credit-denied hedge).
        let hold = ra.try_acquire(&z1, 65_536).unwrap();
        assert_eq!(
            ra.headroom(&z1, 65_536).predicted_wait,
            Some(Duration::from_millis(100))
        );
        drop(hold);
    }

    #[tokio::test(start_paused = true)]
    async fn global_wait_does_not_burn_final_replica_wait() {
        let (dl, backend) = capped_downloader(
            &[("z0", 50), ("z1", 50)],
            DownloadLimits {
                max_inflight_requests: 1,
                high_priority_reserve_percent: 0,
                ..no_hedge_limits()
            },
            cap_one(),
        );
        for name in ["z0", "z1"] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(50, 4096, 0),
            );
        }
        deprioritize_replica(&dl, &backend, "z1").await;
        backend.set_fail(None);
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let seed = ra.try_acquire(&z0, 4096).unwrap();
        sleep(Duration::from_millis(400)).await;
        drop(seed);
        let _hold_z0 = ra.try_acquire(&z0, 4096).unwrap();
        let far = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut waiters: Vec<_> = (0..4)
            .map(|_| Box::pin(ra.acquire(&z0, 4096, far)))
            .collect();
        for waiter in &mut waiters {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        let hold_z1 = ra.try_acquire(&z1, 4096).unwrap();

        let global = Arc::clone(dl.admission());
        let g_hold = global.try_acquire(Priority::Normal, 4096).unwrap();
        let (out, (), ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1"], "global-then-reject", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(10)).await;
                drop(g_hold);
            },
            async {
                sleep(Duration::from_millis(100)).await;
                drop(hold_z1);
            }
        );
        let out =
            out.expect("z0 rejected the copy without queueing it, so z1's final wait is unspent");
        assert_eq!(out.used_replica_idx, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn all_replica_overload_queues_on_best_local_replica_instead_of_worst_remote() {
        let (dl, _) = capped_downloader(
            &[("z0", 50), ("z1", 60), ("z2", 120)],
            no_hedge_limits(),
            cap_one(),
        );
        for (name, ms) in [("z0", 50), ("z1", 60), ("z2", 120)] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(ms, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let z2 = ReplicaName::new("z2").unwrap();
        let far = tokio::time::Instant::now() + Duration::from_secs(10);

        let block_replica = |replica: &ReplicaName, queued_count: usize| {
            let dl = dl.clone();
            let ra = Arc::clone(&ra);
            let replica = replica.clone();
            async move {
                let timing = dl.scheduler.stats.model(&replica).permit_timing(4096);
                let hold = ra.try_acquire_with_timing(&replica, 4096, timing).unwrap();
                let mut waiters: Vec<_> = (0..queued_count)
                    .map(|_| {
                        let ra = Arc::clone(&ra);
                        let replica = replica.clone();
                        Box::pin(async move {
                            ra.acquire_with_timing(
                                &replica,
                                4096,
                                far,
                                timing,
                                crate::object_store::admission::WaitPolicy::HardShed,
                            )
                            .await
                        })
                    })
                    .collect();
                for waiter in &mut waiters {
                    assert!(futures::poll!(waiter.as_mut()).is_pending());
                }
                (hold, waiters)
            }
        };

        // All three replicas exceed the 100 ms Spill threshold: z0 (~200 ms local), z1 (~300 ms
        // remote), z2 (~720 ms remote). Pass 1 must escape all three under Spill and Pass 2 must
        // place the HardShed wait on local z0 rather than worst remote z2.
        let (hold_z0, waiters_z0) = block_replica(&z0, 3).await;
        let (_hold_z1, _waiters_z1) = block_replica(&z1, 4).await;
        let (_hold_z2, _waiters_z2) = block_replica(&z2, 5).await;

        let (out, ()) = tokio::join!(
            read_sized(&dl, &["z0", "z1", "z2"], "best-overload", 4096, Some(4096)),
            async {
                sleep(Duration::from_millis(20)).await;
                assert_eq!(ra.headroom(&z0, 4096).waiting, 4, "must queue on local z0");
                assert_eq!(
                    ra.headroom(&z2, 4096).waiting,
                    5,
                    "must not queue on worst z2"
                );
                drop(waiters_z0);
                drop(hold_z0);
            }
        );
        let out = out.expect("completes on best local replica z0");
        assert_eq!(out.used_replica_idx, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_primary_and_busy_peer_queues_on_healthy_peer_under_hard_shed() {
        let (dl, _) = capped_downloader(&[("z0", 50), ("z1", 50)], no_hedge_limits(), cap_one());
        for name in ["z0", "z1"] {
            dl.scheduler.stats.seed(
                &ReplicaName::new(name).unwrap(),
                Sample::from_millis(50, 4096, 0),
            );
        }
        let ra = Arc::clone(dl.scheduler.replica_admission.as_ref().unwrap());
        let z0 = ReplicaName::new("z0").unwrap();
        let z1 = ReplicaName::new("z1").unwrap();
        let timing = dl.scheduler.stats.model(&z0).permit_timing(4096);

        // Stall z0 for 500 ms so its Spill wait (500 ms) exceeds healthy z1's busy queue (250 ms),
        // even though z0's blip-first HardShed wait would be only 50 ms.
        let _stalled_z0 = ra.try_acquire_with_timing(&z0, 4096, timing).unwrap();
        sleep(Duration::from_millis(500)).await;

        let hold_z1 = ra.try_acquire_with_timing(&z1, 4096, timing).unwrap();
        let far = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut waiters_z1: Vec<_> = (0..4)
            .map(|_| {
                Box::pin(ra.acquire_with_timing(
                    &z1,
                    4096,
                    far,
                    timing,
                    crate::object_store::admission::WaitPolicy::HardShed,
                ))
            })
            .collect();
        for waiter in &mut waiters_z1 {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }

        let (out, ()) = tokio::join!(
            read_sized(
                &dl,
                &["z0", "z1"],
                "healthy-peer-hard-shed",
                4096,
                Some(4096)
            ),
            async {
                sleep(Duration::from_millis(20)).await;
                assert_eq!(
                    ra.headroom(&z1, 4096).waiting,
                    5,
                    "must requeue on healthy z1"
                );
                assert_eq!(
                    ra.headroom(&z0, 4096).waiting,
                    0,
                    "must not queue on stalled z0"
                );
                drop(waiters_z1);
                drop(hold_z1);
            }
        );
        let out = out.expect("completes on healthy peer z1 instead of getting stuck behind z0");
        assert_eq!(out.used_replica_idx, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn streaming_ingress_records_in_flight_timed_out_and_failed_bytes_without_double_counting()
     {
        let throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let first_chunk = Bytes::from(vec![b'a'; 300 * 1024]);
        let second_chunk = Bytes::from(vec![b'b'; 100 * 1024]);
        let total_len = first_chunk.len() + second_chunk.len();

        let slow_complete_body = SdkBody::from_body_1_x(StreamBody::new(async_stream::stream! {
            yield Ok::<_, io::Error>(Frame::data(first_chunk.clone()));
            sleep(Duration::from_secs(2)).await;
            yield Ok(Frame::data(second_chunk.clone()));
        }));
        let timed_out_body = SdkBody::from_body_1_x(StreamBody::new(async_stream::stream! {
            yield Ok::<_, io::Error>(Frame::data(Bytes::from(vec![b'c'; 128 * 1024])));
            std::future::pending::<()>().await;
        }));
        let stream_err_body = SdkBody::from_body_1_x(StreamBody::new(async_stream::stream! {
            yield Ok::<_, io::Error>(Frame::data(Bytes::from(vec![b'd'; 64 * 1024])));
            yield Err(io::Error::other("connection reset"));
        }));
        let retry_ok_body = SdkBody::from(vec![b'e'; 512 * 1024]);

        let client = s3_client_with_connector(
            QueuedConnector {
                responses: Mutex::new(VecDeque::from([
                    ("zone-a", resp_206_body(total_len, &[], slow_complete_body)),
                    ("zone-a", resp_206_body(512 * 1024, &[], timed_out_body)),
                    ("zone-a", resp_206_body(512 * 1024, &[], stream_err_body)),
                    ("zone-a", resp_206_body(512 * 1024, &[], retry_ok_body)),
                ])),
                ranges_seen: Arc::new(Mutex::new(Vec::new())),
            },
            1,
        );
        let limits = DownloadLimits {
            replica_timeout: Duration::from_secs(12),
            download_timeout: Duration::from_secs(12),
            hedge_budget_percent: 0,
            ..DownloadLimits::default()
        };
        let dl = Downloader::new(client, limits, throughput.clone()).unwrap();
        let replicas = ReplicaList::from(ReplicaName::new("zone-a").unwrap());
        let config = S3RequestConfig::default();

        // In-flight bytes appear in SlidingThroughput as chunks arrive, and completing does not
        // double-count them.
        let streaming_range = 0..total_len as u64;
        let (out, mid_bps) = tokio::join!(
            dl.download(
                &replicas,
                ObjectKey::new("streaming-ok").unwrap(),
                &streaming_range,
                Some(total_len as u64),
                &config,
            ),
            async {
                sleep(Duration::from_secs(1)).await;
                throughput.lock().bps(Duration::from_secs(10))
            }
        );
        assert_eq!(out.unwrap().piece.data.len(), total_len);
        assert!((mid_bps - f64::from(300 * 1024) / 10.0).abs() < 1e-6);
        sleep(Duration::from_secs(1)).await;
        let after_ok = throughput.lock().bps(Duration::from_secs(10));
        assert!((after_ok - total_len as f64 / 10.0).abs() < 1e-6);

        let range_512k = 0..(512 * 1024);
        // Chunks are charged to their arrival bucket immediately while stalled, never deferred
        // into a delayed spike when a long timeout cancels the download.
        sleep(Duration::from_secs(11)).await;
        let (err, stalled_bps) = tokio::join!(
            dl.download(
                &replicas,
                ObjectKey::new("streaming-timeout").unwrap(),
                &range_512k,
                Some(512 * 1024),
                &config,
            ),
            async {
                sleep(Duration::from_secs(1)).await;
                throughput.lock().bps(Duration::from_secs(10))
            }
        );
        let err = err.unwrap_err();
        assert!(matches!(err, DownloadError::Timeout { .. }), "{err:?}");
        assert!((stalled_bps - f64::from(128 * 1024) / 10.0).abs() < 1e-6);
        sleep(Duration::from_secs(1)).await;
        assert!(
            throughput.lock().bps(Duration::from_secs(10)).abs() < 1e-6,
            "stalled timeout must not create a delayed spike after arrival window rolled out"
        );

        // Mid-body streaming errors still retain received bytes when a same-replica retry succeeds.
        sleep(Duration::from_secs(11)).await;
        let out = dl
            .download(
                &replicas,
                ObjectKey::new("streaming-err").unwrap(),
                &range_512k,
                Some(512 * 1024),
                &config,
            )
            .await
            .unwrap();
        assert_eq!(out.piece.data.len(), 512 * 1024);
        sleep(Duration::from_secs(1)).await;
        assert!(
            (throughput.lock().bps(Duration::from_secs(10)) - f64::from((64 + 512) * 1024) / 10.0)
                .abs()
                < 1e-6
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_primary_after_body_hedge_win_records_received_ingress_bytes() {
        let throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let len = 512 * 1024;
        let partial_primary = SdkBody::from_body_1_x(StreamBody::new(async_stream::stream! {
            yield Ok::<_, io::Error>(Frame::data(Bytes::from(vec![b'p'; 128 * 1024])));
            std::future::pending::<()>().await;
        }));
        let winning_hedge = SdkBody::from(vec![b'h'; len]);

        let client = s3_client_with_connector(
            QueuedConnector {
                responses: Mutex::new(VecDeque::from([
                    ("zone-a", resp_206_body(len, &[], partial_primary)),
                    ("zone-b", resp_206_body(len, &[], winning_hedge)),
                ])),
                ranges_seen: Arc::new(Mutex::new(Vec::new())),
            },
            1,
        );
        let dl = Downloader::new(
            client,
            DownloadLimits {
                hedge_budget_percent: 100,
                ..DownloadLimits::default()
            },
            throughput.clone(),
        )
        .unwrap();
        for replica in ["zone-a", "zone-b"] {
            let replica = ReplicaName::new(replica).unwrap();
            for _ in 0..8 {
                dl.scheduler
                    .stats
                    .seed(&replica, Sample::from_millis(10, len as u64, 10));
            }
        }
        let replicas =
            ReplicaList::new(["zone-a", "zone-b"].map(|r| ReplicaName::new(r).unwrap())).unwrap();

        let out = dl
            .download(
                &replicas,
                ObjectKey::new("hedged-obj").unwrap(),
                &(0..len as u64),
                Some(len as u64),
                &S3RequestConfig::default(),
            )
            .await
            .unwrap();
        assert_eq!(out.used_replica_idx, 1);
        assert!(out.hedged);

        sleep(Duration::from_secs(1)).await;
        let expected = (128 * 1024 + len) as f64;
        let got = throughput.lock().bps(Duration::from_secs(10)) * 10.0;
        assert!(
            (got - expected).abs() < 1e-6,
            "expected winning {len} + cancelled primary 131072 = {expected}, got {got}"
        );
    }

    #[rstest]
    #[case::buffered("buffered", None, 1000.0, true)]
    #[case::partial("partial", None, 1000.0, true)]
    #[case::overshot("overshot", None, 1500.0, true)]
    #[case::rejected_checksum("buffered", Some(Checksum::Crc64Nvme(0)), 1000.0, false)]
    #[tokio::test(start_paused = true)]
    async fn backend_ingress_accounting_handles_buffered_partial_overshot_and_rejected_reads(
        #[case] key: &str,
        #[case] checksum: Option<Checksum>,
        #[case] expected_bytes: f64,
        #[case] expect_ok: bool,
    ) {
        #[derive(Debug)]
        struct CustomIngressBackend;

        impl super::Backend for CustomIngressBackend {
            type Config = ();
            type Replica = ();
            type Request = ();

            fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
                Some(())
            }

            fn prepare_request(
                &self,
                _: super::PrepareRequest<'_, Self>,
            ) -> Result<(), &'static str> {
                Ok(())
            }

            fn read(
                &self,
                request: super::ReadRequest<'_, Self>,
            ) -> impl Future<Output = Result<super::ObjectPiece, DownloadError>> + Send
            {
                let data = Bytes::from(vec![b'z'; 1000]);
                if &**request.object == "partial" {
                    request.received_bytes(400);
                } else if &**request.object == "overshot" {
                    request.received_bytes(1500);
                }
                std::future::ready(Ok(super::ObjectPiece::new(0, data, 1000)))
            }
        }

        let throughput = Arc::new(Mutex::new(SlidingThroughput::default()));
        let dl = Downloader::new(
            CustomIngressBackend,
            DownloadLimits {
                hedge_budget_percent: 0,
                ..DownloadLimits::default()
            },
            throughput.clone(),
        )
        .unwrap();
        let replicas = ReplicaList::from(ReplicaName::new("r0").unwrap());
        let object = ObjectKey::new(key).unwrap();
        let range = 0..1000;
        let read = super::DirectRead {
            backend: &CustomIngressBackend,
            config: &(),
            replicas: vec![()],
            prepared: &(),
        };
        let result = dl
            .scheduler
            .download_prepared(
                super::DownloadRequest {
                    replicas: &replicas,
                    object: &object,
                    range: &range,
                    object_size: Some(1000),
                    checksum,
                },
                &read,
            )
            .await;
        assert_eq!(result.is_ok(), expect_ok, "{result:?}");
        sleep(Duration::from_secs(1)).await;
        let got = throughput.lock().bps(Duration::from_secs(10)) * 10.0;
        assert!(
            (got - expected_bytes).abs() < 1e-6,
            "{key}: expected {expected_bytes}, got {got}"
        );
    }
}
