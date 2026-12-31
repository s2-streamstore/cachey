//! HTTP/2 client for Cachey servers with pack-and-spill connection pooling, load-aware rendezvous
//! routing, and background `/stats` health monitoring.
//!
//! Connections always use HTTP/2: [`TlsMode::Standard`] and [`TlsMode::InsecureSelfSigned`]
//! enforce TLS 1.3 with ALPN `h2` (use [`TlsMode::Standard`] for public/system-CA certificates,
//! [`TlsMode::Custom`] for a custom `rustls::ClientConfig`, or [`TlsMode::InsecureSelfSigned`]
//! only for private networks using Cachey's `--tls-self`), while [`TlsMode::Plaintext`] uses
//! HTTP/2 prior-knowledge (`h2c`, `http://`, default port `80`) for Cachey's default unencrypted
//! listener.
//!
//! Note: single-frame responses return hyper's received [`Bytes`] buffer directly without copying;
//! callers retaining many small responses long-term alongside large transfers may wish to copy out
//! small slices (`Bytes::copy_from_slice`) to avoid holding larger frame allocations.

mod endpoints;
mod metrics;
mod pool;
mod routing;
#[cfg(test)]
mod test_util;
mod transport;

use std::{borrow::Cow, fmt, io, ops::Range, pin::Pin, sync::Arc, time::Duration};

use bytes::{Bytes, BytesMut};
pub use cachey_common as common;
pub use cachey_common::Priority;
use cachey_common::{
    Checksum, MAX_RANGE_END, ObjectKey, ObjectKind, PAGE_SIZE, ReplicaList, ReplicaName,
    STATS_PATH, Stats, fetch_path,
    headers::{
        C0_BACKEND, C0_CHECKSUM, C0_CONFIG, C0_EXACT, C0_EXACT_TRUE, C0_OBJECT_SIZE, C0_REPLICA,
        range_header_value, validate_checksum_request,
    },
};
use http::{
    HeaderMap, HeaderValue, Method, StatusCode, Version,
    header::{CONTENT_RANGE, RANGE},
    uri::{Authority, Parts as UriParts, PathAndQuery, Scheme},
};
use http_body::Body as _;
use rand::{RngExt as _, SeedableRng as _, TryRng as _, rngs::SysRng};
use smallvec::SmallVec;
use smol_str::SmolStrBuilder;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::watch,
    task::JoinSet,
    time::Instant,
};
use tokio_util::task::AbortOnDropHandle;

pub use self::{
    endpoints::{Endpoint, Endpoints, InvalidEndpoint},
    metrics::{HISTOGRAMS, describe},
    pool::PoolConfig,
    routing::LoadBounds,
    transport::{TlsMode, TransportError},
};
use self::{
    metrics::ProfileMetrics,
    pool::{ClientPool, RequestMode, ResponseError, with_deadline},
    routing::EndpointRouter,
    transport::{EmptyBody, StreamDialer, build_connector, erase_connector, is_per_stream_reset},
};

const MAX_STATS_BODY_BYTES: usize = 64 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 1024;
const MAX_PROFILE_REPLICAS: usize = 64;
const ERROR_BODY_TIMEOUT: Duration = Duration::from_millis(250);
const DEFAULT_IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(90);

/// Request and connection timeouts for [`CacheyClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// TCP + TLS + HTTP/2 handshake timeout per connection dial (default: `1 s`).
    ///
    /// With [`TlsMode::Plaintext`], the client HTTP/2 prior-knowledge handshake completes upon TCP
    /// connect without waiting for server `SETTINGS`, so an unresponsive peer is bounded by
    /// `fetch` / `stats` instead.
    pub connect: Duration,
    /// Default per-attempt timeout for [`CacheyClient::fetch`] / [`CacheyClient::fetch_verified`]
    /// (default: `12 s`, leaving headroom above Cachey server's default `10 s` download + `1 s`
    /// response admission budgets). Can be overridden per workload via
    /// [`Profile::with_fetch_timeout`]. A failover retry on a peer endpoint receives its own
    /// attempt timeout.
    pub fetch: Duration,
    /// Timeout for each `/stats` poll request (default: `1 s`).
    pub stats: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(1),
            fetch: Duration::from_secs(12),
            stats: Duration::from_secs(1),
        }
    }
}

impl Timeouts {
    fn validate(self) -> Result<(), &'static str> {
        if self.connect.is_zero() {
            return Err("connect timeout must be positive");
        }
        if self.fetch.is_zero() {
            return Err("fetch timeout must be positive");
        }
        if self.stats.is_zero() {
            return Err("stats timeout must be positive");
        }
        Ok(())
    }
}

/// Configuration for [`CacheyClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub timeouts: Timeouts,
    pub tls: TlsMode,
    pub normal_pool: PoolConfig,
    pub high_priority_pool: PoolConfig,
    pub idle_conn_timeout: Duration,
    pub load_bounds: LoadBounds,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            timeouts: Timeouts::default(),
            tls: TlsMode::Standard,
            normal_pool: PoolConfig::normal(),
            high_priority_pool: PoolConfig::high_priority(),
            idle_conn_timeout: DEFAULT_IDLE_CONN_TIMEOUT,
            load_bounds: LoadBounds::default(),
        }
    }
}

/// Error returned when constructing [`CacheyClient`] or configuring a [`Profile`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    #[error("invalid configuration: {0}")]
    Invalid(&'static str),
    #[error("invalid Cachey header value: {0}")]
    InvalidHeaderValue(#[from] http::header::InvalidHeaderValue),
    #[error("failed to load native root certificates: {0}")]
    NativeCerts(String),
    #[error("no usable native root certificates found")]
    NoRootCerts,
    #[error("custom rustls ClientConfig must advertise HTTP/2 ALPN (`h2`)")]
    MissingH2Alpn,
    #[error("failed to configure TLS 1.3 client: {0}")]
    Rustls(#[from] rustls::Error),
}

/// Per-workload routing and Cachey header profile.
#[derive(Debug, Clone)]
pub struct Profile {
    kind: Cow<'static, str>,
    replicas: SmallVec<[HeaderValue; 3]>,
    config: Option<HeaderValue>,
    backend: Option<HeaderValue>,
    priority: Priority,
    fetch_timeout: Option<Duration>,
    metrics: ProfileMetrics,
}

impl Profile {
    /// Creates a profile for `kind` and `replicas` at [`Priority::Normal`].
    ///
    /// When the `metrics` feature is enabled, install the global `metrics` recorder before
    /// constructing `Profile` (which binds metric handles and registers descriptions via
    /// [`describe`]).
    pub fn new(
        kind: impl Into<Cow<'static, str>>,
        replicas: impl IntoIterator<Item: AsRef<str>>,
    ) -> Result<Self, ConfigError> {
        let kind = kind.into();
        ObjectKind::validate(kind.as_ref()).map_err(ConfigError::Invalid)?;
        let replicas = match ReplicaList::try_from_iter(
            replicas
                .into_iter()
                .map(|replica| ReplicaName::new(replica.as_ref()).map_err(ConfigError::Invalid)),
        )? {
            None => {
                // Cachey uses `kind` as the default replica name when `C0-Replica` is omitted.
                ReplicaName::validate(kind.as_ref()).map_err(ConfigError::Invalid)?;
                SmallVec::new()
            }
            Some(unique) => {
                if unique.len() > MAX_PROFILE_REPLICAS {
                    return Err(ConfigError::Invalid("too many distinct replicas"));
                }
                unique
                    .iter()
                    .map(|name| Ok(HeaderValue::from_str(name.as_ref())?))
                    .collect::<Result<SmallVec<[HeaderValue; 3]>, ConfigError>>()?
            }
        };
        let metrics = ProfileMetrics::new(kind.clone());
        Ok(Self {
            kind,
            replicas,
            config: None,
            backend: None,
            priority: Priority::Normal,
            fetch_timeout: None,
            metrics,
        })
    }

    pub fn with_config(mut self, config: &str) -> Result<Self, ConfigError> {
        self.config = Some(HeaderValue::from_str(config)?);
        Ok(self)
    }

    pub fn with_backend(mut self, backend: &str) -> Result<Self, ConfigError> {
        self.backend = Some(HeaderValue::from_str(backend)?);
        Ok(self)
    }

    /// Sets the workload [`Priority`], selecting both the isolated HTTP/2 connection pool and the
    /// matching `/stats` response-memory utilization bucket (default: [`Priority::Normal`]).
    #[must_use]
    pub const fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Overrides [`Timeouts::fetch`] per attempt for fetches using this profile.
    pub fn with_fetch_timeout(mut self, timeout: Duration) -> Result<Self, ConfigError> {
        if timeout.is_zero() {
            return Err(ConfigError::Invalid(
                "profile fetch timeout must be positive",
            ));
        }
        self.fetch_timeout = Some(timeout);
        Ok(self)
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        &self.kind
    }

    #[must_use]
    pub const fn priority(&self) -> Priority {
        self.priority
    }

    #[must_use]
    pub const fn fetch_timeout(&self) -> Option<Duration> {
        self.fetch_timeout
    }
}

/// Optional request hints forwarded via `C0-*` headers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FetchHints {
    /// Expected full object size (`C0-Object-Size`).
    pub object_size: Option<u64>,
    /// Expected whole-object checksum (`C0-Checksum`), validated via
    /// [`cachey_common::headers::validate_checksum_request`] and always forwarded to Cachey.
    /// Requests violating single-page checksum rules fail immediately with
    /// [`ClientError::InvalidRequest`] rather than silently skipping verification.
    pub checksum: Option<Checksum>,
    /// Request and cache this exact range as a single entry (`C0-Exact: true`).
    pub exact: bool,
}

/// Streaming response-body digest verified by [`CacheyClient::fetch_verified`].
pub trait Digest: Default {
    type Output: PartialEq + fmt::Debug;

    fn update(&mut self, data: &[u8]);
    fn finalize(self) -> Self::Output;

    #[must_use]
    fn oneshot(data: &[u8]) -> Self::Output {
        let mut digest = Self::default();
        digest.update(data);
        digest.finalize()
    }
}

#[derive(Default)]
struct NoDigest;

impl Digest for NoDigest {
    type Output = ();

    fn update(&mut self, _data: &[u8]) {}

    fn finalize(self) {}

    fn oneshot(_data: &[u8]) {}
}

/// Error returned by [`CacheyClient::fetch`] and [`CacheyClient::fetch_verified`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error("no Cachey endpoints available")]
    NoEndpoints,
    #[error("invalid byte range {0:?}")]
    InvalidRange(Range<u64>),
    #[error("invalid Cachey request: {0}")]
    InvalidRequest(String),
    #[error("object not found (404 Not Found)")]
    NotFound,
    #[error("conflicting object metadata or checksum (409 Conflict)")]
    Conflict,
    #[error("range not satisfiable (416 Range Not Satisfiable)")]
    RangeNotSatisfiable,
    #[error("unprocessable Cachey request (422): {0}")]
    UnprocessableEntity(String),
    #[error("Cachey temporarily unavailable ({0})")]
    Unavailable(StatusCode),
    #[error("unexpected Cachey HTTP status ({0})")]
    UnexpectedStatus(StatusCode),
    #[error("invalid Cachey response: {0}")]
    InvalidResponse(String),
    #[error("response body length mismatch: expected {expected} bytes, got {actual}")]
    LengthMismatch { expected: usize, actual: usize },
    #[error("response body checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },
    #[error(transparent)]
    Transport(#[from] TransportError),
}

impl ClientError {
    /// Whether this error is conclusive across Cachey endpoints and should not trigger failover
    /// retry.
    #[must_use]
    pub const fn is_conclusive(&self) -> bool {
        matches!(
            self,
            Self::InvalidRange(_)
                | Self::InvalidRequest(_)
                | Self::NotFound
                | Self::Conflict
                | Self::RangeNotSatisfiable
                | Self::UnprocessableEntity(_)
                | Self::Transport(TransportError::InvalidUri(_))
        )
    }
}

#[derive(Debug, thiserror::Error)]
enum StatsError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("unexpected /stats status: {0}")]
    Status(StatusCode),
    #[error("/stats response exceeded {0} bytes")]
    TooLarge(usize),
    #[error("invalid /stats JSON: {0}")]
    Json(serde_json::Error),
}

impl StatsError {
    fn should_retire_timed_out(&self) -> bool {
        match self {
            Self::Transport(TransportError::Hyper(err)) => !is_per_stream_reset(err),
            Self::Transport(_) => true,
            Self::Status(_) | Self::TooLarge(_) | Self::Json(_) => false,
        }
    }
}

impl ResponseError for StatsError {
    fn transport_error(&self) -> Option<&TransportError> {
        match self {
            Self::Transport(err) => Some(err),
            Self::Status(_) | Self::TooLarge(_) | Self::Json(_) => None,
        }
    }
}

fn spawn_stats_monitor(
    handle: &tokio::runtime::Handle,
    router: EndpointRouter,
    normal_clients: Arc<ClientPool>,
    high_priority_clients: Arc<ClientPool>,
    stats_timeout: Duration,
    idle_conn_timeout: Duration,
    mut endpoints_rx: watch::Receiver<Arc<Endpoints>>,
) -> AbortOnDropHandle<()> {
    let cadence = router.poll_interval();
    AbortOnDropHandle::new(handle.spawn(async move {
        let initial_delay = random_initial_delay(cadence);
        let Some(mut next_poll) = Instant::now().checked_add(initial_delay) else {
            return;
        };
        let mut watch_open = true;
        let prune = |endpoints: &Endpoints| {
            router.retain_endpoints(endpoints);
            normal_clients.retain_endpoints(endpoints);
            high_priority_clients.retain_endpoints(endpoints);
        };

        loop {
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(next_poll) => {
                    let round_start = Instant::now();
                    let endpoints = endpoints_rx.borrow_and_update().clone();
                    poll_stats_round(
                        &router,
                        &normal_clients,
                        &high_priority_clients,
                        &endpoints,
                        &endpoints_rx,
                        stats_timeout,
                    )
                    .await;
                    let current = endpoints_rx.borrow_and_update().clone();
                    prune(&current);
                    normal_clients.evict_idle(&current, idle_conn_timeout);
                    high_priority_clients.evict_idle(&current, idle_conn_timeout);
                    let Some(next) = round_start.checked_add(cadence) else {
                        break;
                    };
                    next_poll = next;
                }
                res = endpoints_rx.changed(), if watch_open => {
                    if res.is_ok() {
                        let current = endpoints_rx.borrow_and_update().clone();
                        prune(&current);
                    } else {
                        watch_open = false;
                    }
                }
            }
        }
    }))
}

fn random_initial_delay(cadence: Duration) -> Duration {
    let mut seed = [0u8; 32];
    if SysRng.try_fill_bytes(&mut seed).is_err() {
        return Duration::ZERO;
    }
    let mut rng = rand::rngs::StdRng::from_seed(seed);
    rng.random_range(Duration::ZERO..cadence)
}

async fn poll_endpoint_stats(
    router: &EndpointRouter,
    normal_clients: &ClientPool,
    high_priority_clients: &ClientPool,
    endpoints_rx: &watch::Receiver<Arc<Endpoints>>,
    endpoint: &Endpoint,
    stats_timeout: Duration,
) -> Result<Stats, StatsError> {
    let checked_at = Instant::now();
    let result = fetch_stats_inner(high_priority_clients, endpoint, stats_timeout).await;
    if let Err(err) = &result {
        if err.should_retire_timed_out() {
            high_priority_clients.on_probe_transport_failure(endpoint, checked_at);
            normal_clients.on_probe_transport_failure(endpoint, checked_at);
        }
        tracing::warn!(%endpoint, %err, "failed to get Cachey /stats");
    }
    if endpoints_rx.borrow().contains(endpoint) {
        router.record_poll(
            endpoint.clone(),
            checked_at,
            Instant::now(),
            result.as_ref().ok().copied(),
        );
    }
    result
}

async fn poll_stats_round(
    router: &EndpointRouter,
    normal_clients: &Arc<ClientPool>,
    high_priority_clients: &Arc<ClientPool>,
    endpoints: &Endpoints,
    endpoints_rx: &watch::Receiver<Arc<Endpoints>>,
    stats_timeout: Duration,
) {
    const MAX_CONCURRENT_POLLS: usize = 32;

    let mut tasks = JoinSet::new();
    for endpoint in endpoints.iter() {
        while tasks.len() >= MAX_CONCURRENT_POLLS {
            let _ = tasks.join_next().await;
        }
        if !endpoints_rx.borrow().contains(endpoint) {
            continue;
        }
        let normal_clients = Arc::clone(normal_clients);
        let high_clients = Arc::clone(high_priority_clients);
        let router = router.clone();
        let endpoints_rx = endpoints_rx.clone();
        let endpoint = endpoint.clone();
        tasks.spawn(async move {
            let _ = poll_endpoint_stats(
                &router,
                &normal_clients,
                &high_clients,
                &endpoints_rx,
                &endpoint,
                stats_timeout,
            )
            .await;
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// HTTP/2 client for a cluster of Cachey servers with pack-and-spill connection pooling,
/// damped weighted-rendezvous routing, and `/stats`-driven health monitoring.
#[derive(Debug)]
pub struct CacheyClient {
    normal_clients: Arc<ClientPool>,
    high_priority_clients: Arc<ClientPool>,
    fetch_timeout: Duration,
    endpoints: watch::Receiver<Arc<Endpoints>>,
    router: EndpointRouter,
    _monitor: Option<AbortOnDropHandle<()>>,
}

/// Dropping `CacheyClient` clears idle pooled connections immediately and aborts the background
/// monitor task; any connection currently held by an active request or `/stats` probe is released
/// once that task finishes or is cancelled.
impl Drop for CacheyClient {
    fn drop(&mut self) {
        self.normal_clients.clear();
        self.high_priority_clients.clear();
    }
}

impl CacheyClient {
    /// Creates a client backed by a dynamic [`Endpoints`] watch channel and spawns the background
    /// `/stats` and connection-maintenance task.
    ///
    /// When the `metrics` feature is enabled, install the global `metrics` recorder before
    /// constructing `CacheyClient` or [`Profile`] (both bind metric handles and register
    /// descriptions automatically via [`describe`]).
    ///
    /// Returns [`ConfigError::Invalid`] if called outside a Tokio runtime.
    pub fn new(
        config: ClientConfig,
        endpoints: watch::Receiver<Arc<Endpoints>>,
    ) -> Result<Self, ConfigError> {
        Self::new_inner(config, endpoints, StreamDialer::Tcp, true)
    }

    /// Creates a client backed by a dynamic [`Endpoints`] watch channel and a custom async stream
    /// connector instead of direct `tokio::net::TcpStream` dials.
    ///
    /// Each dial receives the target [`Endpoint`] verbatim and returns a connected byte stream.
    /// TCP socket tuning (`TCP_NODELAY`, TCP keepalive, `TCP_USER_TIMEOUT`) is skipped for custom
    /// streams, while HTTP/2 pooling, `/stats` polling, rendezvous hashing, load-aware routing,
    /// [`Timeouts::connect`] enforcement, and endpoint demotion/failover work identically.
    ///
    /// [`ClientConfig::tls`] controls both TLS 1.3 + `h2` ALPN wrapping on top of the stream
    /// returned by `connector` and the HTTP/2 `:scheme` pseudo-header: use
    /// [`TlsMode::Plaintext`] for plaintext HTTP/2 prior-knowledge (`h2c`, `:scheme: http`, e.g.
    /// simulated networks or L3/L4 tunnels), and [`TlsMode::Standard`],
    /// [`TlsMode::InsecureSelfSigned`], or [`TlsMode::Custom`] to layer TLS over the custom stream
    /// (`:scheme: https`). Do not wrap the stream in TLS inside `connector` when configuring
    /// [`TlsMode::Plaintext`], as requests will still carry `:scheme: http`.
    ///
    /// Returns [`ConfigError::Invalid`] if called outside a Tokio runtime.
    pub fn new_with_connector<F, Fut, S>(
        config: ClientConfig,
        endpoints: watch::Receiver<Arc<Endpoints>>,
        connector: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(Endpoint) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<S>> + Send + 'static,
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_inner(config, endpoints, erase_connector(connector), true)
    }

    /// Creates a client targeting a static list of Cachey endpoints.
    ///
    /// Returns [`ConfigError::Invalid`] if called outside a Tokio runtime.
    pub fn from_static(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
    ) -> Result<Self, ConfigError> {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new(config, rx)
    }

    /// Creates a client targeting a static list of Cachey endpoints using a custom async stream
    /// connector. See [`Self::new_with_connector`] for connector and [`TlsMode`] semantics.
    ///
    /// Returns [`ConfigError::Invalid`] if called outside a Tokio runtime.
    pub fn from_static_with_connector<F, Fut, S>(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
        connector: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(Endpoint) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<S>> + Send + 'static,
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new_with_connector(config, rx, connector)
    }

    #[cfg(test)]
    pub(crate) fn from_static_without_monitor(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
    ) -> Result<Self, ConfigError> {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new_inner(config, rx, StreamDialer::Tcp, false)
    }

    #[cfg(test)]
    fn from_static_with_connector_without_monitor<F, Fut, S>(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
        connector: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(Endpoint) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = io::Result<S>> + Send + 'static,
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new_inner(config, rx, erase_connector(connector), false)
    }

    fn new_inner(
        config: ClientConfig,
        endpoints: watch::Receiver<Arc<Endpoints>>,
        dialer: StreamDialer,
        spawn_monitor: bool,
    ) -> Result<Self, ConfigError> {
        config.timeouts.validate().map_err(ConfigError::Invalid)?;
        config
            .normal_pool
            .validate()
            .map_err(ConfigError::Invalid)?;
        config
            .high_priority_pool
            .validate()
            .map_err(ConfigError::Invalid)?;
        config
            .load_bounds
            .validate(config.timeouts.stats)
            .map_err(ConfigError::Invalid)?;
        if config.idle_conn_timeout.is_zero() {
            return Err(ConfigError::Invalid("idle_conn_timeout must be positive"));
        }
        let runtime = spawn_monitor
            .then(|| {
                tokio::runtime::Handle::try_current().map_err(|_| {
                    ConfigError::Invalid("CacheyClient must be constructed inside a Tokio runtime")
                })
            })
            .transpose()?;

        let connector = build_connector(config.tls, dialer)?;
        describe();
        let normal_clients = Arc::new(ClientPool::new(
            Priority::Normal,
            config.normal_pool,
            connector.clone(),
            config.timeouts.connect,
        ));
        let high_priority_clients = Arc::new(ClientPool::new(
            Priority::High,
            config.high_priority_pool,
            connector,
            config.timeouts.connect,
        ));
        let router = EndpointRouter::new(config.load_bounds);

        let monitor = runtime.map(|handle| {
            spawn_stats_monitor(
                &handle,
                router.clone(),
                Arc::clone(&normal_clients),
                Arc::clone(&high_priority_clients),
                config.timeouts.stats,
                config.idle_conn_timeout,
                endpoints.clone(),
            )
        });

        Ok(Self {
            normal_clients,
            high_priority_clients,
            fetch_timeout: config.timeouts.fetch,
            endpoints,
            router,
            _monitor: monitor,
        })
    }

    fn pool(&self, priority: Priority) -> &ClientPool {
        match priority {
            Priority::Normal => &self.normal_clients,
            Priority::High => &self.high_priority_clients,
        }
    }

    fn current_endpoints(&self) -> Arc<Endpoints> {
        self.endpoints.borrow().clone()
    }

    fn demote_endpoint(&self, endpoint: &Endpoint) {
        if self.current_endpoints().contains(endpoint) {
            self.router.mark_failed(endpoint.clone());
        }
    }

    /// Fetches `data_range` (`start..end`, exclusive end) of `key` and retries once on another
    /// ranked endpoint for transient errors.
    ///
    /// Matches Cachey's `206 Partial Content` EOF-clipping contract and validates `Content-Range`
    /// (`bytes <start>-<end>/<total>`) against `data_range`:
    /// - Responses must start at `data_range.start` and end at `data_range.end.min(total) - 1`.
    /// - When [`FetchHints::object_size`] is `Some(size)`, rejects responses whose `Content-Range`
    ///   total disagrees with `size` (`ClientError::InvalidResponse`), and when `data_range.start <
    ///   size`, enforces the exact clipped length `data_range.end.min(size) - data_range.start`.
    /// - Body bytes must exactly match the `Content-Range` length (and `Content-Length`, if
    ///   present).
    pub async fn fetch<K: fmt::Display + ?Sized>(
        &self,
        profile: &Profile,
        key: &K,
        data_range: Range<u64>,
        hints: FetchHints,
    ) -> Result<Bytes, ClientError> {
        self.fetch_inner::<K, NoDigest>(profile, key, data_range, None, hints)
            .await
    }

    /// Fetches `data_range` (`start..end`, exclusive end) of `key`, strictly requiring the exact
    /// requested length `data_range.end - data_range.start` (even when [`FetchHints::object_size`]
    /// is `None`), validating `Content-Range`, and streaming response frames through `D` to verify
    /// `expected_digest` (single-frame responses take a zero-copy `D::oneshot` fast path).
    pub async fn fetch_verified<K: fmt::Display + ?Sized, D: Digest>(
        &self,
        profile: &Profile,
        key: &K,
        data_range: Range<u64>,
        expected_digest: &D::Output,
        hints: FetchHints,
    ) -> Result<Bytes, ClientError> {
        self.fetch_inner::<K, D>(profile, key, data_range, Some(expected_digest), hints)
            .await
    }

    #[cfg(test)]
    async fn fetch_stats(
        &self,
        endpoint: &Endpoint,
        timeout: Duration,
    ) -> Result<Stats, StatsError> {
        fetch_stats_inner(&self.high_priority_clients, endpoint, timeout).await
    }

    #[cfg(test)]
    async fn poll_stats(
        &self,
        endpoint: &Endpoint,
        timeout: Duration,
    ) -> Result<Stats, StatsError> {
        poll_endpoint_stats(
            &self.router,
            &self.normal_clients,
            &self.high_priority_clients,
            &self.endpoints,
            endpoint,
            timeout,
        )
        .await
    }

    async fn fetch_attempt<D: Digest>(
        &self,
        endpoint: &Endpoint,
        target: FetchTarget<'_, D::Output>,
    ) -> Result<Bytes, ClientError> {
        let clients = self.pool(target.profile.priority);
        let fetch_timeout = target.profile.fetch_timeout.unwrap_or(self.fetch_timeout);
        let outcome = clients
            .execute(
                endpoint,
                target.body_length.upper_bound(),
                RequestMode::Fetch,
                fetch_timeout,
                |authority, scheme| {
                    build_fetch_request(
                        scheme,
                        authority,
                        target.path,
                        target.profile,
                        target.data_range,
                        target.hints,
                    )
                },
                |resp, deadline| handle_fetch_response::<D>(resp, target, fetch_timeout, deadline),
            )
            .await;

        match outcome {
            Ok(Ok(bytes)) => Ok(bytes),
            Ok(Err(FetchAttemptError::Client(err))) => Err(err),
            Ok(Err(FetchAttemptError::Transport(err))) | Err(err) => {
                if err.should_demote_endpoint() {
                    self.demote_endpoint(endpoint);
                }
                Err(ClientError::Transport(err))
            }
        }
    }

    async fn fetch_inner<K: fmt::Display + ?Sized, D: Digest>(
        &self,
        profile: &Profile,
        key: &K,
        data_range: Range<u64>,
        expected_digest: Option<&D::Output>,
        hints: FetchHints,
    ) -> Result<Bytes, ClientError> {
        let start = Instant::now();

        let Some(max_len) = (data_range.end <= MAX_RANGE_END)
            .then(|| data_range.end.checked_sub(data_range.start))
            .flatten()
            .filter(|&n| n > 0)
            .and_then(|n| usize::try_from(n).ok())
        else {
            profile.metrics.inc_failure();
            return Err(ClientError::InvalidRange(data_range));
        };

        if hints.checksum.is_some()
            && let Err(reason) =
                validate_checksum_request(&data_range, hints.object_size, hints.exact)
        {
            profile.metrics.inc_failure();
            return Err(ClientError::InvalidRequest(reason.to_owned()));
        }

        let body_length = if expected_digest.is_some() {
            BodyLength::Exact(max_len)
        } else if let Some(object_size) = hints.object_size
            && data_range.start < object_size
        {
            let clipped = usize::try_from(data_range.end.min(object_size) - data_range.start)
                .expect("clipped length <= max_len fits in usize");
            BodyLength::Exact(clipped)
        } else {
            BodyLength::Bounded { max_len }
        };

        let (object, path) = match build_object_and_path(&profile.kind, key) {
            Ok(parts) => parts,
            Err(err) => {
                profile.metrics.inc_failure();
                return Err(err);
            }
        };

        let endpoints = self.current_endpoints();
        let Some(orig_endpoint) = self.router.select(
            &endpoints,
            profile.kind(),
            object.as_str(),
            None,
            profile.priority,
        ) else {
            profile.metrics.inc_failure();
            return Err(ClientError::NoEndpoints);
        };

        let target = FetchTarget {
            path: &path,
            profile,
            data_range: &data_range,
            body_length,
            expected_digest,
            hints,
        };
        let result = match self.fetch_attempt::<D>(&orig_endpoint, target).await {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.is_conclusive() => Err(err),
            Err(orig_err) => {
                let endpoints = self.current_endpoints();
                match self.router.select(
                    &endpoints,
                    profile.kind(),
                    object.as_str(),
                    Some(&orig_endpoint),
                    profile.priority,
                ) {
                    Some(new_endpoint) => {
                        tracing::info!(
                            %orig_err,
                            %orig_endpoint,
                            %new_endpoint,
                            "retrying Cachey fetch on peer endpoint"
                        );
                        profile.metrics.inc_retry();
                        self.fetch_attempt::<D>(&new_endpoint, target).await
                    }
                    None => Err(orig_err),
                }
            }
        };

        if result.is_ok() {
            profile.metrics.record_success(start.elapsed());
        } else {
            profile.metrics.inc_failure();
        }

        result
    }
}

#[derive(Clone, Copy)]
enum BodyLength {
    Exact(usize),
    Bounded { max_len: usize },
}

impl BodyLength {
    const fn upper_bound(self) -> usize {
        match self {
            Self::Exact(len) | Self::Bounded { max_len: len } => len,
        }
    }
}

struct FetchTarget<'a, T> {
    path: &'a PathAndQuery,
    profile: &'a Profile,
    data_range: &'a Range<u64>,
    body_length: BodyLength,
    expected_digest: Option<&'a T>,
    hints: FetchHints,
}

impl<T> Clone for FetchTarget<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for FetchTarget<'_, T> {}

fn build_object_and_path<K: fmt::Display + ?Sized>(
    kind: &str,
    key: &K,
) -> Result<(SmolStrBuilder, PathAndQuery), ClientError> {
    use std::fmt::Write as _;

    let mut object = SmolStrBuilder::new();
    if write!(&mut object, "{key}").is_err() {
        return Err(ClientError::InvalidRequest(
            "failed to format object key".to_owned(),
        ));
    }
    ObjectKey::validate(object.as_str())
        .map_err(|err| ClientError::InvalidRequest(err.to_owned()))?;
    let path = PathAndQuery::from_maybe_shared(Bytes::from(fetch_path(kind, object.as_str())))
        .map_err(|err| ClientError::Transport(TransportError::InvalidUri(err)))?;
    Ok((object, path))
}

fn parse_content_range(value: &HeaderValue) -> Option<(u64, u64, u64)> {
    let raw = value.to_str().ok()?.trim();
    let rest = raw.strip_prefix("bytes ")?;
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_part, end_part) = range_part.split_once('-')?;
    let start: u64 = start_part.parse().ok()?;
    let end: u64 = end_part.parse().ok()?;
    let total: u64 = total_part.parse().ok()?;
    (start <= end && end < total).then_some((start, end, total))
}

fn validate_partial_content_range(
    headers: &HeaderMap,
    data_range: &Range<u64>,
    expected_object_size: Option<u64>,
    body_length: BodyLength,
) -> Result<usize, ClientError> {
    let mut values = headers.get_all(CONTENT_RANGE).iter();
    let header = values.next().ok_or_else(|| {
        ClientError::InvalidResponse("missing Content-Range header on 206 response".to_owned())
    })?;
    if values.next().is_some() {
        return Err(ClientError::InvalidResponse(
            "multiple Content-Range headers on 206 response".to_owned(),
        ));
    }
    let (start, end, total) = parse_content_range(header).ok_or_else(|| {
        ClientError::InvalidResponse(format!(
            "malformed Content-Range header: \"{}\"",
            header.as_bytes().escape_ascii()
        ))
    })?;
    if let Some(expected_total) = expected_object_size
        && total != expected_total
    {
        return Err(ClientError::InvalidResponse(format!(
            "Content-Range total size {total} does not match expected object size {expected_total}"
        )));
    }
    let clipped_end = data_range.end.min(total);
    if start != data_range.start || end.checked_add(1) != Some(clipped_end) {
        return Err(ClientError::InvalidResponse(format!(
            "Content-Range bytes {start}-{end}/{total} does not match requested range {}..{}",
            data_range.start, data_range.end
        )));
    }
    let cr_len = usize::try_from(clipped_end - start).map_err(|_| {
        ClientError::InvalidResponse("Content-Range length exceeds usize".to_owned())
    })?;
    if let BodyLength::Exact(expected) = body_length
        && cr_len != expected
    {
        return Err(ClientError::LengthMismatch {
            expected,
            actual: cr_len,
        });
    }
    Ok(cr_len)
}

pub(crate) fn build_uri(scheme: Scheme, authority: &Authority, path: PathAndQuery) -> http::Uri {
    let mut parts = UriParts::default();
    parts.scheme = Some(scheme);
    parts.authority = Some(authority.clone());
    parts.path_and_query = Some(path);
    http::Uri::from_parts(parts).expect("scheme, authority, and path_and_query are set")
}

/// Marks a high-cardinality per-fetch header sensitive so `h2` encodes it as literal-never-indexed
/// instead of churning its 4 KiB HPACK dynamic table and evicting reusable profile headers.
fn unindexed(mut value: HeaderValue) -> HeaderValue {
    value.set_sensitive(true);
    value
}

fn build_fetch_request(
    scheme: Scheme,
    authority: &Authority,
    path: &PathAndQuery,
    profile: &Profile,
    data_range: &Range<u64>,
    hints: FetchHints,
) -> http::Request<EmptyBody> {
    let mut req = http::Request::new(EmptyBody);
    *req.method_mut() = Method::GET;
    *req.version_mut() = Version::HTTP_2;
    *req.uri_mut() = build_uri(scheme, authority, path.clone());

    let headers = req.headers_mut();
    headers.reserve(
        1 + profile.replicas.len()
            + usize::from(profile.config.is_some())
            + usize::from(profile.backend.is_some())
            + usize::from(hints.object_size.is_some())
            + usize::from(hints.checksum.is_some())
            + usize::from(hints.exact),
    );
    headers.insert(
        RANGE,
        unindexed(range_header_value(data_range.start..=(data_range.end - 1))),
    );
    for replica in &profile.replicas {
        headers.append(C0_REPLICA, replica.clone());
    }
    if let Some(config) = &profile.config {
        headers.insert(C0_CONFIG, config.clone());
    }
    if let Some(backend) = &profile.backend {
        headers.insert(C0_BACKEND, backend.clone());
    }
    if let Some(object_size) = hints.object_size {
        headers.insert(C0_OBJECT_SIZE, unindexed(HeaderValue::from(object_size)));
    }
    if let Some(checksum) = hints.checksum {
        headers.insert(C0_CHECKSUM, unindexed(checksum.to_header_value()));
    }
    if hints.exact {
        headers.insert(C0_EXACT, C0_EXACT_TRUE);
    }
    req
}

fn build_stats_request(authority: &Authority, scheme: Scheme) -> http::Request<EmptyBody> {
    let mut req = http::Request::new(EmptyBody);
    *req.method_mut() = Method::GET;
    *req.version_mut() = Version::HTTP_2;
    *req.uri_mut() = build_uri(scheme, authority, PathAndQuery::from_static(STATS_PATH));
    req
}

async fn next_data_frame(body: &mut hyper::body::Incoming) -> Result<Option<Bytes>, hyper::Error> {
    loop {
        match std::future::poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data()
                    && !data.is_empty()
                {
                    return Ok(Some(data));
                }
            }
            Some(Err(err)) => return Err(err),
            None => return Ok(None),
        }
    }
}

enum FetchAttemptError {
    Transport(TransportError),
    Client(ClientError),
}

impl ResponseError for FetchAttemptError {
    fn transport_error(&self) -> Option<&TransportError> {
        match self {
            Self::Transport(err) => Some(err),
            Self::Client(_) => None,
        }
    }
}

async fn handle_fetch_response<D: Digest>(
    resp: http::Response<hyper::body::Incoming>,
    target: FetchTarget<'_, D::Output>,
    fetch_timeout: Duration,
    deadline: Option<Instant>,
) -> Result<Bytes, FetchAttemptError> {
    let snippet_timeout = || {
        let remaining = deadline.map_or(ERROR_BODY_TIMEOUT, |d| {
            d.saturating_duration_since(Instant::now())
        });
        ERROR_BODY_TIMEOUT.min(fetch_timeout / 4).min(remaining)
    };
    match resp.status() {
        StatusCode::PARTIAL_CONTENT => {}
        StatusCode::BAD_REQUEST => {
            let reason =
                read_error_snippet(resp.into_body(), "400 Bad Request", snippet_timeout()).await;
            return Err(FetchAttemptError::Client(ClientError::InvalidRequest(
                reason,
            )));
        }
        StatusCode::NOT_FOUND => return Err(FetchAttemptError::Client(ClientError::NotFound)),
        StatusCode::CONFLICT => return Err(FetchAttemptError::Client(ClientError::Conflict)),
        StatusCode::RANGE_NOT_SATISFIABLE => {
            return Err(FetchAttemptError::Client(ClientError::RangeNotSatisfiable));
        }
        StatusCode::UNPROCESSABLE_ENTITY => {
            let reason = read_error_snippet(
                resp.into_body(),
                "422 Unprocessable Entity",
                snippet_timeout(),
            )
            .await;
            return Err(FetchAttemptError::Client(ClientError::UnprocessableEntity(
                reason,
            )));
        }
        status @ (StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT) => {
            return Err(FetchAttemptError::Client(ClientError::Unavailable(status)));
        }
        status => {
            return Err(FetchAttemptError::Client(ClientError::UnexpectedStatus(
                status,
            )));
        }
    }

    let expected_len = validate_partial_content_range(
        resp.headers(),
        target.data_range,
        target.hints.object_size,
        target.body_length,
    )
    .map_err(FetchAttemptError::Client)?;

    with_deadline(
        deadline,
        read_and_verify_body::<D>(resp.into_body(), expected_len, target.expected_digest),
    )
    .await
    .unwrap_or_else(|_| {
        Err(FetchAttemptError::Transport(
            TransportError::RequestTimeout(fetch_timeout),
        ))
    })
}

fn check_digest<T: PartialEq + fmt::Debug>(
    expected: &T,
    actual: &T,
) -> Result<(), FetchAttemptError> {
    if actual != expected {
        return Err(FetchAttemptError::Client(ClientError::ChecksumMismatch {
            expected: format!("{expected:?}"),
            actual: format!("{actual:?}"),
        }));
    }
    Ok(())
}

async fn read_and_verify_body<D: Digest>(
    mut body: hyper::body::Incoming,
    expected_len: usize,
    expected_digest: Option<&D::Output>,
) -> Result<Bytes, FetchAttemptError> {
    let map_hyper = |err| FetchAttemptError::Transport(TransportError::Hyper(err));
    let content_length = body.size_hint().exact();
    if let Some(cl) = content_length
        && cl != expected_len as u64
    {
        return Err(FetchAttemptError::Client(ClientError::LengthMismatch {
            expected: expected_len,
            actual: usize::try_from(cl).unwrap_or(usize::MAX),
        }));
    }

    let length_mismatch = |actual| {
        FetchAttemptError::Client(ClientError::LengthMismatch {
            expected: expected_len,
            actual,
        })
    };

    let Some(first) = next_data_frame(&mut body).await.map_err(map_hyper)? else {
        return Err(length_mismatch(0));
    };
    if first.len() > expected_len {
        return Err(length_mismatch(first.len()));
    }

    let second = if body.is_end_stream() {
        None
    } else {
        next_data_frame(&mut body).await.map_err(map_hyper)?
    };
    let Some(second) = second else {
        if first.len() != expected_len {
            return Err(length_mismatch(first.len()));
        }
        if let Some(expected) = expected_digest {
            check_digest(expected, &D::oneshot(&first))?;
        }
        return Ok(first);
    };

    let two_len = first.len().saturating_add(second.len());
    if two_len > expected_len {
        return Err(length_mismatch(two_len));
    }

    let initial_cap = if content_length.is_some() {
        expected_len.min(PAGE_SIZE as usize).max(two_len)
    } else {
        two_len
    };
    let mut buf = BytesMut::with_capacity(initial_cap);
    let mut digest = expected_digest.map(|_| D::default());
    let mut push = |chunk: Bytes| -> Result<(), FetchAttemptError> {
        let new_len = buf.len().saturating_add(chunk.len());
        if new_len > expected_len {
            return Err(length_mismatch(new_len));
        }
        if let Some(digest) = digest.as_mut() {
            digest.update(&chunk);
        }
        buf.extend_from_slice(&chunk);
        Ok(())
    };
    push(first)?;
    push(second)?;
    while let Some(chunk) = next_data_frame(&mut body).await.map_err(map_hyper)? {
        push(chunk)?;
    }

    if buf.len() != expected_len {
        return Err(length_mismatch(buf.len()));
    }
    if let Some(expected) = expected_digest {
        check_digest(
            expected,
            &digest
                .expect("initialized when expected_digest is Some")
                .finalize(),
        )?;
    }
    Ok(buf.freeze())
}

async fn read_error_snippet(
    mut body: hyper::body::Incoming,
    fallback: &'static str,
    timeout: Duration,
) -> String {
    if timeout.is_zero() {
        return fallback.to_owned();
    }
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(timeout, async {
        while buf.len() < MAX_ERROR_BODY_BYTES {
            match next_data_frame(&mut body).await {
                Ok(Some(chunk)) => {
                    let take = chunk.len().min(MAX_ERROR_BODY_BYTES - buf.len());
                    buf.extend_from_slice(&chunk[..take]);
                }
                Ok(None) | Err(_) => break,
            }
        }
    })
    .await;
    let text = String::from_utf8_lossy(&buf);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        fallback.to_owned()
    } else {
        let bound = trimmed.floor_char_boundary(MAX_ERROR_BODY_BYTES);
        trimmed[..bound].to_owned()
    }
}

async fn read_bounded_body(
    mut body: hyper::body::Incoming,
    max_bytes: usize,
) -> Result<Bytes, StatsError> {
    if let Some(cl) = body.size_hint().exact()
        && cl > max_bytes as u64
    {
        return Err(StatsError::TooLarge(max_bytes));
    }
    let mut buf = BytesMut::new();
    while let Some(chunk) = next_data_frame(&mut body)
        .await
        .map_err(TransportError::Hyper)?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(StatsError::TooLarge(max_bytes));
        }
        if buf.is_empty() && body.is_end_stream() {
            return Ok(chunk);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf.freeze())
}

async fn fetch_stats_inner(
    clients: &ClientPool,
    endpoint: &Endpoint,
    timeout: Duration,
) -> Result<Stats, StatsError> {
    clients
        .execute(
            endpoint,
            0,
            RequestMode::Probe,
            timeout,
            build_stats_request,
            |resp, deadline| async move {
                if resp.status() != StatusCode::OK {
                    return Err(StatsError::Status(resp.status()));
                }
                let body = with_deadline(
                    deadline,
                    read_bounded_body(resp.into_body(), MAX_STATS_BODY_BYTES),
                )
                .await
                .map_err(|_| StatsError::Transport(TransportError::RequestTimeout(timeout)))??;
                serde_json::from_slice(&body).map_err(StatsError::Json)
            },
        )
        .await?
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        ops::Range,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll},
        time::Duration,
    };

    use bytes::Bytes;
    use cachey_common::{
        Checksum, MAX_RANGE_END, ObjectKey, PAGE_SIZE, Priority, ResponseMemoryUtilization, Stats,
        headers::{C0_CHECKSUM, C0_OBJECT_SIZE, C0_REPLICA},
    };
    use http::{Response, StatusCode, header::RANGE, uri::Scheme};
    use http_body::{Body, Frame};
    use rstest::rstest;
    use rustls::RootCertStore;
    use rustls_pki_types::pem::PemObject as _;
    use tokio::{net::TcpListener, time::Instant};
    use xxhash_rust::xxh3::xxh3_64;

    use super::{
        CacheyClient, ClientConfig, ClientError, ConfigError, Digest, Endpoint, FetchHints,
        LoadBounds, MAX_ERROR_BODY_BYTES, MAX_PROFILE_REPLICAS, MAX_STATS_BODY_BYTES, Profile,
        StatsError, Timeouts, TlsMode, TransportError, build_fetch_request, build_object_and_path,
        poll_stats_round,
    };
    use crate::{
        routing::{EndpointRouting, MIN_WEIGHT},
        test_util::{
            ChunkedBody, Xxh3Digest, find_primary_key, full_resp, partial_resp, spawn_h2,
            spawn_h2_on, spawn_h2c, test_client,
        },
    };

    #[derive(Default)]
    struct BytesDigest(Vec<u8>);

    impl Digest for BytesDigest {
        type Output = Vec<u8>;

        fn update(&mut self, data: &[u8]) {
            self.0.extend_from_slice(data);
        }

        fn finalize(self) -> Vec<u8> {
            self.0
        }
    }

    #[rstest]
    #[case::zero_conns(|c: &mut ClientConfig| c.high_priority_pool.max_conns = 0)]
    #[case::zero_spill_streams(|c: &mut ClientConfig| c.high_priority_pool.spill_streams = 0)]
    #[case::zero_spill_bytes(|c: &mut ClientConfig| c.high_priority_pool.spill_bytes = 0)]
    #[case::zero_stream_window(|c: &mut ClientConfig| c.high_priority_pool.initial_stream_window_size = 0)]
    #[case::overflow_stream_window(|c: &mut ClientConfig| c.high_priority_pool.initial_stream_window_size = u32::MAX)]
    #[case::zero_conn_window(|c: &mut ClientConfig| c.normal_pool.initial_connection_window_size = 0)]
    #[case::overflow_conn_window(|c: &mut ClientConfig| c.normal_pool.initial_connection_window_size = u32::MAX)]
    #[case::zero_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(0.0))]
    #[case::nan_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(f64::NAN))]
    #[case::inf_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(f64::INFINITY))]
    #[case::zero_normal_util(|c: &mut ClientConfig| c.load_bounds.normal_response_memory_utilization = 0.0)]
    #[case::over_one_normal_util(|c: &mut ClientConfig| c.load_bounds.normal_response_memory_utilization = 1.01)]
    #[case::nan_high_util(|c: &mut ClientConfig| c.load_bounds.high_response_memory_utilization = f64::NAN)]
    #[case::zero_freshness(|c: &mut ClientConfig| c.load_bounds.stats_freshness = Duration::ZERO)]
    #[case::zero_poll_interval(|c: &mut ClientConfig| c.load_bounds.stats_poll_interval = Duration::ZERO)]
    #[case::freshness_below_poll_plus_timeout(|c: &mut ClientConfig| {
        c.load_bounds.stats_poll_interval = Duration::from_secs(10);
        c.timeouts.stats = Duration::from_secs(2);
        c.load_bounds.stats_freshness = Duration::from_secs(11);
    })]
    #[case::overflow_poll_interval(|c: &mut ClientConfig| {
        c.load_bounds.stats_poll_interval = Duration::MAX;
        c.load_bounds.stats_freshness = Duration::MAX;
    })]
    #[case::zero_connect_timeout(|c: &mut ClientConfig| c.timeouts.connect = Duration::ZERO)]
    #[case::zero_fetch_timeout(|c: &mut ClientConfig| c.timeouts.fetch = Duration::ZERO)]
    #[case::zero_stats_timeout(|c: &mut ClientConfig| c.timeouts.stats = Duration::ZERO)]
    #[case::zero_idle_conn_timeout(|c: &mut ClientConfig| c.idle_conn_timeout = Duration::ZERO)]
    fn config_validation_rejects_invalid_settings(#[case] mutate: fn(&mut ClientConfig)) {
        let mut cfg = ClientConfig {
            tls: TlsMode::InsecureSelfSigned,
            ..ClientConfig::default()
        };
        mutate(&mut cfg);
        assert!(matches!(
            CacheyClient::from_static_without_monitor(cfg, []),
            Err(ConfigError::Invalid(_))
        ));
    }

    #[rstest]
    #[case::empty_kind("", Some("r0"), None)]
    #[case::ctrl_kind("bad\nkind", Some("r0"), None)]
    #[case::bad_replica("ok", Some("bad;replica"), None)]
    #[case::non_ascii_default_replica("café", None, None)]
    #[case::bad_backend("ok", Some("r0"), Some("bad\nbackend"))]
    fn profile_validation_rejects_invalid_inputs(
        #[case] kind: &'static str,
        #[case] replica: Option<&'static str>,
        #[case] backend: Option<&'static str>,
    ) {
        let res = Profile::new(kind, replica).and_then(|p| match backend {
            Some(b) => p.with_backend(b),
            None => Ok(p),
        });
        assert!(matches!(
            res,
            Err(ConfigError::Invalid(_) | ConfigError::InvalidHeaderValue(_))
        ));
    }

    #[test]
    fn fetch_request_headers_and_hpack_sensitivity() {
        let profile = Profile::new("chunks", ["r0", "r1"])
            .unwrap()
            .with_backend("native")
            .unwrap()
            .with_config("ma=2")
            .unwrap();
        let auth: http::uri::Authority = "127.0.0.1:443".parse().unwrap();
        let crc = Checksum::Crc64Nvme(0xdead_beef_cafe_babe);

        let (_, path) = build_object_and_path(profile.kind(), "k1").unwrap();
        let ok_req = build_fetch_request(
            Scheme::HTTPS,
            &auth,
            &path,
            &profile,
            &(0..10),
            FetchHints {
                object_size: Some(10),
                checksum: Some(crc),
                exact: true,
            },
        );
        assert_eq!(ok_req.uri().scheme(), Some(&Scheme::HTTPS));
        assert_eq!(ok_req.uri().path(), "/fetch/chunks/k1");
        assert_eq!(ok_req.headers()["range"], "bytes=0-9");
        let replicas: Vec<_> = ok_req
            .headers()
            .get_all(&C0_REPLICA)
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect();
        assert_eq!(replicas, ["r0", "r1"]);
        assert_eq!(ok_req.headers()["c0-backend"], "native");
        assert_eq!(ok_req.headers()["c0-config"], "ma=2");
        assert_eq!(ok_req.headers()["c0-object-size"], "10");
        assert_eq!(
            ok_req.headers()["c0-checksum"],
            "crc64nvme:deadbeefcafebabe"
        );
        assert_eq!(ok_req.headers()["c0-exact"], "true");

        for (name, value) in ok_req.headers() {
            let expected_sensitive = name == RANGE || name == C0_OBJECT_SIZE || name == C0_CHECKSUM;
            assert_eq!(
                value.is_sensitive(),
                expected_sensitive,
                "unexpected HPACK sensitivity for {name}"
            );
        }

        let unsized_req = build_fetch_request(
            Scheme::HTTP,
            &auth,
            &path,
            &profile,
            &(0..10),
            FetchHints {
                object_size: None,
                checksum: Some(crc),
                exact: false,
            },
        );
        assert_eq!(unsized_req.uri().scheme(), Some(&Scheme::HTTP));
        assert_eq!(
            unsized_req.headers()["c0-checksum"],
            "crc64nvme:deadbeefcafebabe"
        );
    }

    #[test]
    fn build_object_and_path_handles_multi_fragment_display_across_inline_boundary() {
        struct MultiFragmentKey<'a>(&'a [&'a str]);

        impl std::fmt::Display for MultiFragmentKey<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                for fragment in self.0 {
                    f.write_str(fragment)?;
                }
                Ok(())
            }
        }

        let inline_key = MultiFragmentKey(&["tenant/", "01234567/", "0123456"]);
        assert_eq!(inline_key.to_string().len(), 23);
        let (object, path) = build_object_and_path("chunks", &inline_key).unwrap();
        assert_eq!(object.as_str(), "tenant/01234567/0123456");
        assert_eq!(path.as_str(), "/fetch/chunks/tenant/01234567/0123456");

        let spilled_key = MultiFragmentKey(&["tenant/", "01234567/", "01234567"]);
        assert_eq!(spilled_key.to_string().len(), 24);
        let (object, path) = build_object_and_path("chunks", &spilled_key).unwrap();
        assert_eq!(object.as_str(), "tenant/01234567/01234567");
        assert_eq!(path.as_str(), "/fetch/chunks/tenant/01234567/01234567");
    }

    #[tokio::test]
    async fn tls_modes_enforce_verification_custom_ca_alpn_and_ipv6() {
        let payload = Bytes::from_static(b"tls-verified");
        let srv = spawn_h2_on("[::1]:0", {
            let payload = payload.clone();
            move |_| {
                let payload = payload.clone();
                async move { partial_resp(payload) }
            }
        })
        .await;
        assert!(srv.endpoint.as_str().starts_with("[::1]:"));
        let profile = Profile::new("tls", ["r0"]).unwrap();

        if let Ok(standard) = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::Standard,
                ..ClientConfig::default()
            },
            [srv.endpoint.clone()],
        ) {
            let err = standard
                .fetch(
                    &profile,
                    "k",
                    0..payload.len() as u64,
                    FetchHints::default(),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(
                    &err,
                    ClientError::Transport(TransportError::SharedDial(inner))
                        if matches!(inner.as_ref(), TransportError::TlsHandshake(..))
                ) || matches!(
                    err,
                    ClientError::Transport(TransportError::TlsHandshake(..))
                ),
                "{err:?}"
            );
        }

        let mut roots = RootCertStore::empty();
        roots.add(srv.cert_der.clone()).unwrap();
        let build_cfg = || {
            rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots.clone())
            .with_no_client_auth()
        };
        assert!(matches!(
            CacheyClient::from_static_without_monitor(
                ClientConfig {
                    tls: TlsMode::Custom(Arc::new(build_cfg())),
                    ..ClientConfig::default()
                },
                [srv.endpoint.clone()],
            ),
            Err(ConfigError::MissingH2Alpn)
        ));

        let mut with_alpn = build_cfg();
        with_alpn.alpn_protocols = vec![b"h2".to_vec()];
        let custom = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::Custom(Arc::new(with_alpn)),
                ..ClientConfig::default()
            },
            [srv.endpoint.clone()],
        )
        .unwrap();
        assert_eq!(
            custom
                .fetch(
                    &profile,
                    "k",
                    0..payload.len() as u64,
                    FetchHints::default()
                )
                .await
                .unwrap(),
            payload
        );
    }

    #[tokio::test]
    async fn plaintext_h2c_mode_fetches_over_http_scheme() {
        let payload = Bytes::from_static(b"plaintext-h2c");
        let plain_srv = spawn_h2c({
            let payload = payload.clone();
            move |req| {
                assert_eq!(req.uri().scheme(), Some(&Scheme::HTTP));
                let payload = payload.clone();
                async move { partial_resp(payload) }
            }
        })
        .await;
        let profile = Profile::new("plain", ["r0"]).unwrap();
        let plain_client = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::Plaintext,
                ..ClientConfig::default()
            },
            [plain_srv.endpoint.clone()],
        )
        .unwrap();
        assert_eq!(
            plain_client
                .fetch(
                    &profile,
                    "k",
                    0..payload.len() as u64,
                    FetchHints::default()
                )
                .await
                .unwrap(),
            payload
        );
    }

    async fn spawn_stats_endpoint(
        stats: Stats,
        payload: Bytes,
    ) -> (crate::test_util::TestH2Server, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let srv = spawn_h2({
            let hits = Arc::clone(&hits);
            move |req| {
                let (hits, payload) = (Arc::clone(&hits), payload.clone());
                async move {
                    if req.uri().path() == "/stats" {
                        return full_resp(StatusCode::OK, serde_json::to_vec(&stats).unwrap());
                    }
                    hits.fetch_add(1, Ordering::Relaxed);
                    match req.uri().path() {
                        "/fetch/test/notfound" => full_resp(StatusCode::NOT_FOUND, ""),
                        "/fetch/test/conflict" => full_resp(StatusCode::CONFLICT, ""),
                        _ => partial_resp(payload),
                    }
                }
            }
        })
        .await;
        (srv, hits)
    }

    #[tokio::test]
    async fn client_sheds_overloaded_endpoint_and_skips_conclusive_retries() {
        let payload = Bytes::from(vec![b'z'; 4096]);
        let expected_hash = xxh3_64(&payload);
        let normal_saturated = Stats {
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 0.90,
                high: 0.50,
            },
            ..Stats::default()
        };
        let (srv_a, hits_a) = spawn_stats_endpoint(normal_saturated, payload.clone()).await;
        let (srv_b, hits_b) = spawn_stats_endpoint(Stats::default(), payload.clone()).await;
        let profile = Profile::new("test", ["r0"]).unwrap();
        let high_profile = profile.clone().with_priority(Priority::High);
        assert_eq!(profile.priority(), Priority::Normal);
        assert_eq!(high_profile.priority(), Priority::High);
        let client = test_client([srv_a.endpoint.clone(), srv_b.endpoint.clone()]);
        let hints = FetchHints::default();
        let len = payload.len() as u64;

        for ep in [&srv_a.endpoint, &srv_b.endpoint] {
            client.poll_stats(ep, Duration::from_secs(2)).await.unwrap();
        }
        assert!(matches!(
            client.router.routing(&srv_a.endpoint, Priority::Normal),
            EndpointRouting::Reachable(w) if w < 1.0 && w > MIN_WEIGHT
        ));
        assert_eq!(
            client.router.routing(&srv_a.endpoint, Priority::High),
            EndpointRouting::Reachable(1.0)
        );

        let endpoints = client.current_endpoints();
        let find_key = |want_pure: &Endpoint, want_normal: &Endpoint| {
            (0..2048)
                .map(|i| format!("key-{i}"))
                .find(|key| {
                    endpoints.rendezvous_hash_sorted(profile.kind(), key)[0] == *want_pure
                        && client
                            .router
                            .select(&endpoints, profile.kind(), key, None, Priority::Normal)
                            .as_ref()
                            == Some(want_normal)
                })
                .expect("found deterministic key matching pure and weighted endpoints")
        };
        let kept_a = find_key(&srv_a.endpoint, &srv_a.endpoint);
        let spilled_a = find_key(&srv_a.endpoint, &srv_b.endpoint);
        let peer_b = find_key(&srv_b.endpoint, &srv_b.endpoint);

        // Normal priority keeps high-affinity keys on srv_a while spilling lower-affinity ones to
        // srv_b, whereas High priority routes the exact same spilled key back to srv_a.
        for key in [&kept_a, &spilled_a, &peer_b] {
            let got = client
                .fetch_verified::<_, Xxh3Digest>(&profile, key, 0..len, &expected_hash, hints)
                .await
                .unwrap();
            assert_eq!(got, payload);
        }
        assert_eq!(hits_a.load(Ordering::Relaxed), 1);
        assert_eq!(hits_b.load(Ordering::Relaxed), 2);
        assert_eq!(client.normal_clients.ready_slot_count(&srv_b.endpoint), 1);
        assert_eq!(client.normal_clients.in_flight_streams(&srv_b.endpoint), 0);

        assert_eq!(
            client
                .fetch(&high_profile, &spilled_a, 0..len, hints)
                .await
                .unwrap(),
            payload
        );
        assert_eq!(hits_a.load(Ordering::Relaxed), 2);

        let before_conclusive = hits_a.load(Ordering::Relaxed) + hits_b.load(Ordering::Relaxed);
        assert!(matches!(
            client.fetch(&profile, "notfound", 0..16, hints).await,
            Err(ClientError::NotFound)
        ));
        assert!(matches!(
            client.fetch(&profile, "conflict", 0..16, hints).await,
            Err(ClientError::Conflict)
        ));
        assert_eq!(
            hits_a.load(Ordering::Relaxed) + hits_b.load(Ordering::Relaxed),
            before_conclusive + 2
        );
        let wrong_hash = expected_hash ^ 1;
        assert!(matches!(
            client
                .fetch_verified::<_, Xxh3Digest>(&profile, "bad-digest", 0..len, &wrong_hash, hints)
                .await,
            Err(ClientError::ChecksumMismatch { expected, actual })
                if expected == format!("{wrong_hash:?}") && actual == format!("{expected_hash:?}")
        ));
    }

    #[tokio::test]
    async fn stats_probes_always_use_high_priority_pool_isolated_from_normal_pool() {
        let srv = spawn_h2(|req| async move {
            if req.uri().path() == "/stats" {
                full_resp(
                    StatusCode::OK,
                    serde_json::to_vec(&Stats::default()).unwrap(),
                )
            } else {
                partial_resp("ok")
            }
        })
        .await;
        let normal_profile = Profile::new("normal", ["r0"]).unwrap();

        let client = test_client([srv.endpoint.clone()]);
        client
            .poll_stats(&srv.endpoint, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(
            client.high_priority_clients.ready_slot_count(&srv.endpoint),
            1
        );
        assert_eq!(client.normal_clients.ready_slot_count(&srv.endpoint), 0);

        client
            .fetch(&normal_profile, "k", 0..2, FetchHints::default())
            .await
            .unwrap();
        assert_eq!(client.normal_clients.ready_slot_count(&srv.endpoint), 1);
        assert_eq!(
            client.high_priority_clients.ready_slot_count(&srv.endpoint),
            1
        );
    }

    #[tokio::test]
    async fn client_failover_demotes_dead_endpoint_but_not_503() {
        let payload = Bytes::from_static(b"hello-failover");
        let healthy = spawn_h2({
            let payload = payload.clone();
            move |_| {
                let payload = payload.clone();
                async move { partial_resp(payload) }
            }
        })
        .await;
        let profile = Profile::new("test", ["r0"]).unwrap();

        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_ep = Endpoint::try_from(dead_listener.local_addr().unwrap()).unwrap();
        drop(dead_listener);
        let failover = test_client([dead_ep.clone(), healthy.endpoint.clone()]);
        let dead_key = find_primary_key(&failover, profile.kind(), &dead_ep, Priority::Normal);
        assert_eq!(
            failover
                .fetch(
                    &profile,
                    &dead_key,
                    0..payload.len() as u64,
                    FetchHints::default()
                )
                .await
                .unwrap(),
            payload
        );
        assert_eq!(
            failover.router.routing(&dead_ep, Priority::Normal),
            EndpointRouting::Failed
        );

        let srv_503 = spawn_h2(|_| async { full_resp(StatusCode::SERVICE_UNAVAILABLE, "") }).await;
        let c503 = test_client([srv_503.endpoint.clone(), healthy.endpoint.clone()]);
        let key_503 = find_primary_key(&c503, profile.kind(), &srv_503.endpoint, Priority::Normal);
        assert_eq!(
            c503.fetch(
                &profile,
                &key_503,
                0..payload.len() as u64,
                FetchHints::default()
            )
            .await
            .unwrap(),
            payload
        );
        assert_eq!(
            c503.router.routing(&srv_503.endpoint, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[tokio::test]
    async fn retry_avoids_memory_saturated_peer_when_headroom_peer_exists() {
        let payload = Bytes::from_static(b"idle-peer-ok");
        let saturated_stats = Stats {
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 1.0,
                high: 1.0,
            },
            ..Stats::default()
        };
        let spawn_saturated = || async move {
            let stats_body = Bytes::from(serde_json::to_vec(&saturated_stats).unwrap());
            spawn_h2(move |req| {
                let stats_body = stats_body.clone();
                async move {
                    if req.uri().path() == "/stats" {
                        full_resp(StatusCode::OK, stats_body)
                    } else {
                        full_resp(StatusCode::SERVICE_UNAVAILABLE, "")
                    }
                }
            })
            .await
        };
        let sat_a = spawn_saturated().await;
        let sat_b = spawn_saturated().await;
        let (idle_c, idle_hits) = spawn_stats_endpoint(Stats::default(), payload.clone()).await;

        let client = test_client([
            sat_a.endpoint.clone(),
            sat_b.endpoint.clone(),
            idle_c.endpoint.clone(),
        ]);
        for ep in [&sat_a.endpoint, &sat_b.endpoint, &idle_c.endpoint] {
            client.poll_stats(ep, Duration::from_secs(2)).await.unwrap();
        }
        let endpoints = client.current_endpoints();
        let normal_profile = Profile::new("test", ["r0"]).unwrap();
        let high_profile = normal_profile.clone().with_priority(Priority::High);

        for profile in [&normal_profile, &high_profile] {
            let priority = profile.priority();
            // Primary selection stays soft-weighted (can still select a saturated peer), while
            // every failover retry strictly prefers the idle peer over the other saturated peer.
            let sat_primary_key = (0..1024)
                .map(|i| format!("sat-{priority:?}-{i}"))
                .find(|key| {
                    client
                        .router
                        .select(&endpoints, profile.kind(), key, None, priority)
                        .as_ref()
                        == Some(&sat_a.endpoint)
                })
                .expect("found key hashing to saturated primary");
            assert_eq!(
                client.router.select(
                    &endpoints,
                    profile.kind(),
                    &sat_primary_key,
                    Some(&sat_a.endpoint),
                    priority,
                ),
                Some(idle_c.endpoint.clone())
            );
            for i in 0..32 {
                let key = format!("batch-{priority:?}-{i}");
                let got = client
                    .fetch(
                        profile,
                        &key,
                        0..payload.len() as u64,
                        FetchHints::default(),
                    )
                    .await
                    .unwrap();
                assert_eq!(got, payload);
            }
        }
        assert_eq!(idle_hits.load(Ordering::Relaxed), 64);
    }

    fn chunked_resp(
        status: StatusCode,
        content_range: Option<&str>,
        content_length: Option<&str>,
        chunks: &[&[u8]],
    ) -> Response<ChunkedBody> {
        let mut builder = Response::builder().status(status);
        if let Some(cr) = content_range {
            builder = builder.header(http::header::CONTENT_RANGE, cr);
        }
        if let Some(cl) = content_length {
            builder = builder.header(http::header::CONTENT_LENGTH, cl);
        }
        builder
            .body(ChunkedBody::new(
                chunks.iter().map(|c| Bytes::copy_from_slice(c)),
            ))
            .unwrap()
    }

    #[tokio::test]
    async fn local_input_validation_rejects_empty_endpoints_bad_ranges_and_bad_keys() {
        let profile = Profile::new("edge", ["r0"]).unwrap();
        let empty = test_client([]);
        assert!(matches!(
            empty
                .fetch(&profile, "k", 0..4, FetchHints::default())
                .await,
            Err(ClientError::NoEndpoints)
        ));
        for bad in [5..5, Range { start: 10, end: 5 }, 0..(MAX_RANGE_END + 1)] {
            assert!(matches!(
                empty.fetch(&profile, "k", bad, FetchHints::default()).await,
                Err(ClientError::InvalidRange(_))
            ));
        }
        let oversized_key = "a".repeat(ObjectKey::MAX_LEN + 1);
        for bad_key in ["", oversized_key.as_str()] {
            assert!(matches!(
                empty
                    .fetch(&profile, bad_key, 0..4, FetchHints::default())
                    .await,
                Err(ClientError::InvalidRequest(msg)) if !msg.is_empty()
            ));
        }
        super::describe();
    }

    #[tokio::test]
    async fn body_verification_and_error_edge_cases() {
        let srv = spawn_h2_on("127.0.0.1:0", |req| async move {
            match req.uri().path() {
                "/stats" => Response::builder()
                    .status(StatusCode::OK)
                    .body(ChunkedBody::new([
                        Bytes::from(vec![b'x'; MAX_STATS_BODY_BYTES]),
                        Bytes::from_static(b"!"),
                    ]))
                    .unwrap(),
                "/fetch/edge/multiframe" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 0-11/12"),
                    None,
                    &[b"hello ", b"world", b"!"],
                ),
                "/fetch/edge/long" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 0-3/4"),
                    None,
                    &[b"abcd", b"efgh"],
                ),
                "/fetch/edge/cl-mismatch" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 0-3/4"),
                    Some("100"),
                    &[b"abcd"],
                ),
                _ => chunked_resp(StatusCode::NOT_FOUND, None, None, &[]),
            }
        })
        .await;

        let profile = Profile::new("edge", ["r0"]).unwrap();
        let client = test_client([srv.endpoint.clone()]);
        let full = b"hello world!";
        let digest = xxh3_64(full);
        assert_eq!(
            client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "multiframe",
                    0..full.len() as u64,
                    &digest,
                    FetchHints::default(),
                )
                .await
                .unwrap()
                .as_ref(),
            full
        );
        // Non-u64, non-Copy Digest::Output works identically across streaming multi-frame bodies.
        let expected_vec = full.to_vec();
        assert_eq!(
            client
                .fetch_verified::<_, BytesDigest>(
                    &profile,
                    "multiframe",
                    0..full.len() as u64,
                    &expected_vec,
                    FetchHints::default(),
                )
                .await
                .unwrap()
                .as_ref(),
            full
        );
        let wrong_digest = digest ^ 1;
        assert!(matches!(
            client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "multiframe",
                    0..full.len() as u64,
                    &wrong_digest,
                    FetchHints::default(),
                )
                .await,
            Err(ClientError::ChecksumMismatch { .. })
        ));
        for (key, expected_len) in [("cl-mismatch", 4), ("long", 4)] {
            assert!(
                matches!(
                    client
                        .fetch(&profile, key, 0..expected_len, FetchHints::default())
                        .await,
                    Err(ClientError::LengthMismatch { .. })
                ),
                "{key}"
            );
        }
        assert!(matches!(
            client.fetch_stats(&srv.endpoint, Duration::from_secs(2)).await,
            Err(StatsError::TooLarge(limit)) if limit == MAX_STATS_BODY_BYTES
        ));
    }

    #[tokio::test]
    async fn content_range_validation_utf8_snippets_and_replica_caps() {
        let srv = spawn_h2_on("127.0.0.1:0", |req| async move {
            match req.uri().path() {
                "/fetch/edge/wrong-offset" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 0-3/100"),
                    None,
                    &[b"abcd"],
                ),
                "/fetch/edge/short-non-eof" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 20-23/100"),
                    None,
                    &[b"abcd"],
                ),
                "/fetch/edge/missing-cr" => {
                    chunked_resp(StatusCode::PARTIAL_CONTENT, None, None, &[b"abcd"])
                }
                "/fetch/edge/dup-cr" => {
                    let mut resp = chunked_resp(
                        StatusCode::PARTIAL_CONTENT,
                        Some("bytes 0-3/10"),
                        None,
                        &[b"abcd"],
                    );
                    resp.headers_mut().append(
                        http::header::CONTENT_RANGE,
                        http::HeaderValue::from_static("bytes 0-3/12"),
                    );
                    resp
                }
                "/fetch/edge/total-10" => chunked_resp(
                    StatusCode::PARTIAL_CONTENT,
                    Some("bytes 0-3/10"),
                    None,
                    &[b"abcd"],
                ),
                "/fetch/edge/utf8-400" => Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(ChunkedBody::new([Bytes::from("a".repeat(1023) + "é")]))
                    .unwrap(),
                _ => chunked_resp(StatusCode::NOT_FOUND, None, None, &[]),
            }
        })
        .await;
        let profile = Profile::new("edge", ["r0"]).unwrap();
        let client = test_client([srv.endpoint.clone()]);
        for (key, range, object_size) in [
            ("wrong-offset", 20..24, None),
            ("short-non-eof", 20..28, None),
            ("missing-cr", 0..4, None),
            ("dup-cr", 0..4, None),
            ("total-10", 0..4, Some(8)),
        ] {
            let hints = FetchHints {
                object_size,
                ..FetchHints::default()
            };
            assert!(
                matches!(
                    client.fetch(&profile, key, range, hints).await,
                    Err(ClientError::InvalidResponse(_))
                ),
                "{key}"
            );
        }
        assert!(matches!(
            client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "total-10",
                    0..4,
                    &xxh3_64(b"abcd"),
                    FetchHints {
                        object_size: Some(2),
                        ..FetchHints::default()
                    },
                )
                .await,
            Err(ClientError::InvalidResponse(_))
        ));
        let Err(ClientError::InvalidRequest(snippet)) = client
            .fetch(&profile, "utf8-400", 0..1, FetchHints::default())
            .await
        else {
            panic!("expected InvalidRequest");
        };
        assert!(snippet.len() <= MAX_ERROR_BODY_BYTES, "{}", snippet.len());

        let dedup = Profile::new("edge", std::iter::repeat_n("r0", 32_768)).unwrap();
        assert_eq!(dedup.replicas.len(), 1);
        let too_many: Vec<String> = (0..=MAX_PROFILE_REPLICAS)
            .map(|i| format!("r{i}"))
            .collect();
        assert!(matches!(
            Profile::new("edge", too_many),
            Err(ConfigError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn eof_clipped_fetch_vs_exact_fetch_verified() {
        let srv = spawn_h2_on("127.0.0.1:0", |req| async move {
            let ok = |cr, cl, chunks: &[&[u8]]| {
                chunked_resp(StatusCode::PARTIAL_CONTENT, Some(cr), cl, chunks)
            };
            match req.uri().path() {
                "/fetch/clip/no-cl-multi" => ok("bytes 0-3/4", None, &[b"ab", b"cd"]),
                "/fetch/clip/no-cl-offset" => ok("bytes 2-5/6", None, &[b"ab", b"cd"]),
                "/fetch/clip/truncated-clipped" => ok("bytes 0-5/6", None, &[b"ab", b"cd"]),
                "/fetch/clip/no-cl-single" => ok("bytes 0-3/4", None, &[b"abcd"]),
                "/fetch/clip/with-cl" => ok("bytes 0-3/4", Some("4"), &[b"ab", b"cd"]),
                "/fetch/clip/empty" => ok("bytes 0-3/4", None, &[]),
                "/fetch/clip/cl-zero" => ok("bytes 0-3/4", Some("0"), &[]),
                _ => chunked_resp(StatusCode::NOT_FOUND, None, None, &[]),
            }
        })
        .await;

        let profile = Profile::new("clip", ["r0"]).unwrap();
        let client = test_client([srv.endpoint.clone()]);
        let digest = xxh3_64(b"abcd");

        for key in ["no-cl-multi", "no-cl-single", "with-cl"] {
            assert_eq!(
                client
                    .fetch(&profile, key, 0..8, FetchHints::default())
                    .await
                    .unwrap()
                    .as_ref(),
                b"abcd",
                "{key}"
            );
            assert!(
                matches!(
                    client
                        .fetch_verified::<_, Xxh3Digest>(
                            &profile,
                            key,
                            0..8,
                            &digest,
                            FetchHints::default(),
                        )
                        .await,
                    Err(ClientError::LengthMismatch {
                        expected: 8,
                        actual: 4,
                    })
                ),
                "{key}"
            );
        }

        // Known object_size enforces exact clipped length (end.min(size) - start).
        let clipped_hints = FetchHints {
            object_size: Some(6),
            ..FetchHints::default()
        };
        assert_eq!(
            client
                .fetch(&profile, "no-cl-offset", 2..10, clipped_hints)
                .await
                .unwrap()
                .as_ref(),
            b"abcd"
        );
        assert!(matches!(
            client
                .fetch(&profile, "no-cl-multi", 0..10, clipped_hints)
                .await,
            Err(ClientError::InvalidResponse(_))
        ));
        assert!(matches!(
            client
                .fetch(&profile, "truncated-clipped", 0..10, clipped_hints)
                .await,
            Err(ClientError::LengthMismatch {
                expected: 6,
                actual: 4,
            })
        ));

        for key in ["empty", "cl-zero"] {
            assert!(
                matches!(
                    client
                        .fetch(&profile, key, 0..8, FetchHints::default())
                        .await,
                    Err(ClientError::LengthMismatch {
                        expected: 4,
                        actual: 0,
                    })
                ),
                "{key}"
            );
        }
    }

    #[tokio::test]
    async fn slow_error_body_preserves_conclusive_400_and_422() {
        struct Stalled(Option<Bytes>);
        impl Body for Stalled {
            type Data = Bytes;
            type Error = Infallible;
            fn poll_frame(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
                self.0.take().map_or(Poll::Pending, |data| {
                    Poll::Ready(Some(Ok(Frame::data(data))))
                })
            }
        }

        // Late-arriving 400/422 headers near the attempt deadline still preserve their conclusive
        // status rather than converting into a retryable RequestTimeout.
        let stalled = spawn_h2_on("127.0.0.1:0", |req| async move {
            let status = if req.uri().path().ends_with("/late-422") {
                tokio::time::sleep(Duration::from_millis(160)).await;
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                tokio::time::sleep(Duration::from_millis(160)).await;
                StatusCode::BAD_REQUEST
            };
            Response::builder()
                .status(status)
                .body(Stalled(Some(Bytes::from_static(b"invalid"))))
                .unwrap()
        })
        .await;
        let peer = spawn_h2(|_| async { partial_resp("x") }).await;
        let client = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::InsecureSelfSigned,
                timeouts: Timeouts {
                    fetch: Duration::from_millis(200),
                    ..Timeouts::default()
                },
                ..ClientConfig::default()
            },
            [stalled.endpoint.clone(), peer.endpoint.clone()],
        )
        .unwrap();
        let profile = Profile::new("foo", ["r0"]).unwrap();
        let key = find_primary_key(&client, profile.kind(), &stalled.endpoint, Priority::Normal);
        let err = client
            .fetch(&profile, &key, 0..1, FetchHints::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ClientError::InvalidRequest(msg) if msg == "invalid"),
            "{err:?}"
        );
        let key_422 = (0..1000)
            .map(|i| format!("k-{i}/late-422"))
            .find(|k| {
                client
                    .router
                    .select(
                        &client.current_endpoints(),
                        profile.kind(),
                        k,
                        None,
                        Priority::Normal,
                    )
                    .as_ref()
                    == Some(&stalled.endpoint)
            })
            .unwrap();
        let err = client
            .fetch(&profile, &key_422, 0..1, FetchHints::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ClientError::UnprocessableEntity(msg) if msg == "invalid"),
            "{err:?}"
        );
        assert_eq!(peer.accepted.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn routing_hashes_kind_and_display_key_independently_of_rust_type() {
        let profile = Profile::new("foo", ["r0"]).unwrap();
        let srv_a = spawn_h2(|_| async { partial_resp("a") }).await;
        let srv_b = spawn_h2(|_| async { partial_resp("b") }).await;
        let routing_client = test_client([srv_a.endpoint.clone(), srv_b.endpoint.clone()]);
        let mut saw_a = false;
        let mut saw_b = false;
        for id in 0u64..16 {
            let s = id.to_string();
            let by_u64 = routing_client
                .fetch(&profile, &id, 0..1, FetchHints::default())
                .await
                .unwrap();
            let by_str = routing_client
                .fetch(&profile, s.as_str(), 0..1, FetchHints::default())
                .await
                .unwrap();
            assert_eq!(by_u64, by_str, "id={id}");
            saw_a |= by_u64.as_ref() == b"a";
            saw_b |= by_u64.as_ref() == b"b";
        }
        assert!(saw_a && saw_b);
        let (mut kind_a, mut kind_b) = (false, false);
        for i in 0..16 {
            let p = Profile::new(format!("kind-{i}"), ["r0"]).unwrap();
            let got = routing_client
                .fetch(&p, "shared-key", 0..1, FetchHints::default())
                .await
                .unwrap();
            kind_a |= got.as_ref() == b"a";
            kind_b |= got.as_ref() == b"b";
        }
        assert!(kind_a && kind_b);
    }

    #[tokio::test]
    async fn tls_dial_rejects_non_h2_alpn_negotiation() {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
        let der = rustls_pki_types::CertificateDer::from_pem_slice(cert.pem().as_bytes()).unwrap();
        let key =
            rustls_pki_types::PrivateKeyDer::from_pem_slice(signing_key.serialize_pem().as_bytes())
                .unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key)
            .unwrap();
        server.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ep = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ = acceptor.accept(tcp).await;
        });

        let mut roots = RootCertStore::empty();
        roots.add(der).unwrap();
        let mut custom = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        custom.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let client = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::Custom(Arc::new(custom)),
                ..ClientConfig::default()
            },
            [ep],
        )
        .unwrap();
        let profile = Profile::new("alpn", ["r0"]).unwrap();
        let err = client
            .fetch(&profile, "k", 0..1, FetchHints::default())
            .await
            .unwrap_err();
        assert!(
            matches!(
                &err,
                ClientError::Transport(TransportError::SharedDial(inner))
                    if matches!(inner.as_ref(), TransportError::AlpnMismatch { .. })
            ) || matches!(
                err,
                ClientError::Transport(TransportError::AlpnMismatch { .. })
            ),
            "{err:?}"
        );
        server_task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stats_poll_round_runs_concurrently_so_hung_endpoints_stay_demoted() {
        let mut listeners = Vec::new();
        let mut hung = Vec::new();
        for _ in 0..97 {
            // Bound TCP listeners that never accept/handshake hang until connect/stats timeout.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            hung.push(Endpoint::try_from(listener.local_addr().unwrap()).unwrap());
            listeners.push(listener);
        }
        let stats_timeout = Duration::from_secs(4);
        let client = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::InsecureSelfSigned,
                timeouts: Timeouts {
                    connect: stats_timeout,
                    stats: stats_timeout,
                    ..Timeouts::default()
                },
                ..ClientConfig::default()
            },
            hung.clone(),
        )
        .unwrap();
        let current = client.current_endpoints();
        let freshness = LoadBounds::default().stats_freshness;

        // 97 hung endpoints at 32-way concurrency take 4 full 4s waves (~16s < 20s default
        // freshness), so Wave 1 stays Failed until its next round completes without expiring.
        for _ in 0..2 {
            let round_start = Instant::now();
            poll_stats_round(
                &client.router,
                &client.normal_clients,
                &client.high_priority_clients,
                &current,
                &client.endpoints,
                stats_timeout,
            )
            .await;
            let elapsed = round_start.elapsed();
            assert!(
                elapsed >= Duration::from_secs(15) && elapsed < freshness,
                "round took {elapsed:?} (expected 4 waves of {stats_timeout:?} under {freshness:?})"
            );
            let max_age = client.router.oldest_record_age().unwrap();
            assert!(
                max_age + stats_timeout < freshness,
                "oldest failed entry ({max_age:?}) would expire before next wave ({stats_timeout:?} vs {freshness:?})"
            );
            for ep in &hung {
                assert_eq!(
                    client.router.routing(ep, Priority::Normal),
                    EndpointRouting::Failed
                );
            }
        }
        drop(listeners);
    }

    #[tokio::test]
    async fn stats_poll_round_keeps_responsive_peer_fresh_alongside_hung_endpoints() {
        let overloaded = Stats {
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 0.90,
                high: 0.50,
            },
            ..Stats::default()
        };
        let (healthy, _) = spawn_stats_endpoint(overloaded, Bytes::new()).await;
        let mut listeners = Vec::new();
        let mut hung = Vec::new();
        for _ in 0..35 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            hung.push(Endpoint::try_from(listener.local_addr().unwrap()).unwrap());
            listeners.push(listener);
        }
        let mut endpoints = vec![healthy.endpoint.clone()];
        endpoints.extend(hung.iter().cloned());
        let stats_timeout = Duration::from_millis(500);
        let client = CacheyClient::from_static_without_monitor(
            ClientConfig {
                tls: TlsMode::InsecureSelfSigned,
                timeouts: Timeouts {
                    connect: stats_timeout,
                    stats: stats_timeout,
                    ..Timeouts::default()
                },
                load_bounds: LoadBounds {
                    stats_poll_interval: Duration::from_secs(1),
                    stats_freshness: Duration::from_secs(10),
                    ..LoadBounds::default()
                },
                ..ClientConfig::default()
            },
            endpoints,
        )
        .unwrap();
        let current = client.current_endpoints();

        let mut prev_weight = 1.0;
        for _ in 0..2 {
            poll_stats_round(
                &client.router,
                &client.normal_clients,
                &client.high_priority_clients,
                &current,
                &client.endpoints,
                stats_timeout,
            )
            .await;
            let EndpointRouting::Reachable(weight) =
                client.router.routing(&healthy.endpoint, Priority::Normal)
            else {
                panic!("responsive peer unexpectedly marked Failed");
            };
            assert!(
                weight < prev_weight && weight > MIN_WEIGHT,
                "expected fresh damped weight < {prev_weight}, got {weight}"
            );
            prev_weight = weight;
            for ep in &hung {
                assert_eq!(
                    client.router.routing(ep, Priority::Normal),
                    EndpointRouting::Failed
                );
            }
        }
        drop(listeners);
    }

    #[tokio::test]
    async fn checksum_validation_fails_closed_and_profile_fetch_timeout_overrides_default() {
        let crc = Checksum::Crc64Nvme(0x1234);
        assert!(matches!(
            Profile::new("k", ["r0"])
                .unwrap()
                .with_fetch_timeout(Duration::ZERO),
            Err(ConfigError::Invalid(_))
        ));

        let client = test_client(Vec::new());
        let profile = Profile::new("chunks", ["r0"]).unwrap();
        for (range, hints) in [
            (
                0..10,
                FetchHints {
                    object_size: Some(PAGE_SIZE + 1),
                    checksum: Some(crc),
                    exact: false,
                },
            ),
            (
                0..(PAGE_SIZE + 1),
                FetchHints {
                    object_size: None,
                    checksum: Some(crc),
                    exact: false,
                },
            ),
            (
                2..6,
                FetchHints {
                    object_size: Some(10),
                    checksum: Some(crc),
                    exact: true,
                },
            ),
        ] {
            let err = client
                .fetch(&profile, "k1", range, hints)
                .await
                .unwrap_err();
            assert!(matches!(err, ClientError::InvalidRequest(_)), "{err:?}");
        }

        let srv = spawn_h2(|_req| async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            partial_resp("late")
        })
        .await;

        let slow_default = CacheyClient::from_static_without_monitor(
            ClientConfig {
                timeouts: Timeouts::default(),
                tls: TlsMode::InsecureSelfSigned,
                ..ClientConfig::default()
            },
            [srv.endpoint.clone()],
        )
        .unwrap();
        let fast_profile = Profile::new("fast", ["r0"])
            .unwrap()
            .with_fetch_timeout(Duration::from_millis(60))
            .unwrap();
        assert_eq!(
            fast_profile.fetch_timeout(),
            Some(Duration::from_millis(60))
        );
        let start = Instant::now();
        let err = slow_default
            .fetch(&fast_profile, "k1", 0..4, FetchHints::default())
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Transport(TransportError::RequestTimeout(d)) if d == Duration::from_millis(60)),
            "{err:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    fn spawn_duplex_h2c_server(
        tag: &'static str,
        hits: Arc<AtomicUsize>,
    ) -> tokio::io::DuplexStream {
        use hyper::{server::conn::http2 as server_h2, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                let hits = Arc::clone(&hits);
                async move {
                    if req.uri().path() == cachey_common::STATS_PATH {
                        let body = serde_json::to_vec(&Stats {
                            egress_throughput_10s_bps: 128.0,
                            ingress_throughput_10s_bps: 64.0,
                            response_memory_utilization: ResponseMemoryUtilization {
                                normal: 0.25,
                                high: 0.10,
                            },
                        })
                        .unwrap();
                        return Ok::<_, Infallible>(full_resp(StatusCode::OK, body));
                    }
                    hits.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Infallible>(partial_resp(tag))
                }
            });
            let _ = server_h2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server_io), svc)
                .await;
        });
        client_io
    }

    #[tokio::test(start_paused = true)]
    async fn custom_connector_supports_fetch_stats_and_connect_demotion() {
        use std::sync::atomic::AtomicU8;

        const MODE_OK: u8 = 0;
        const MODE_REFUSE: u8 = 1;
        const MODE_HANG: u8 = 2;

        let ep_a: Endpoint = "cachey-0:4242".parse().unwrap();
        let ep_b: Endpoint = "cachey-1:4242".parse().unwrap();
        let mode_a = Arc::new(AtomicU8::new(MODE_OK));
        let dials_a = Arc::new(AtomicUsize::new(0));
        let hits_a = Arc::new(AtomicUsize::new(0));
        let hits_b = Arc::new(AtomicUsize::new(0));

        let client = CacheyClient::from_static_with_connector_without_monitor(
            ClientConfig {
                tls: TlsMode::Plaintext,
                timeouts: Timeouts {
                    connect: Duration::from_millis(50),
                    fetch: Duration::from_secs(1),
                    stats: Duration::from_secs(1),
                },
                ..ClientConfig::default()
            },
            [ep_a.clone(), ep_b.clone()],
            {
                let ep_a = ep_a.clone();
                let mode_a = Arc::clone(&mode_a);
                let dials_a = Arc::clone(&dials_a);
                let hits_a = Arc::clone(&hits_a);
                let hits_b = Arc::clone(&hits_b);
                move |endpoint: Endpoint| {
                    let is_a = endpoint == ep_a;
                    let mode = mode_a.load(Ordering::SeqCst);
                    let dials_a = Arc::clone(&dials_a);
                    let hits = Arc::clone(if is_a { &hits_a } else { &hits_b });
                    async move {
                        if is_a {
                            dials_a.fetch_add(1, Ordering::SeqCst);
                            if mode == MODE_REFUSE {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::ConnectionRefused,
                                    "simulated partition",
                                ));
                            }
                            if mode == MODE_HANG {
                                std::future::pending::<()>().await;
                            }
                        }
                        Ok(spawn_duplex_h2c_server(
                            if is_a { "from-a" } else { "from-b" },
                            hits,
                        ))
                    }
                }
            },
        )
        .unwrap();

        let profile = Profile::new("sim", ["r0"]).unwrap();
        let key_a = find_primary_key(&client, "sim", &ep_a, Priority::Normal);
        let fetch = || client.fetch(&profile, &key_a, 0..6, FetchHints::default());

        let digest_a = xxh3_64(b"from-a");
        let got = client
            .fetch_verified::<_, Xxh3Digest>(
                &profile,
                &key_a,
                0..6,
                &digest_a,
                FetchHints::default(),
            )
            .await
            .unwrap();
        assert_eq!(got.as_ref(), b"from-a");
        let stats = client
            .poll_stats(&ep_a, Duration::from_secs(1))
            .await
            .unwrap();
        assert!((stats.egress_throughput_10s_bps - 128.0).abs() < f64::EPSILON);

        let routing = || client.router.routing(&ep_a, Priority::Normal);
        client.normal_clients.clear();
        mode_a.store(MODE_REFUSE, Ordering::SeqCst);
        assert_eq!(fetch().await.unwrap().as_ref(), b"from-b");
        assert_eq!(routing(), EndpointRouting::Failed);
        let dials_after_refuse = dials_a.load(Ordering::SeqCst);
        assert_eq!(fetch().await.unwrap().as_ref(), b"from-b");
        assert_eq!(dials_a.load(Ordering::SeqCst), dials_after_refuse);

        mode_a.store(MODE_OK, Ordering::SeqCst);
        client
            .poll_stats(&ep_a, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(routing(), EndpointRouting::Reachable(1.0));

        client.normal_clients.clear();
        mode_a.store(MODE_HANG, Ordering::SeqCst);
        let start = Instant::now();
        assert_eq!(fetch().await.unwrap().as_ref(), b"from-b");
        assert_eq!(start.elapsed(), Duration::from_millis(50));
        assert_eq!(routing(), EndpointRouting::Failed);
        assert_eq!(hits_a.load(Ordering::SeqCst), 1);
        assert_eq!(hits_b.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn custom_connector_layers_tls_when_configured() {
        use hyper::{server::conn::http2 as server_h2, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};

        use crate::test_util::test_tls_acceptor;

        let (acceptor, _cert_der) = test_tls_acceptor();
        let tls_ep: Endpoint = "localhost:8443".parse().unwrap();
        let client = CacheyClient::from_static_with_connector(
            ClientConfig {
                tls: TlsMode::InsecureSelfSigned,
                ..ClientConfig::default()
            },
            [tls_ep],
            move |_endpoint| {
                let acceptor = acceptor.clone();
                async move {
                    let (client_io, server_io) = tokio::io::duplex(64 * 1024);
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(server_io).await else {
                            return;
                        };
                        let svc = service_fn(|_req| async {
                            Ok::<_, Infallible>(partial_resp("tls-duplex"))
                        });
                        let _ = server_h2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(tls), svc)
                            .await;
                    });
                    Ok(client_io)
                }
            },
        )
        .unwrap();
        let profile = Profile::new("tls-sim", ["r0"]).unwrap();
        let got = client
            .fetch(&profile, "k-tls", 0..10, FetchHints::default())
            .await
            .unwrap();
        assert_eq!(got.as_ref(), b"tls-duplex");
    }

    fn spawn_blackhole_duplex_server(
        conn_gen: usize,
        blackholed_stats_gen: Arc<AtomicUsize>,
        blackholed_all_gen: Arc<AtomicUsize>,
    ) -> tokio::io::DuplexStream {
        use hyper::{server::conn::http2 as server_h2, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                let blackholed_stats_gen = Arc::clone(&blackholed_stats_gen);
                let blackholed_all_gen = Arc::clone(&blackholed_all_gen);
                async move {
                    let is_stats = req.uri().path() == super::STATS_PATH;
                    if conn_gen <= blackholed_all_gen.load(Ordering::SeqCst)
                        || (is_stats && conn_gen <= blackholed_stats_gen.load(Ordering::SeqCst))
                    {
                        std::future::pending::<()>().await;
                    }
                    if is_stats {
                        Ok::<_, Infallible>(full_resp(
                            StatusCode::OK,
                            serde_json::to_string(&Stats::default()).unwrap(),
                        ))
                    } else {
                        Ok(partial_resp("fresh!"))
                    }
                }
            });
            let _ = server_h2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(server_io), svc)
                .await;
        });
        client_io
    }

    #[tokio::test(start_paused = true)]
    async fn stats_probe_timeout_retires_blackholed_connections_for_immediate_recovery() {
        let ep: Endpoint = "cachey-blackhole:4242".parse().unwrap();
        let blackholed_stats_gen = Arc::new(AtomicUsize::new(0));
        let blackholed_all_gen = Arc::new(AtomicUsize::new(0));
        let dial_gen = Arc::new(AtomicUsize::new(0));

        let client = CacheyClient::from_static_with_connector_without_monitor(
            ClientConfig {
                tls: TlsMode::Plaintext,
                timeouts: Timeouts {
                    connect: Duration::from_millis(50),
                    fetch: Duration::from_millis(100),
                    stats: Duration::from_millis(50),
                },
                ..ClientConfig::default()
            },
            [ep.clone()],
            {
                let blackholed_stats_gen = Arc::clone(&blackholed_stats_gen);
                let blackholed_all_gen = Arc::clone(&blackholed_all_gen);
                let dial_gen = Arc::clone(&dial_gen);
                move |_endpoint: Endpoint| {
                    let conn_gen = dial_gen.fetch_add(1, Ordering::SeqCst) + 1;
                    let stats_gen = Arc::clone(&blackholed_stats_gen);
                    let all_gen = Arc::clone(&blackholed_all_gen);
                    async move { Ok(spawn_blackhole_duplex_server(conn_gen, stats_gen, all_gen)) }
                }
            },
        )
        .unwrap();

        let profile = Profile::new("sim", ["r0"]).unwrap();
        let fetch = || client.fetch(&profile, "k", 0..6, FetchHints::default());
        let poll = || client.poll_stats(&ep, Duration::from_millis(50));
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");
        poll().await.unwrap();
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 1);
        assert_eq!(client.high_priority_clients.ready_slot_count(&ep), 1);

        // Probe-only timeout retires the probe's connection without evicting healthy normal slots.
        blackholed_stats_gen.store(dial_gen.load(Ordering::SeqCst), Ordering::SeqCst);
        assert!(matches!(
            poll().await,
            Err(StatsError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.high_priority_clients.ready_slot_count(&ep), 0);
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 1);
        let dials_before_fetch = dial_gen.load(Ordering::SeqCst);
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");
        assert_eq!(dial_gen.load(Ordering::SeqCst), dials_before_fetch);

        // Fetch timeout first, then /stats timeout -> retires both blackholed sockets.
        poll().await.unwrap();
        blackholed_all_gen.store(dial_gen.load(Ordering::SeqCst), Ordering::SeqCst);
        assert!(matches!(
            fetch().await,
            Err(ClientError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 1);
        assert!(matches!(
            poll().await,
            Err(StatsError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.high_priority_clients.ready_slot_count(&ep), 0);
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 0);
        poll().await.unwrap();
        assert_eq!(
            client.router.routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");

        // Reverse ordering: /stats times out and recovers on a fresh socket while an in-flight
        // normal fetch is still waiting on its blackholed socket; once that fetch times out, its
        // slot retires immediately.
        blackholed_all_gen.store(dial_gen.load(Ordering::SeqCst), Ordering::SeqCst);
        let (fetch_res, _) = tokio::join!(fetch(), async {
            assert!(matches!(
                poll().await,
                Err(StatsError::Transport(TransportError::RequestTimeout(_)))
            ));
            poll().await.unwrap()
        });
        assert!(matches!(
            fetch_res,
            Err(ClientError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 0);
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");
    }

    #[test]
    fn constructors_return_config_error_outside_tokio_runtime() {
        let ep: Endpoint = "127.0.0.1:4242".parse().unwrap();
        let cfg = ClientConfig {
            tls: TlsMode::Plaintext,
            ..ClientConfig::default()
        };
        let err = CacheyClient::from_static(cfg.clone(), [ep.clone()]).unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)), "{err:?}");

        let err = CacheyClient::from_static_with_connector(cfg, [ep], |_| async {
            let (a, _b) = tokio::io::duplex(64);
            Ok(a)
        })
        .unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_fetch_timeouts_retire_stalled_normal_socket_while_stats_stays_healthy() {
        let ep: Endpoint = "cachey-stalled-normal:4242".parse().unwrap();
        let blackholed_all_gen = Arc::new(AtomicUsize::new(0));
        let blackholed_stats_gen = Arc::new(AtomicUsize::new(0));
        let dial_gen = Arc::new(AtomicUsize::new(0));

        let client = CacheyClient::from_static_with_connector_without_monitor(
            ClientConfig {
                tls: TlsMode::Plaintext,
                timeouts: Timeouts {
                    connect: Duration::from_millis(50),
                    fetch: Duration::from_millis(100),
                    stats: Duration::from_millis(50),
                },
                ..ClientConfig::default()
            },
            [ep.clone()],
            {
                let blackholed_all_gen = Arc::clone(&blackholed_all_gen);
                let blackholed_stats_gen = Arc::clone(&blackholed_stats_gen);
                let dial_gen = Arc::clone(&dial_gen);
                move |_endpoint: Endpoint| {
                    let conn_gen = dial_gen.fetch_add(1, Ordering::SeqCst) + 1;
                    let stats_gen = Arc::clone(&blackholed_stats_gen);
                    let all_gen = Arc::clone(&blackholed_all_gen);
                    async move { Ok(spawn_blackhole_duplex_server(conn_gen, stats_gen, all_gen)) }
                }
            },
        )
        .unwrap();

        let profile = Profile::new("sim", ["r0"]).unwrap();
        let fetch = || client.fetch(&profile, "k", 0..6, FetchHints::default());
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");
        let normal_gen = dial_gen.load(Ordering::SeqCst);
        client
            .poll_stats(&ep, Duration::from_millis(50))
            .await
            .unwrap();

        // Blackhole ONLY the normal connection (gen 1) while /stats (gen 2) stays healthy.
        blackholed_all_gen.store(normal_gen, Ordering::SeqCst);
        assert!(matches!(
            fetch().await,
            Err(ClientError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 1);

        // /stats stays healthy, yet a 2nd consecutive fetch timeout with no progress retires gen 1.
        client
            .poll_stats(&ep, Duration::from_millis(50))
            .await
            .unwrap();
        assert!(matches!(
            fetch().await,
            Err(ClientError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 0);
        assert_eq!(fetch().await.unwrap().as_ref(), b"fresh!");
    }

    #[tokio::test(start_paused = true)]
    async fn probe_failure_does_not_taint_connection_with_newer_progress() {
        let ep: Endpoint = "cachey-progress:4242".parse().unwrap();
        let blackholed_stats_gen = Arc::new(AtomicUsize::new(0));
        let blackholed_all_gen = Arc::new(AtomicUsize::new(0));
        let dial_gen = Arc::new(AtomicUsize::new(0));

        let client = CacheyClient::from_static_with_connector_without_monitor(
            ClientConfig {
                tls: TlsMode::Plaintext,
                timeouts: Timeouts {
                    connect: Duration::from_millis(50),
                    fetch: Duration::from_millis(100),
                    stats: Duration::from_millis(80),
                },
                ..ClientConfig::default()
            },
            [ep.clone()],
            {
                let blackholed_stats_gen = Arc::clone(&blackholed_stats_gen);
                let blackholed_all_gen = Arc::clone(&blackholed_all_gen);
                let dial_gen = Arc::clone(&dial_gen);
                move |_endpoint: Endpoint| {
                    let conn_gen = dial_gen.fetch_add(1, Ordering::SeqCst) + 1;
                    let stats_gen = Arc::clone(&blackholed_stats_gen);
                    let all_gen = Arc::clone(&blackholed_all_gen);
                    async move { Ok(spawn_blackhole_duplex_server(conn_gen, stats_gen, all_gen)) }
                }
            },
        )
        .unwrap();

        let profile = Profile::new("sim", ["r0"]).unwrap();
        let fetch = || client.fetch(&profile, "k", 0..6, FetchHints::default());
        client
            .poll_stats(&ep, Duration::from_millis(80))
            .await
            .unwrap();
        blackholed_stats_gen.store(dial_gen.load(Ordering::SeqCst), Ordering::SeqCst);

        // Start a slow failing /stats probe, and while it is waiting open & use a fresh normal
        // connection so its `last_progress_at > probe_started_at`.
        let (probe_res, fetch_res) =
            tokio::join!(client.poll_stats(&ep, Duration::from_millis(80)), async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                fetch().await
            });
        assert!(matches!(
            probe_res,
            Err(StatsError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(fetch_res.unwrap().as_ref(), b"fresh!");

        // Because the normal connection made progress after the probe started, a single fetch
        // timeout afterward must NOT retire it (it was not tainted by the older probe failure).
        blackholed_all_gen.store(dial_gen.load(Ordering::SeqCst), Ordering::SeqCst);
        assert!(matches!(
            fetch().await,
            Err(ClientError::Transport(TransportError::RequestTimeout(_)))
        ));
        assert_eq!(client.normal_clients.ready_slot_count(&ep), 1);
    }
}
