mod endpoints;
mod metrics;
mod pool;
#[cfg(test)]
mod test_util;
mod transport;

use std::{borrow::Cow, fmt, hash::Hash, ops::Range, pin::Pin, sync::Arc, time::Duration};

use bytes::{Bytes, BytesMut};
pub use cachey_proto as proto;
use cachey_proto::{
    Checksum, MAX_RANGE_END, ObjectKey, ObjectKind, ReplicaName, STATS_PATH, Stats, fetch_path,
    headers::{
        C0_BACKEND, C0_CHECKSUM, C0_CONFIG, C0_EXACT, C0_EXACT_TRUE, C0_OBJECT_SIZE, C0_REPLICA,
        range_header_value, supports_checksum,
    },
};
use compact_str::CompactString;
use dashmap::DashMap;
use http::{
    HeaderValue, Method, StatusCode, Version,
    header::RANGE,
    uri::{Authority, Parts as UriParts, PathAndQuery, Scheme},
};
use http_body::Body as _;
use rand::RngExt as _;
use smallvec::SmallVec;
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tokio_util::task::AbortOnDropHandle;

use self::{
    endpoints::rendezvous_hash,
    metrics::ProfileMetrics,
    pool::{ClientPool, RequestMode},
    transport::{EmptyBody, build_tls_connector},
};
pub use self::{
    endpoints::{Endpoint, Endpoints, InvalidEndpoint},
    pool::PoolConfig,
    transport::{TlsMode, TransportError},
};

const MAX_STATS_BODY_BYTES: usize = 64 * 1024;
const DEFAULT_IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(90);

/// Transport latency/payload class selecting which per-endpoint HTTP/2 connection pool a
/// [`Profile`] uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PoolClass {
    LowLatency,
    Bulk,
}

/// Request and connection timeouts for [`CacheyClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// TCP + TLS + HTTP/2 handshake timeout per connection dial.
    pub connect: Duration,
    /// Per-attempt timeout for [`CacheyClient::fetch`] / [`CacheyClient::fetch_verified`]. A
    /// failover retry on a peer endpoint receives its own attempt timeout.
    pub fetch: Duration,
    /// Timeout for each `/stats` poll request.
    pub stats: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(2),
            fetch: Duration::from_secs(10),
            stats: Duration::from_secs(2),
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

/// Soft per-endpoint load bounds used for load-aware rendezvous routing based on `/stats`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadBounds {
    /// Optional soft 10s ingress/egress network throughput cap per endpoint in bytes/sec (default:
    /// `None`, no throughput cap).
    pub network_bps: Option<f64>,
    /// Soft response-memory utilization cap for normal-priority profiles (default: `0.80`).
    pub normal_response_memory_utilization: f64,
    /// Soft response-memory utilization cap for high-priority profiles (default: `0.95`).
    pub high_response_memory_utilization: f64,
    /// Maximum age of a `/stats` sample before optimistically assuming an endpoint is under
    /// bounds.
    pub stats_freshness: Duration,
    /// Interval between `/stats` polling rounds.
    pub stats_poll_interval: Duration,
}

impl Default for LoadBounds {
    fn default() -> Self {
        Self {
            network_bps: None,
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(10),
        }
    }
}

impl LoadBounds {
    fn validate(self) -> Result<(), &'static str> {
        if let Some(network_bps) = self.network_bps
            && (!network_bps.is_finite() || network_bps <= 0.0)
        {
            return Err("network_bps must be finite and positive");
        }
        if !self.normal_response_memory_utilization.is_finite()
            || self.normal_response_memory_utilization <= 0.0
            || self.normal_response_memory_utilization > 1.0
        {
            return Err("normal_response_memory_utilization must be in (0.0, 1.0]");
        }
        if !self.high_response_memory_utilization.is_finite()
            || self.high_response_memory_utilization <= 0.0
            || self.high_response_memory_utilization > 1.0
        {
            return Err("high_response_memory_utilization must be in (0.0, 1.0]");
        }
        if self.stats_freshness.is_zero() {
            return Err("stats_freshness must be positive");
        }
        if self.stats_poll_interval.is_zero() {
            return Err("stats_poll_interval must be positive");
        }
        if self.stats_freshness < self.stats_poll_interval {
            return Err("stats_freshness must be at least stats_poll_interval");
        }
        Ok(())
    }

    fn is_under_bounds(&self, stats: &Stats, high_priority: bool) -> bool {
        let under_network = self.network_bps.is_none_or(|limit| {
            stats.ingress_throughput_10s_bps < limit && stats.egress_throughput_10s_bps < limit
        });
        let under_response_memory = if high_priority {
            stats.response_memory_utilization.high < self.high_response_memory_utilization
        } else {
            stats.response_memory_utilization.normal < self.normal_response_memory_utilization
        };
        under_network && under_response_memory
    }
}

/// Configuration for [`CacheyClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub timeouts: Timeouts,
    pub tls: TlsMode,
    pub low_latency_pool: PoolConfig,
    pub bulk_pool: PoolConfig,
    pub idle_conn_timeout: Duration,
    pub load_bounds: LoadBounds,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            timeouts: Timeouts::default(),
            tls: TlsMode::Standard,
            low_latency_pool: PoolConfig::low_latency(),
            bulk_pool: PoolConfig::bulk(),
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
    pool_class: PoolClass,
    high_priority: bool,
    metrics: ProfileMetrics,
}

impl Profile {
    pub fn new(
        kind: impl Into<Cow<'static, str>>,
        replicas: impl IntoIterator<Item: AsRef<str>>,
        pool_class: PoolClass,
    ) -> Result<Self, ConfigError> {
        let kind = kind.into();
        ObjectKind::new(kind.as_ref()).map_err(ConfigError::Invalid)?;
        let replicas = replicas
            .into_iter()
            .map(|replica| {
                let name = ReplicaName::new(replica.as_ref()).map_err(ConfigError::Invalid)?;
                Ok(HeaderValue::from_str(name.as_ref())?)
            })
            .collect::<Result<SmallVec<[HeaderValue; 3]>, ConfigError>>()?;
        if replicas.is_empty() {
            // Cachey uses `kind` as the default replica name when `C0-Replica` is omitted.
            ReplicaName::new(kind.as_ref()).map_err(ConfigError::Invalid)?;
        }
        let metrics = ProfileMetrics::new(kind.clone());
        Ok(Self {
            kind,
            replicas,
            config: None,
            backend: None,
            pool_class,
            high_priority: false,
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

    /// Configures whether `/stats` load shedding checks Cachey's high-priority response-memory
    /// utilization bucket instead of the normal-priority bucket (default: `false`).
    #[must_use]
    pub const fn with_high_priority(mut self, high_priority: bool) -> Self {
        self.high_priority = high_priority;
        self
    }

    #[must_use]
    pub fn kind(&self) -> &str {
        &self.kind
    }

    #[must_use]
    pub const fn pool_class(&self) -> PoolClass {
        self.pool_class
    }

    #[must_use]
    pub const fn is_high_priority(&self) -> bool {
        self.high_priority
    }
}

/// Optional request hints forwarded via `C0-*` headers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FetchHints {
    /// Expected full object size (`C0-Object-Size`).
    pub object_size: Option<u64>,
    /// Expected whole-object checksum (`C0-Checksum`), attached only when single-page rules allow.
    pub checksum: Option<Checksum>,
    /// Request and cache this exact range as a single entry (`C0-Exact: true`).
    pub exact: bool,
}

/// Streaming 64-bit body digest used by [`CacheyClient::fetch_verified`].
pub trait Digest64: Default {
    fn update(&mut self, data: &[u8]);
    fn finalize(self) -> u64;

    #[must_use]
    fn oneshot(data: &[u8]) -> u64 {
        let mut digest = Self::default();
        digest.update(data);
        digest.finalize()
    }
}

#[derive(Default)]
struct NoDigest;

impl Digest64 for NoDigest {
    fn update(&mut self, _data: &[u8]) {}

    fn finalize(self) -> u64 {
        0
    }

    fn oneshot(_data: &[u8]) -> u64 {
        0
    }
}

/// Error returned by [`CacheyClient::fetch`] and [`CacheyClient::fetch_verified`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    #[error("no Cachey endpoints available")]
    NoEndpoints,
    #[error("invalid byte range {0:?}")]
    InvalidRange(Range<u64>),
    #[error("Cachey rejected request (400 Bad Request)")]
    InvalidRequest,
    #[error("object not found (404 Not Found)")]
    NotFound,
    #[error("conflicting object metadata or checksum (409 Conflict)")]
    Conflict,
    #[error("range not satisfiable (416 Range Not Satisfiable)")]
    RangeNotSatisfiable,
    #[error("object exceeds maximum supported size (422 Unprocessable Entity)")]
    ObjectTooLarge,
    #[error("Cachey temporarily unavailable ({0})")]
    Unavailable(StatusCode),
    #[error("unexpected Cachey HTTP status ({0})")]
    UnexpectedStatus(StatusCode),
    #[error("response body length mismatch: expected {expected} bytes, got {actual}")]
    LengthMismatch { expected: usize, actual: usize },
    #[error("response body checksum mismatch: expected {expected:#018x}, got {actual:#018x}")]
    ChecksumMismatch { expected: u64, actual: u64 },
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
                | Self::InvalidRequest
                | Self::NotFound
                | Self::Conflict
                | Self::RangeNotSatisfiable
                | Self::ObjectTooLarge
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

#[derive(Debug)]
struct ThroughputInfo {
    checked_at: Instant,
    stats: Option<Stats>,
}

#[derive(Debug, Clone)]
struct EndpointThroughputs {
    entries: Arc<DashMap<Endpoint, ThroughputInfo>>,
    bounds: LoadBounds,
}

impl EndpointThroughputs {
    fn new(bounds: LoadBounds) -> Self {
        Self {
            entries: Arc::new(DashMap::new()),
            bounds,
        }
    }

    fn endpoint_tier(&self, endpoint: &Endpoint, high_priority: bool) -> u8 {
        let Some(info) = self.entries.get(endpoint) else {
            return 0;
        };
        if info.checked_at.elapsed() > self.bounds.stats_freshness {
            return 0;
        }
        match info.stats.as_ref() {
            None => 2,
            Some(stats) if self.bounds.is_under_bounds(stats, high_priority) => 0,
            Some(_) => 1,
        }
    }

    /// Selects the highest-preference endpoint in a single zero-allocation pass over `endpoints`
    /// (tier 0: healthy/unknown/stale, tier 1: overloaded, tier 2: stats-failed; lowest
    /// rendezvous hash wins within a tier).
    fn select_endpoint<K: Hash + ?Sized>(
        &self,
        endpoints: &Endpoints,
        key: &K,
        excl: Option<&Endpoint>,
        high_priority: bool,
    ) -> Option<Endpoint> {
        let mut best: Option<(u8, u64, &Endpoint)> = None;
        for endpoint in endpoints.iter() {
            if excl == Some(endpoint) {
                continue;
            }
            let hash = rendezvous_hash(key, endpoint);
            if let Some((0, best_hash, _)) = best
                && hash >= best_hash
            {
                continue;
            }
            let tier = self.endpoint_tier(endpoint, high_priority);
            let better = match best {
                None => true,
                Some((best_tier, best_hash, _)) => (tier, hash) < (best_tier, best_hash),
            };
            if better {
                best = Some((tier, hash, endpoint));
            }
        }
        best.map(|(_, _, endpoint)| endpoint.clone())
    }

    fn update(&self, endpoint: Endpoint, checked_at: Instant, stats: Option<Stats>) {
        match self.entries.entry(endpoint) {
            dashmap::Entry::Occupied(mut entry) => {
                if entry.get().checked_at <= checked_at {
                    entry.insert(ThroughputInfo { checked_at, stats });
                }
            }
            dashmap::Entry::Vacant(entry) => {
                entry.insert(ThroughputInfo { checked_at, stats });
            }
        }
    }

    fn mark_failed(&self, endpoint: Endpoint) {
        self.update(endpoint, Instant::now(), None);
    }

    fn spawn_monitor(
        &self,
        low_latency_clients: Arc<ClientPool>,
        bulk_clients: Arc<ClientPool>,
        stats_timeout: Duration,
        idle_conn_timeout: Duration,
        mut endpoints_rx: watch::Receiver<Arc<Endpoints>>,
    ) -> AbortOnDropHandle<()> {
        let throughputs = self.clone();
        let cadence = self.bounds.stats_poll_interval;
        AbortOnDropHandle::new(tokio::spawn(async move {
            let initial_delay = rand::rng().random_range(Duration::ZERO..cadence);
            let mut next_poll = Instant::now() + initial_delay;
            let mut watch_open = true;
            let prune = |endpoints: &Endpoints| {
                throughputs
                    .entries
                    .retain(|endpoint, _info| endpoints.contains(endpoint));
                low_latency_clients.retain_endpoints(endpoints);
                bulk_clients.retain_endpoints(endpoints);
            };

            loop {
                tokio::select! {
                    () = tokio::time::sleep_until(next_poll) => {
                        let round_start = Instant::now();
                        let endpoints = endpoints_rx.borrow_and_update().clone();
                        poll_stats_round(
                            &throughputs,
                            &low_latency_clients,
                            &endpoints,
                            &endpoints_rx,
                            stats_timeout,
                        )
                        .await;
                        let current = endpoints_rx.borrow_and_update().clone();
                        prune(&current);
                        low_latency_clients.evict_idle(idle_conn_timeout);
                        bulk_clients.evict_idle(idle_conn_timeout);
                        next_poll = round_start + cadence;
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
}

async fn poll_stats_round(
    throughputs: &EndpointThroughputs,
    low_latency_clients: &Arc<ClientPool>,
    endpoints: &Endpoints,
    endpoints_rx: &watch::Receiver<Arc<Endpoints>>,
    stats_timeout: Duration,
) {
    const MAX_CONCURRENT_POLLS: usize = 8;

    let mut tasks = JoinSet::new();
    for endpoint in endpoints.iter() {
        while tasks.len() >= MAX_CONCURRENT_POLLS {
            let _ = tasks.join_next().await;
        }
        if !endpoints_rx.borrow().contains(endpoint) {
            continue;
        }
        let clients = Arc::clone(low_latency_clients);
        let throughputs = throughputs.clone();
        let endpoints_rx = endpoints_rx.clone();
        let endpoint = endpoint.clone();
        tasks.spawn(async move {
            let checked_at = Instant::now();
            let stats = match fetch_stats_inner(&clients, &endpoint, stats_timeout).await {
                Ok(stats) => Some(stats),
                Err(err) => {
                    tracing::warn!(%endpoint, %err, "failed to get Cachey /stats");
                    None
                }
            };
            if endpoints_rx.borrow().contains(&endpoint) {
                throughputs.update(endpoint, checked_at, stats);
            }
        });
    }
    while tasks.join_next().await.is_some() {}
}

/// HTTP/2 client for a cluster of Cachey servers with pack-and-spill connection pooling,
/// load-aware rendezvous routing, and `/stats`-driven endpoint demotion.
#[derive(Debug)]
pub struct CacheyClient {
    low_latency_clients: Arc<ClientPool>,
    bulk_clients: Arc<ClientPool>,
    fetch_timeout: Duration,
    endpoints: watch::Receiver<Arc<Endpoints>>,
    throughputs: EndpointThroughputs,
    _monitor: Option<AbortOnDropHandle<()>>,
}

impl CacheyClient {
    /// Creates a client backed by a dynamic [`Endpoints`] watch channel and spawns the background
    /// `/stats` and connection-maintenance task.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn new(
        config: ClientConfig,
        endpoints: watch::Receiver<Arc<Endpoints>>,
    ) -> Result<Self, ConfigError> {
        Self::new_inner(config, endpoints, true)
    }

    /// Creates a client targeting a static list of Cachey endpoints.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn from_static(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
    ) -> Result<Self, ConfigError> {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new(config, rx)
    }

    #[cfg(test)]
    pub(crate) fn from_static_without_monitor(
        config: ClientConfig,
        endpoints: impl IntoIterator<Item = Endpoint>,
    ) -> Result<Self, ConfigError> {
        let (_tx, rx) = watch::channel(Arc::new(Endpoints::new(endpoints)));
        Self::new_inner(config, rx, false)
    }

    fn new_inner(
        config: ClientConfig,
        endpoints: watch::Receiver<Arc<Endpoints>>,
        spawn_monitor: bool,
    ) -> Result<Self, ConfigError> {
        config.timeouts.validate().map_err(ConfigError::Invalid)?;
        config
            .low_latency_pool
            .validate()
            .map_err(ConfigError::Invalid)?;
        config.bulk_pool.validate().map_err(ConfigError::Invalid)?;
        config
            .load_bounds
            .validate()
            .map_err(ConfigError::Invalid)?;

        let tls = build_tls_connector(config.tls)?;
        let low_latency_clients = Arc::new(ClientPool::new(
            "low_latency",
            config.low_latency_pool,
            tls.clone(),
            config.timeouts.connect,
        ));
        let bulk_clients = Arc::new(ClientPool::new(
            "bulk",
            config.bulk_pool,
            tls,
            config.timeouts.connect,
        ));
        let throughputs = EndpointThroughputs::new(config.load_bounds);

        let monitor = spawn_monitor.then(|| {
            throughputs.spawn_monitor(
                Arc::clone(&low_latency_clients),
                Arc::clone(&bulk_clients),
                config.timeouts.stats,
                config.idle_conn_timeout,
                endpoints.clone(),
            )
        });

        Ok(Self {
            low_latency_clients,
            bulk_clients,
            fetch_timeout: config.timeouts.fetch,
            endpoints,
            throughputs,
            _monitor: monitor,
        })
    }

    fn pool(&self, class: PoolClass) -> &ClientPool {
        match class {
            PoolClass::LowLatency => &self.low_latency_clients,
            PoolClass::Bulk => &self.bulk_clients,
        }
    }

    fn current_endpoints(&self) -> Arc<Endpoints> {
        self.endpoints.borrow().clone()
    }

    fn demote_endpoint(&self, endpoint: &Endpoint) {
        if self.current_endpoints().contains(endpoint) {
            self.throughputs.mark_failed(endpoint.clone());
        }
    }

    /// Fetches `data_range` (`start..end`, exclusive end) of `key` and retries once on another
    /// ranked endpoint for transient errors.
    ///
    /// Matches Cachey's `206 Partial Content` EOF-clipping contract:
    /// - Responses must be non-empty and at most `data_range.end - data_range.start` bytes.
    /// - When [`FetchHints::object_size`] is `Some(size)` with `data_range.start < size`, enforces
    ///   the exact clipped length `data_range.end.min(size) - data_range.start`.
    /// - When [`FetchHints::object_size`] is `None`, enforces any server `Content-Length` header
    ///   within `1..=max_len` (without over-allocating `max_len`), or accepts `1..=max_len` bytes
    ///   if `Content-Length` is absent.
    pub async fn fetch<K: Hash + fmt::Display + ?Sized>(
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
    /// is `None`) and streaming response frames through `D` to verify `expected_digest`
    /// (single-frame responses take a zero-copy `D::oneshot` fast path).
    pub async fn fetch_verified<K: Hash + fmt::Display + ?Sized, D: Digest64>(
        &self,
        profile: &Profile,
        key: &K,
        data_range: Range<u64>,
        expected_digest: u64,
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
        fetch_stats_inner(&self.low_latency_clients, endpoint, timeout).await
    }

    #[cfg(test)]
    async fn poll_stats(
        &self,
        endpoint: &Endpoint,
        timeout: Duration,
    ) -> Result<Stats, StatsError> {
        let checked_at = Instant::now();
        let result = self.fetch_stats(endpoint, timeout).await;
        if self.current_endpoints().contains(endpoint) {
            self.throughputs
                .update(endpoint.clone(), checked_at, result.as_ref().ok().copied());
        }
        result
    }

    async fn fetch_attempt<D: Digest64>(
        &self,
        endpoint: &Endpoint,
        target: FetchTarget<'_>,
    ) -> Result<Bytes, ClientError> {
        let clients = self.pool(target.profile.pool_class);
        let outcome = clients
            .execute(
                endpoint,
                target.body_length.upper_bound(),
                RequestMode::Fetch,
                self.fetch_timeout,
                |authority| {
                    build_fetch_request(
                        authority,
                        target.path,
                        target.profile,
                        target.data_range,
                        target.hints,
                    )
                },
                |resp| async move {
                    match resp.status() {
                        StatusCode::PARTIAL_CONTENT => {}
                        StatusCode::BAD_REQUEST => {
                            return Err(FetchAttemptError::Client(ClientError::InvalidRequest));
                        }
                        StatusCode::NOT_FOUND => {
                            return Err(FetchAttemptError::Client(ClientError::NotFound));
                        }
                        StatusCode::CONFLICT => {
                            return Err(FetchAttemptError::Client(ClientError::Conflict));
                        }
                        StatusCode::RANGE_NOT_SATISFIABLE => {
                            return Err(FetchAttemptError::Client(
                                ClientError::RangeNotSatisfiable,
                            ));
                        }
                        StatusCode::UNPROCESSABLE_ENTITY => {
                            return Err(FetchAttemptError::Client(ClientError::ObjectTooLarge));
                        }
                        status
                        @ (StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT) => {
                            return Err(FetchAttemptError::Client(ClientError::Unavailable(
                                status,
                            )));
                        }
                        status => {
                            return Err(FetchAttemptError::Client(ClientError::UnexpectedStatus(
                                status,
                            )));
                        }
                    }

                    read_and_verify_body::<D>(
                        resp.into_body(),
                        target.body_length,
                        target.expected_digest,
                    )
                    .await
                },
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

    async fn fetch_inner<K: Hash + fmt::Display + ?Sized, D: Digest64>(
        &self,
        profile: &Profile,
        key: &K,
        data_range: Range<u64>,
        expected_digest: Option<u64>,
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

        let path = match build_fetch_path(&profile.kind, key) {
            Ok(path) => path,
            Err(err) => {
                profile.metrics.inc_failure();
                return Err(err);
            }
        };

        let endpoints = self.current_endpoints();
        let Some(orig_endpoint) =
            self.throughputs
                .select_endpoint(&endpoints, key, None, profile.high_priority)
        else {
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
                match self.throughputs.select_endpoint(
                    &endpoints,
                    key,
                    Some(&orig_endpoint),
                    profile.high_priority,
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

#[derive(Clone, Copy)]
struct FetchTarget<'a> {
    path: &'a PathAndQuery,
    profile: &'a Profile,
    data_range: &'a Range<u64>,
    body_length: BodyLength,
    expected_digest: Option<u64>,
    hints: FetchHints,
}

fn build_fetch_path<K: fmt::Display + ?Sized>(
    kind: &str,
    key: &K,
) -> Result<PathAndQuery, ClientError> {
    use std::fmt::Write as _;

    let mut object = CompactString::default();
    if write!(&mut object, "{key}").is_err() || ObjectKey::new(object.as_str()).is_err() {
        return Err(ClientError::InvalidRequest);
    }
    PathAndQuery::from_maybe_shared(Bytes::from(fetch_path(kind, &object)))
        .map_err(|err| ClientError::Transport(TransportError::InvalidUri(err)))
}

pub(crate) fn build_uri(authority: &Authority, path: PathAndQuery) -> http::Uri {
    let mut parts = UriParts::default();
    parts.scheme = Some(Scheme::HTTPS);
    parts.authority = Some(authority.clone());
    parts.path_and_query = Some(path);
    http::Uri::from_parts(parts).expect("scheme, authority, and path_and_query are set")
}

fn build_fetch_request(
    authority: &Authority,
    path: &PathAndQuery,
    profile: &Profile,
    data_range: &Range<u64>,
    hints: FetchHints,
) -> http::Request<EmptyBody> {
    let mut req = http::Request::new(EmptyBody);
    *req.method_mut() = Method::GET;
    *req.version_mut() = Version::HTTP_2;
    *req.uri_mut() = build_uri(authority, path.clone());

    let checksum = hints
        .checksum
        .filter(|_| supports_checksum(data_range, hints.object_size, hints.exact));

    let headers = req.headers_mut();
    headers.reserve(
        1 + profile.replicas.len()
            + usize::from(profile.config.is_some())
            + usize::from(profile.backend.is_some())
            + usize::from(hints.object_size.is_some())
            + usize::from(checksum.is_some())
            + usize::from(hints.exact),
    );
    headers.insert(
        RANGE,
        range_header_value(data_range.start..=(data_range.end - 1)),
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
        headers.insert(C0_OBJECT_SIZE, HeaderValue::from(object_size));
    }
    if let Some(checksum) = checksum {
        headers.insert(C0_CHECKSUM, checksum.to_header_value());
    }
    if hints.exact {
        headers.insert(C0_EXACT, C0_EXACT_TRUE);
    }
    req
}

fn build_stats_request(authority: &Authority) -> http::Request<EmptyBody> {
    let mut req = http::Request::new(EmptyBody);
    *req.method_mut() = Method::GET;
    *req.version_mut() = Version::HTTP_2;
    *req.uri_mut() = build_uri(authority, PathAndQuery::from_static(STATS_PATH));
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

fn check_digest(expected: u64, actual: u64) -> Result<(), FetchAttemptError> {
    if actual != expected {
        return Err(FetchAttemptError::Client(ClientError::ChecksumMismatch {
            expected,
            actual,
        }));
    }
    Ok(())
}

async fn read_and_verify_body<D: Digest64>(
    mut body: hyper::body::Incoming,
    length: BodyLength,
    expected_digest: Option<u64>,
) -> Result<Bytes, FetchAttemptError> {
    let map_hyper = |err| FetchAttemptError::Transport(TransportError::Hyper(err));
    let content_length = body.size_hint().exact();
    let (exact_len, max_len) = match length {
        BodyLength::Exact(expected) => {
            if let Some(cl) = content_length
                && cl != expected as u64
            {
                return Err(FetchAttemptError::Client(ClientError::LengthMismatch {
                    expected,
                    actual: usize::try_from(cl).unwrap_or(usize::MAX),
                }));
            }
            (Some(expected), expected)
        }
        BodyLength::Bounded { max_len } => {
            if let Some(cl) = content_length {
                if cl == 0 || cl > max_len as u64 {
                    return Err(FetchAttemptError::Client(ClientError::LengthMismatch {
                        expected: max_len,
                        actual: usize::try_from(cl).unwrap_or(usize::MAX),
                    }));
                }
                let cl = usize::try_from(cl).expect("cl <= max_len fits in usize");
                (Some(cl), cl)
            } else {
                (None, max_len)
            }
        }
    };

    let length_mismatch = |actual| {
        FetchAttemptError::Client(ClientError::LengthMismatch {
            expected: exact_len.unwrap_or(max_len),
            actual,
        })
    };

    let Some(first) = next_data_frame(&mut body).await.map_err(map_hyper)? else {
        return Err(length_mismatch(0));
    };
    if first.len() > max_len {
        return Err(length_mismatch(first.len()));
    }

    let second = if body.is_end_stream() {
        None
    } else {
        next_data_frame(&mut body).await.map_err(map_hyper)?
    };
    let Some(second) = second else {
        if let Some(expected) = exact_len
            && first.len() != expected
        {
            return Err(length_mismatch(first.len()));
        }
        if let Some(expected) = expected_digest {
            check_digest(expected, D::oneshot(&first))?;
        }
        return Ok(first);
    };

    let two_len = first.len().saturating_add(second.len());
    if two_len > max_len {
        return Err(length_mismatch(two_len));
    }

    let initial_cap = if content_length.is_some() {
        exact_len.unwrap_or(two_len)
    } else {
        two_len
    };
    let mut buf = BytesMut::with_capacity(initial_cap);
    let mut digest = D::default();
    let mut push = |chunk: Bytes| -> Result<(), FetchAttemptError> {
        let new_len = buf.len().saturating_add(chunk.len());
        if new_len > max_len {
            return Err(length_mismatch(new_len));
        }
        if expected_digest.is_some() {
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

    if let Some(expected) = exact_len
        && buf.len() != expected
    {
        return Err(length_mismatch(buf.len()));
    }
    if let Some(expected) = expected_digest {
        check_digest(expected, digest.finalize())?;
    }
    Ok(buf.freeze())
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
    low_latency_clients: &ClientPool,
    endpoint: &Endpoint,
    timeout: Duration,
) -> Result<Stats, StatsError> {
    low_latency_clients
        .execute(
            endpoint,
            0,
            RequestMode::Probe,
            timeout,
            build_stats_request,
            |resp| async move {
                if resp.status() != StatusCode::OK {
                    return Err(StatsError::Status(resp.status()));
                }
                let body = read_bounded_body(resp.into_body(), MAX_STATS_BODY_BYTES).await?;
                serde_json::from_slice(&body).map_err(StatsError::Json)
            },
        )
        .await?
}

#[cfg(test)]
mod tests {
    use std::{
        ops::Range,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use bytes::Bytes;
    use cachey_proto::{
        Checksum, MAX_RANGE_END, ObjectKey, PAGE_SIZE, ResponseMemoryUtilization, Stats,
    };
    use http::{Response, StatusCode};
    use proptest::{collection, prop_assert_eq, proptest};
    use rstest::rstest;
    use rustls::RootCertStore;
    use tokio::{
        net::TcpListener,
        time::{Instant, advance},
    };
    use xxhash_rust::xxh3::xxh3_64;

    use super::{
        CacheyClient, ClientConfig, ClientError, ConfigError, Endpoint, EndpointThroughputs,
        Endpoints, FetchHints, LoadBounds, MAX_STATS_BODY_BYTES, PoolClass, Profile, StatsError,
        TlsMode, TransportError, build_fetch_path, build_fetch_request, poll_stats_round,
    };
    use crate::test_util::{
        ChunkedBody, Xxh3Digest, find_primary_key, full_resp, spawn_h2, spawn_h2_on, test_client,
    };

    #[rstest]
    #[case::zero_conns(|c: &mut ClientConfig| c.low_latency_pool.max_conns = 0)]
    #[case::zero_spill_streams(|c: &mut ClientConfig| c.low_latency_pool.spill_streams = 0)]
    #[case::zero_spill_bytes(|c: &mut ClientConfig| c.low_latency_pool.spill_bytes = 0)]
    #[case::zero_stream_window(|c: &mut ClientConfig| c.low_latency_pool.initial_stream_window_size = 0)]
    #[case::overflow_stream_window(|c: &mut ClientConfig| c.low_latency_pool.initial_stream_window_size = u32::MAX)]
    #[case::zero_conn_window(|c: &mut ClientConfig| c.bulk_pool.initial_connection_window_size = 0)]
    #[case::overflow_conn_window(|c: &mut ClientConfig| c.bulk_pool.initial_connection_window_size = u32::MAX)]
    #[case::zero_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(0.0))]
    #[case::nan_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(f64::NAN))]
    #[case::inf_network_bps(|c: &mut ClientConfig| c.load_bounds.network_bps = Some(f64::INFINITY))]
    #[case::zero_normal_util(|c: &mut ClientConfig| c.load_bounds.normal_response_memory_utilization = 0.0)]
    #[case::over_one_normal_util(|c: &mut ClientConfig| c.load_bounds.normal_response_memory_utilization = 1.01)]
    #[case::nan_high_util(|c: &mut ClientConfig| c.load_bounds.high_response_memory_utilization = f64::NAN)]
    #[case::zero_freshness(|c: &mut ClientConfig| c.load_bounds.stats_freshness = Duration::ZERO)]
    #[case::zero_poll_interval(|c: &mut ClientConfig| c.load_bounds.stats_poll_interval = Duration::ZERO)]
    #[case::freshness_below_poll_interval(|c: &mut ClientConfig| {
        c.load_bounds.stats_poll_interval = Duration::from_secs(10);
        c.load_bounds.stats_freshness = Duration::from_secs(5);
    })]
    #[case::zero_connect_timeout(|c: &mut ClientConfig| c.timeouts.connect = Duration::ZERO)]
    #[case::zero_fetch_timeout(|c: &mut ClientConfig| c.timeouts.fetch = Duration::ZERO)]
    #[case::zero_stats_timeout(|c: &mut ClientConfig| c.timeouts.stats = Duration::ZERO)]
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
        let res = Profile::new(kind, replica, PoolClass::LowLatency).and_then(|p| match backend {
            Some(b) => p.with_backend(b),
            None => Ok(p),
        });
        assert!(matches!(
            res,
            Err(ConfigError::Invalid(_) | ConfigError::InvalidHeaderValue(_))
        ));
    }

    #[test]
    fn fetch_request_attaches_checksum_only_within_single_page_rules() {
        let profile = Profile::new("chunks", ["r0", "r1"], PoolClass::LowLatency)
            .unwrap()
            .with_backend("native")
            .unwrap()
            .with_config("ma=2")
            .unwrap();
        let auth: http::uri::Authority = "127.0.0.1:443".parse().unwrap();
        let crc = Checksum::Crc64Nvme(0xdead_beef_cafe_babe);

        let path = build_fetch_path(profile.kind(), "k1").unwrap();
        let ok_req = build_fetch_request(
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
        assert_eq!(ok_req.uri().path(), "/fetch/chunks/k1");
        assert_eq!(ok_req.headers()["range"], "bytes=0-9");
        assert_eq!(ok_req.headers()["c0-backend"], "native");
        assert_eq!(ok_req.headers()["c0-config"], "ma=2");
        assert_eq!(ok_req.headers()["c0-object-size"], "10");
        assert_eq!(
            ok_req.headers()["c0-checksum"],
            "crc64nvme:deadbeefcafebabe"
        );
        assert_eq!(ok_req.headers()["c0-exact"], "true");

        let oversized = build_fetch_request(
            &auth,
            &path,
            &profile,
            &(0..10),
            FetchHints {
                object_size: Some(PAGE_SIZE + 1),
                checksum: Some(crc),
                exact: false,
            },
        );
        assert!(!oversized.headers().contains_key("c0-checksum"));
    }

    proptest! {
        #[test]
        fn select_endpoint_matches_sorted_reference_across_tiers_priorities_and_exclusions(
            states in collection::vec(0u8..6, 0..=8),
            key in "[a-z0-9-]{1,16}",
            excl_idx in 0usize..10,
            high_priority in proptest::arbitrary::any::<bool>(),
            cap_network in proptest::arbitrary::any::<bool>(),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            rt.block_on(async {
                let bounds = LoadBounds {
                    network_bps: cap_network.then_some(100.0),
                    normal_response_memory_utilization: 0.80,
                    high_response_memory_utilization: 0.95,
                    stats_freshness: Duration::from_secs(10),
                    stats_poll_interval: Duration::from_secs(5),
                };
                let tp = EndpointThroughputs::new(bounds);
                let endpoints: Endpoints = (0..states.len())
                    .map(|i| Endpoint::new(format!("10.0.0.{}:443", i + 1)).unwrap())
                    .collect();
                let t0 = Instant::now();
                for (ep, &state) in endpoints.iter().zip(&states) {
                    let sample = match state {
                        0 => continue,
                        1 => Some(Stats::default()),
                        2 => Some(Stats {
                            response_memory_utilization: ResponseMemoryUtilization {
                                normal: 0.85,
                                high: 0.50,
                            },
                            ..Stats::default()
                        }),
                        3 => Some(Stats {
                            egress_throughput_10s_bps: 150.0,
                            ..Stats::default()
                        }),
                        4 => None,
                        _ => {
                            tp.update(
                                ep.clone(),
                                t0,
                                Some(Stats {
                                    egress_throughput_10s_bps: 200.0,
                                    ..Stats::default()
                                }),
                            );
                            continue;
                        }
                    };
                    tp.update(ep.clone(), t0 + Duration::from_secs(12), sample);
                }
                advance(Duration::from_secs(12)).await;

                let excl = endpoints.iter().nth(excl_idx);
                let ranked = endpoints.rendezvous_hash_sorted(&key);
                let expected = ranked
                    .iter()
                    .filter(|ep| excl != Some(*ep))
                    .min_by_key(|ep| tp.endpoint_tier(ep, high_priority))
                    .cloned();
                prop_assert_eq!(tp.select_endpoint(&endpoints, &key, excl, high_priority), expected);
                Ok(())
            })?;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn endpoint_throughputs_enforces_timestamp_monotonicity_and_freshness_expiry() {
        let ep: Endpoint = "10.0.0.1:443".parse().unwrap();
        let tp = EndpointThroughputs::new(LoadBounds {
            stats_freshness: Duration::from_secs(10),
            ..LoadBounds::default()
        });
        let t0 = Instant::now();
        advance(Duration::from_secs(2)).await;
        let t1 = Instant::now();
        tp.update(
            ep.clone(),
            t1,
            Some(Stats {
                egress_throughput_10s_bps: 1e12,
                ..Stats::default()
            }),
        );
        tp.update(ep.clone(), t0, None);
        assert_eq!(tp.endpoint_tier(&ep, false), 0);

        tp.update(ep.clone(), t1, None);
        assert_eq!(tp.endpoint_tier(&ep, false), 2);
        advance(Duration::from_secs(11)).await;
        assert_eq!(tp.endpoint_tier(&ep, false), 0);
    }

    #[tokio::test]
    async fn tls_modes_enforce_verification_custom_ca_alpn_and_ipv6() {
        let payload = Bytes::from_static(b"tls-verified");
        let srv = spawn_h2_on("[::1]:0", {
            let payload = payload.clone();
            move |_| {
                let payload = payload.clone();
                async move { full_resp(StatusCode::PARTIAL_CONTENT, payload) }
            }
        })
        .await;
        assert!(srv.endpoint.as_str().starts_with("[::1]:"));
        let profile = Profile::new("tls", ["r0"], PoolClass::LowLatency).unwrap();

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
    async fn client_sheds_overloaded_endpoint_and_skips_conclusive_retries() {
        let payload = Bytes::from(vec![b'z'; 4096]);
        let expected_hash = xxh3_64(&payload);
        let spawn_endpoint = |stats: Stats| {
            let (hits, payload) = (Arc::new(AtomicUsize::new(0)), payload.clone());
            async move {
                let srv = spawn_h2({
                    let hits = Arc::clone(&hits);
                    move |req| {
                        let (hits, payload) = (Arc::clone(&hits), payload.clone());
                        async move {
                            if req.uri().path() == "/stats" {
                                return full_resp(
                                    StatusCode::OK,
                                    serde_json::to_vec(&stats).unwrap(),
                                );
                            }
                            hits.fetch_add(1, Ordering::Relaxed);
                            match req.uri().path() {
                                "/fetch/test/notfound" => full_resp(StatusCode::NOT_FOUND, ""),
                                "/fetch/test/conflict" => full_resp(StatusCode::CONFLICT, ""),
                                _ => full_resp(StatusCode::PARTIAL_CONTENT, payload),
                            }
                        }
                    }
                })
                .await;
                (srv, hits)
            }
        };

        let normal_saturated = Stats {
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 0.90,
                high: 0.50,
            },
            ..Stats::default()
        };
        let (srv_a, hits_a) = spawn_endpoint(normal_saturated).await;
        let (srv_b, hits_b) = spawn_endpoint(Stats::default()).await;
        let profile = Profile::new("test", ["r0"], PoolClass::LowLatency).unwrap();
        assert!(!profile.is_high_priority());
        let high_profile = profile.clone().with_high_priority(true);
        assert!(high_profile.is_high_priority());
        let client = test_client([srv_a.endpoint.clone(), srv_b.endpoint.clone()]);
        let hints = FetchHints::default();
        let len = payload.len() as u64;

        for ep in [&srv_a.endpoint, &srv_b.endpoint] {
            client.poll_stats(ep, Duration::from_secs(2)).await.unwrap();
        }
        // Default LowLatency profile (high_priority = false) sheds on normal memory saturation.
        for i in 0..6 {
            let got = client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    &format!("key-{i}"),
                    0..len,
                    expected_hash,
                    hints,
                )
                .await
                .unwrap();
            assert_eq!(got, payload);
        }
        assert_eq!(hits_a.load(Ordering::Relaxed), 0);
        assert_eq!(hits_b.load(Ordering::Relaxed), 6);
        assert_eq!(
            client.low_latency_clients.ready_slot_count(&srv_b.endpoint),
            1
        );
        assert_eq!(
            client
                .low_latency_clients
                .in_flight_streams(&srv_b.endpoint),
            0
        );

        // High-priority profile checks the high bucket (0.50 < 0.95) and still routes to srv_a.
        let key_a = find_primary_key(&client, &srv_a.endpoint, true);
        assert_eq!(
            client
                .fetch(&high_profile, &key_a, 0..len, hints)
                .await
                .unwrap(),
            payload
        );
        assert_eq!(hits_a.load(Ordering::Relaxed), 1);

        // Conclusive 404/409 do not retry on peer; single-frame digest mismatch fails.
        assert!(matches!(
            client.fetch(&profile, "notfound", 0..16, hints).await,
            Err(ClientError::NotFound)
        ));
        assert!(matches!(
            client.fetch(&profile, "conflict", 0..16, hints).await,
            Err(ClientError::Conflict)
        ));
        assert_eq!(hits_a.load(Ordering::Relaxed), 1);
        assert_eq!(hits_b.load(Ordering::Relaxed), 8);
        assert!(matches!(
            client
                .fetch_verified::<_, Xxh3Digest>(&profile, "bad-digest", 0..len, expected_hash ^ 1, hints)
                .await,
            Err(ClientError::ChecksumMismatch { expected, actual })
                if expected == (expected_hash ^ 1) && actual == expected_hash
        ));
    }

    #[tokio::test]
    async fn client_failover_demotes_dead_endpoint_but_not_503() {
        let payload = Bytes::from_static(b"hello-failover");
        let healthy = spawn_h2({
            let payload = payload.clone();
            move |_| {
                let payload = payload.clone();
                async move { full_resp(StatusCode::PARTIAL_CONTENT, payload) }
            }
        })
        .await;
        let profile = Profile::new("test", ["r0"], PoolClass::LowLatency).unwrap();

        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_ep = Endpoint::try_from(dead_listener.local_addr().unwrap()).unwrap();
        drop(dead_listener);
        let failover = test_client([dead_ep.clone(), healthy.endpoint.clone()]);
        let dead_key = find_primary_key(&failover, &dead_ep, false);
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
        assert_eq!(failover.throughputs.endpoint_tier(&dead_ep, false), 2);

        let srv_503 = spawn_h2(|_| async { full_resp(StatusCode::SERVICE_UNAVAILABLE, "") }).await;
        let c503 = test_client([srv_503.endpoint.clone(), healthy.endpoint.clone()]);
        let key_503 = find_primary_key(&c503, &srv_503.endpoint, false);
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
        assert_eq!(c503.throughputs.endpoint_tier(&srv_503.endpoint, false), 0);
    }

    #[tokio::test]
    async fn body_verification_and_error_edge_cases() {
        let srv = spawn_h2_on("127.0.0.1:0", |req| async move {
            let chunked = |status, chunks: &[&[u8]]| {
                Response::builder()
                    .status(status)
                    .body(ChunkedBody::new(
                        chunks.iter().map(|c| Bytes::copy_from_slice(c)),
                    ))
                    .unwrap()
            };
            match req.uri().path() {
                "/stats" => Response::builder()
                    .status(StatusCode::OK)
                    .body(ChunkedBody::new([
                        Bytes::from(vec![b'x'; MAX_STATS_BODY_BYTES]),
                        Bytes::from_static(b"!"),
                    ]))
                    .unwrap(),
                "/fetch/edge/multiframe" => {
                    chunked(StatusCode::PARTIAL_CONTENT, &[b"hello ", b"world", b"!"])
                }
                "/fetch/edge/long" => chunked(StatusCode::PARTIAL_CONTENT, &[b"abcd", b"efgh"]),
                "/fetch/edge/cl-mismatch" => Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_LENGTH, "100")
                    .body(ChunkedBody::new([Bytes::from_static(b"abcd")]))
                    .unwrap(),
                _ => chunked(StatusCode::NOT_FOUND, &[]),
            }
        })
        .await;

        let profile = Profile::new("edge", ["r0"], PoolClass::Bulk).unwrap();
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
                Err(ClientError::InvalidRequest)
            ));
        }

        let client = test_client([srv.endpoint.clone()]);
        let full = b"hello world!";
        let digest = xxh3_64(full);
        assert_eq!(
            client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "multiframe",
                    0..full.len() as u64,
                    digest,
                    FetchHints::default(),
                )
                .await
                .unwrap()
                .as_ref(),
            full
        );
        assert!(matches!(
            client
                .fetch_verified::<_, Xxh3Digest>(
                    &profile,
                    "multiframe",
                    0..full.len() as u64,
                    digest ^ 1,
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
    async fn eof_clipped_fetch_vs_exact_fetch_verified() {
        let srv = spawn_h2_on("127.0.0.1:0", |req| async move {
            let chunked = |chunks: &[&[u8]]| {
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .body(ChunkedBody::new(
                        chunks.iter().map(|c| Bytes::copy_from_slice(c)),
                    ))
                    .unwrap()
            };
            match req.uri().path() {
                "/fetch/clip/no-cl-multi" => chunked(&[b"ab", b"cd"]),
                "/fetch/clip/no-cl-single" => chunked(&[b"abcd"]),
                "/fetch/clip/with-cl" => Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_LENGTH, "4")
                    .body(ChunkedBody::new([
                        Bytes::from_static(b"ab"),
                        Bytes::from_static(b"cd"),
                    ]))
                    .unwrap(),
                "/fetch/clip/empty" => chunked(&[]),
                "/fetch/clip/cl-zero" => Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_LENGTH, "0")
                    .body(ChunkedBody::new([]))
                    .unwrap(),
                _ => Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(ChunkedBody::new([]))
                    .unwrap(),
            }
        })
        .await;

        let profile = Profile::new("clip", ["r0"], PoolClass::Bulk).unwrap();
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
                            digest,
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
                .fetch(&profile, "no-cl-multi", 2..10, clipped_hints)
                .await
                .unwrap()
                .as_ref(),
            b"abcd"
        );
        assert!(matches!(
            client
                .fetch(&profile, "no-cl-multi", 0..10, clipped_hints)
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
                        expected: 8,
                        actual: 0,
                    })
                ),
                "{key}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stats_poll_round_runs_concurrently_so_hung_endpoints_stay_demoted() {
        let mut listeners = Vec::new();
        let mut endpoints = Vec::new();
        for _ in 0..12 {
            // Bound TCP listeners that never accept/handshake hang until stats timeout.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.push(Endpoint::try_from(listener.local_addr().unwrap()).unwrap());
            listeners.push(listener);
        }
        let client = test_client(endpoints.clone());
        let current = client.current_endpoints();
        let start = Instant::now();
        poll_stats_round(
            &client.throughputs,
            &client.low_latency_clients,
            &current,
            &client.endpoints,
            Duration::from_secs(2),
        )
        .await;
        // 12 hung endpoints at concurrency 8 finish in 2 waves (~4s), well under 20s freshness.
        assert!(
            start.elapsed() <= Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
        for ep in &endpoints {
            assert_eq!(client.throughputs.endpoint_tier(ep, false), 2);
        }
        drop(listeners);
    }
}
