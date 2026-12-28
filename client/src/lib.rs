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
#[cfg(test)]
mod test_util;
mod transport;

use std::{borrow::Cow, fmt, ops::Range, pin::Pin, sync::Arc, time::Duration};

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
use dashmap::DashMap;
use http::{
    HeaderMap, HeaderValue, Method, StatusCode, Version,
    header::{CONTENT_RANGE, RANGE},
    uri::{Authority, Parts as UriParts, PathAndQuery, Scheme},
};
use http_body::Body as _;
use rand::RngExt as _;
use smallvec::SmallVec;
use smol_str::SmolStrBuilder;
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tokio_util::task::AbortOnDropHandle;

use self::{
    endpoints::rendezvous_hash,
    metrics::ProfileMetrics,
    pool::{ClientPool, RequestMode, with_deadline},
    transport::{EmptyBody, build_connector},
};
pub use self::{
    endpoints::{Endpoint, Endpoints, InvalidEndpoint},
    metrics::{HISTOGRAMS, describe},
    pool::PoolConfig,
    transport::{TlsMode, TransportError},
};

const MAX_STATS_BODY_BYTES: usize = 64 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 1024;
const MAX_PROFILE_REPLICAS: usize = 64;
const ERROR_BODY_TIMEOUT: Duration = Duration::from_millis(250);
const DEFAULT_IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(90);

/// Normalized load ratio (`actual / target`) at which gradual weighted rendezvous shedding begins.
/// At `0.80`, `High` (`0.95` default target) starts shedding at `0.76`, above the `0.75` default
/// normal-priority memory partition so normal traffic alone does not churn high-priority keys.
const SOFT_LOAD_RATIO: f64 = 0.80;
/// Power-law exponent controlling weight elasticity (`|d ln w / d ln rho| <= WEIGHT_EXPONENT`)
/// uniformly across both network throughput and response-memory utilization.
const WEIGHT_EXPONENT: f64 = 4.0;
/// Minimum reachable endpoint weight under heavy overload (keeps log-weight finite and allows fast
/// recovery once pressure subsides).
const MIN_WEIGHT: f64 = 0.05;
/// EWMA time constant (seconds) for log-weight damping across `/stats` polls.
const DAMPING_TAU_SECS: f64 = 30.0;
/// Hard ceiling on per-poll EWMA step (`1 / (1 + WEIGHT_EXPONENT)`), ensuring even delayed polls
/// or slow poll intervals stay strictly overdamped.
const MAX_DAMPING_ALPHA: f64 = 1.0 / (1.0 + WEIGHT_EXPONENT);
/// Log-weight snap threshold when recovering toward `0.0` (weight `1.0`, within ~1% of unweighted).
const RECOVERY_SNAP_LOG_EPSILON: f64 = 0.01;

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

/// Soft per-endpoint load targets used for gradual weighted-rendezvous routing based on `/stats`.
///
/// Each reachable endpoint receives a routing weight in `[0.05, 1.0]` derived from its worst
/// normalized load across per-direction network throughput (`max(ingress, egress) / network_bps`)
/// and priority-specific response memory utilization. Below `80%` of a configured target, the
/// target weight stays `1.0`; above `80%`, it tapers via a damped power law so skewed endpoints
/// shed only a deterministic subset of keys to their next rendezvous peer while uniformly loaded
/// endpoints fall back identically to pure rendezvous hashing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadBounds {
    /// Optional soft per-direction 10s network throughput target (`max(ingress, egress)`) per
    /// endpoint in bytes/sec (default: `None`, no throughput target).
    pub network_bps: Option<f64>,
    /// Soft response-memory utilization target for normal-priority profiles (default: `0.80`).
    pub normal_response_memory_utilization: f64,
    /// Soft response-memory utilization target for high-priority profiles (default: `0.95`).
    pub high_response_memory_utilization: f64,
    /// Maximum age of a `/stats` sample before optimistically assuming an endpoint is healthy and
    /// unweighted (default: `20 s`).
    pub stats_freshness: Duration,
    /// Interval between `/stats` polling rounds (default: `5 s`).
    pub stats_poll_interval: Duration,
}

impl Default for LoadBounds {
    fn default() -> Self {
        Self {
            network_bps: None,
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(5),
        }
    }
}

fn sanitize_non_negative(value: f64) -> f64 {
    if value.is_nan() || value <= 0.0 {
        0.0
    } else {
        value
    }
}

fn power_law_log_weight(ratio: f64) -> f64 {
    if ratio <= SOFT_LOAD_RATIO {
        return 0.0;
    }
    let min_log_weight = MIN_WEIGHT.ln();
    if !ratio.is_finite() {
        return min_log_weight;
    }
    (-WEIGHT_EXPONENT * (ratio / SOFT_LOAD_RATIO).ln()).max(min_log_weight)
}

impl LoadBounds {
    fn validate(self, stats_timeout: Duration) -> Result<(), &'static str> {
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
        let now = Instant::now();
        if now.checked_add(self.stats_poll_interval).is_none()
            || now.checked_add(self.stats_freshness).is_none()
        {
            return Err("stats intervals exceed the clock's supported range");
        }
        if self.stats_freshness < self.stats_poll_interval.saturating_add(stats_timeout) {
            return Err("stats_freshness must be at least stats_poll_interval + stats timeout");
        }
        Ok(())
    }

    fn target_log_weight(&self, stats: &Stats, priority: Priority) -> f64 {
        let network_ratio = self.network_bps.map_or(0.0, |limit| {
            let peak_direction = sanitize_non_negative(stats.ingress_throughput_10s_bps)
                .max(sanitize_non_negative(stats.egress_throughput_10s_bps));
            peak_direction / limit
        });

        let (raw_util, target) = match priority {
            Priority::Normal => (
                stats.response_memory_utilization.normal,
                self.normal_response_memory_utilization,
            ),
            Priority::High => (
                stats.response_memory_utilization.high,
                self.high_response_memory_utilization,
            ),
        };
        let memory_ratio = sanitize_non_negative(raw_util).min(1.0) / target;

        power_law_log_weight(network_ratio.max(memory_ratio))
    }

    fn damping_alpha(dt: Duration) -> f64 {
        if dt.is_zero() {
            return 0.0;
        }
        (-(-dt.as_secs_f64() / DAMPING_TAU_SECS).exp_m1()).min(MAX_DAMPING_ALPHA)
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

/// Maps a uniform `u64` hash monotonically into an `Exp(1)` variate in `(0, ~36.74)` using the
/// top 52 bits so both endpoints `2^-53` and `1 - 2^-53` stay exact in IEEE-754 `f64`.
fn exp_unit(hash: u64) -> f64 {
    const SCALE: f64 = 1.0 / ((1u64 << 52) as f64);
    let u = ((hash >> 12) as f64 + 0.5) * SCALE;
    -(-u).ln_1p()
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct LoadSample {
    checked_at: Instant,
    recorded_at: Instant,
    weights: [f64; Priority::COUNT],
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum EndpointRouting {
    Reachable(f64),
    Failed,
}

#[derive(Debug)]
struct EndpointLoadInfo {
    /// Timestamp when the latest `/stats` poll started (or failure was observed), used to prevent
    /// an older slow poll from overwriting a newer observation.
    checked_at: Instant,
    /// Timestamp when the latest status was recorded (at poll completion), used for freshness
    /// expiry so a slow or timed-out poll starts fresh when recorded.
    recorded_at: Instant,
    failed: bool,
    /// Most recent damped weights, preserved across transient failures so an overloaded endpoint
    /// does not snap back toward weight `1.0` after one failed probe or transport error.
    last_sample: Option<LoadSample>,
}

#[derive(Debug, Clone)]
struct EndpointLoadTable {
    entries: Arc<DashMap<Endpoint, EndpointLoadInfo>>,
    bounds: LoadBounds,
}

impl EndpointLoadTable {
    fn new(bounds: LoadBounds) -> Self {
        Self {
            entries: Arc::new(DashMap::new()),
            bounds,
        }
    }

    fn endpoint_routing_at(
        &self,
        endpoint: &Endpoint,
        priority: Priority,
        now: Instant,
    ) -> EndpointRouting {
        let Some(info) = self.entries.get(endpoint) else {
            return EndpointRouting::Reachable(1.0);
        };
        if now.saturating_duration_since(info.recorded_at) > self.bounds.stats_freshness {
            return EndpointRouting::Reachable(1.0);
        }
        if info.failed {
            return EndpointRouting::Failed;
        }
        EndpointRouting::Reachable(
            info.last_sample
                .map_or(1.0, |sample| sample.weights[priority.index()]),
        )
    }

    #[cfg(test)]
    fn endpoint_routing(&self, endpoint: &Endpoint, priority: Priority) -> EndpointRouting {
        self.endpoint_routing_at(endpoint, priority, Instant::now())
    }

    /// Selects the highest-preference endpoint in a single zero-allocation pass over `endpoints`
    /// using damped weighted rendezvous hashing: reachable endpoints strictly beat failed
    /// endpoints and compete by `exp_unit(hash) / weight` (with raw `hash` tie-breaking), reducing
    /// identically to pure unweighted rendezvous hashing whenever all reachable weights are equal.
    fn select_endpoint(
        &self,
        endpoints: &Endpoints,
        kind: &str,
        object: &str,
        excl: Option<&Endpoint>,
        priority: Priority,
    ) -> Option<Endpoint> {
        let now = Instant::now();
        let mut best: Option<(bool, f64, u64, &Endpoint)> = None;
        for endpoint in endpoints.iter() {
            if excl == Some(endpoint) {
                continue;
            }
            let hash = rendezvous_hash(kind, object, endpoint);
            let (failed, score) = match self.endpoint_routing_at(endpoint, priority, now) {
                EndpointRouting::Reachable(weight) => (false, exp_unit(hash) / weight),
                EndpointRouting::Failed => (true, 0.0),
            };
            let better = match best {
                None => true,
                Some((best_failed, best_score, best_hash, _)) => failed
                    .cmp(&best_failed)
                    .then_with(|| score.total_cmp(&best_score))
                    .then_with(|| hash.cmp(&best_hash))
                    .is_lt(),
            };
            if better {
                best = Some((failed, score, hash, endpoint));
            }
        }
        best.map(|(_, _, _, endpoint)| endpoint.clone())
    }

    fn compute_sample(
        &self,
        prev_sample: Option<LoadSample>,
        checked_at: Instant,
        recorded_at: Instant,
        stats: &Stats,
    ) -> LoadSample {
        let (prev_weights, dt) = match prev_sample {
            Some(sample)
                if recorded_at.saturating_duration_since(sample.recorded_at)
                    <= self.bounds.stats_freshness =>
            {
                (
                    sample.weights,
                    checked_at.saturating_duration_since(sample.checked_at),
                )
            }
            _ => ([1.0; Priority::COUNT], self.bounds.stats_poll_interval),
        };
        let alpha = LoadBounds::damping_alpha(dt);
        let min_log_weight = MIN_WEIGHT.ln();
        let mut weights = [1.0; Priority::COUNT];
        for priority in Priority::ALL {
            let idx = priority.index();
            let prev_lw = prev_weights[idx].ln();
            let target = self.bounds.target_log_weight(stats, priority);
            let mut lw = prev_lw + alpha * (target - prev_lw);
            if target == 0.0 && lw > -RECOVERY_SNAP_LOG_EPSILON {
                lw = 0.0;
            }
            lw = lw.clamp(min_log_weight, 0.0);
            weights[idx] = if lw == 0.0 { 1.0 } else { lw.exp() };
        }
        LoadSample {
            checked_at,
            recorded_at,
            weights,
        }
    }

    fn update(
        &self,
        endpoint: Endpoint,
        checked_at: Instant,
        recorded_at: Instant,
        stats: Option<Stats>,
    ) {
        match self.entries.entry(endpoint) {
            dashmap::Entry::Occupied(mut entry) => {
                if entry.get().checked_at <= checked_at {
                    let prev_sample = entry.get().last_sample;
                    let (failed, last_sample) = match stats {
                        Some(stats) => (
                            false,
                            Some(self.compute_sample(prev_sample, checked_at, recorded_at, &stats)),
                        ),
                        None => (true, prev_sample),
                    };
                    entry.insert(EndpointLoadInfo {
                        checked_at,
                        recorded_at,
                        failed,
                        last_sample,
                    });
                }
            }
            dashmap::Entry::Vacant(entry) => {
                let (failed, last_sample) = match stats {
                    Some(stats) => (
                        false,
                        Some(self.compute_sample(None, checked_at, recorded_at, &stats)),
                    ),
                    None => (true, None),
                };
                entry.insert(EndpointLoadInfo {
                    checked_at,
                    recorded_at,
                    failed,
                    last_sample,
                });
            }
        }
    }

    fn mark_failed(&self, endpoint: Endpoint) {
        let now = Instant::now();
        self.update(endpoint, now, now, None);
    }

    fn spawn_monitor(
        &self,
        normal_clients: Arc<ClientPool>,
        high_priority_clients: Arc<ClientPool>,
        stats_timeout: Duration,
        idle_conn_timeout: Duration,
        mut endpoints_rx: watch::Receiver<Arc<Endpoints>>,
    ) -> AbortOnDropHandle<()> {
        let endpoint_loads = self.clone();
        let cadence = self.bounds.stats_poll_interval;
        AbortOnDropHandle::new(tokio::spawn(async move {
            let initial_delay = rand::rng().random_range(Duration::ZERO..cadence);
            let Some(mut next_poll) = Instant::now().checked_add(initial_delay) else {
                return;
            };
            let mut watch_open = true;
            let prune = |endpoints: &Endpoints| {
                endpoint_loads
                    .entries
                    .retain(|endpoint, _info| endpoints.contains(endpoint));
                normal_clients.retain_endpoints(endpoints);
                high_priority_clients.retain_endpoints(endpoints);
            };

            loop {
                tokio::select! {
                    () = tokio::time::sleep_until(next_poll) => {
                        let round_start = Instant::now();
                        let endpoints = endpoints_rx.borrow_and_update().clone();
                        poll_stats_round(
                            &endpoint_loads,
                            &high_priority_clients,
                            &endpoints,
                            &endpoints_rx,
                            stats_timeout,
                        )
                        .await;
                        let current = endpoints_rx.borrow_and_update().clone();
                        prune(&current);
                        normal_clients.evict_idle(idle_conn_timeout);
                        high_priority_clients.evict_idle(idle_conn_timeout);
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
}

async fn poll_stats_round(
    endpoint_loads: &EndpointLoadTable,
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
        let clients = Arc::clone(high_priority_clients);
        let endpoint_loads = endpoint_loads.clone();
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
                endpoint_loads.update(endpoint, checked_at, Instant::now(), stats);
            }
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
    endpoint_loads: EndpointLoadTable,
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

        let connector = build_connector(config.tls)?;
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
        let endpoint_loads = EndpointLoadTable::new(config.load_bounds);

        let monitor = spawn_monitor.then(|| {
            endpoint_loads.spawn_monitor(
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
            endpoint_loads,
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
            self.endpoint_loads.mark_failed(endpoint.clone());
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
        let checked_at = Instant::now();
        let result = self.fetch_stats(endpoint, timeout).await;
        if self.current_endpoints().contains(endpoint) {
            self.endpoint_loads.update(
                endpoint.clone(),
                checked_at,
                Instant::now(),
                result.as_ref().ok().copied(),
            );
        }
        result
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
        let Some(orig_endpoint) = self.endpoint_loads.select_endpoint(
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
                match self.endpoint_loads.select_endpoint(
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
        ClientError::InvalidResponse(format!("malformed Content-Range header: {header:?}"))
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
    if let Some(checksum) = hints.checksum {
        headers.insert(C0_CHECKSUM, checksum.to_header_value());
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
    };
    use http::{Response, StatusCode, uri::Scheme};
    use http_body::{Body, Frame};
    use proptest::{collection, prop_assert_eq, proptest};
    use rstest::rstest;
    use rustls::RootCertStore;
    use rustls_pki_types::pem::PemObject as _;
    use tokio::{
        net::TcpListener,
        time::{Instant, advance},
    };
    use xxhash_rust::xxh3::xxh3_64;

    use super::{
        CacheyClient, ClientConfig, ClientError, ConfigError, Digest, Endpoint, EndpointLoadInfo,
        EndpointLoadTable, EndpointRouting, Endpoints, FetchHints, LoadBounds, LoadSample,
        MAX_DAMPING_ALPHA, MAX_ERROR_BODY_BYTES, MAX_PROFILE_REPLICAS, MAX_STATS_BODY_BYTES,
        MIN_WEIGHT, Profile, StatsError, Timeouts, TlsMode, TransportError, build_fetch_request,
        build_object_and_path, exp_unit, poll_stats_round, rendezvous_hash,
    };
    use crate::test_util::{
        ChunkedBody, Xxh3Digest, find_primary_key, full_resp, partial_resp, spawn_h2, spawn_h2_on,
        spawn_h2c, test_client,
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
    fn fetch_request_forwards_checksum_including_unsized_reads() {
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
        assert_eq!(ok_req.headers()["c0-backend"], "native");
        assert_eq!(ok_req.headers()["c0-config"], "ma=2");
        assert_eq!(ok_req.headers()["c0-object-size"], "10");
        assert_eq!(
            ok_req.headers()["c0-checksum"],
            "crc64nvme:deadbeefcafebabe"
        );
        assert_eq!(ok_req.headers()["c0-exact"], "true");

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

    #[test]
    fn exp_unit_handles_bucket_boundaries_and_extremes() {
        let e0 = exp_unit(0);
        let e_same_bucket = exp_unit(4095);
        let e_next_bucket = exp_unit(4096);
        let e_prev_max = exp_unit(u64::MAX - 4096);
        let e_max = exp_unit(u64::MAX);
        for v in [e0, e_same_bucket, e_next_bucket, e_prev_max, e_max] {
            assert!(v.is_finite() && v > 0.0, "non-positive/non-finite: {v}");
        }
        assert!(e0.total_cmp(&e_same_bucket).is_eq());
        assert!(e_same_bucket < e_next_bucket);
        assert!(e_next_bucket < e_prev_max);
        assert!(e_prev_max < e_max);
    }

    #[test]
    fn weighted_selection_matches_pure_rendezvous_at_equal_non_unit_weights_and_splits_unequal_weights()
     {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            ..LoadBounds::default()
        };
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let ep_c: Endpoint = "10.0.0.3:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone(), ep_c.clone()]
            .into_iter()
            .collect();

        let loads = EndpointLoadTable::new(bounds);
        let now = Instant::now();
        let overloaded = Stats {
            egress_throughput_10s_bps: 150.0,
            ..Stats::default()
        };
        for ep in [&ep_a, &ep_b, &ep_c] {
            loads.update(ep.clone(), now, now, Some(overloaded));
        }
        let EndpointRouting::Reachable(w_eq) = loads.endpoint_routing(&ep_a, Priority::Normal)
        else {
            panic!("expected reachable weight");
        };
        assert!(w_eq < 1.0 && w_eq > MIN_WEIGHT);
        for i in 0..256 {
            let key = format!("eq-{i}");
            let expected = endpoints.rendezvous_hash_sorted("chunks", &key)[0].clone();
            assert_eq!(
                loads
                    .select_endpoint(&endpoints, "chunks", &key, None, Priority::Normal)
                    .unwrap(),
                expected
            );
        }

        // Known unequal weights: ep_a = 0.5, ep_b = 1.0 => ep_a should own ~1/3 of keys.
        let pair: Endpoints = [ep_a.clone(), ep_b.clone()].into_iter().collect();
        let skewed = EndpointLoadTable::new(bounds);
        skewed.entries.insert(
            ep_a.clone(),
            EndpointLoadInfo {
                checked_at: now,
                recorded_at: now,
                failed: false,
                last_sample: Some(LoadSample {
                    checked_at: now,
                    recorded_at: now,
                    weights: [0.5; Priority::COUNT],
                }),
            },
        );
        skewed.entries.insert(
            ep_b.clone(),
            EndpointLoadInfo {
                checked_at: now,
                recorded_at: now,
                failed: false,
                last_sample: Some(LoadSample {
                    checked_at: now,
                    recorded_at: now,
                    weights: [1.0; Priority::COUNT],
                }),
            },
        );
        let owned_a = (0..3000)
            .filter(|i| {
                skewed
                    .select_endpoint(
                        &pair,
                        "chunks",
                        &format!("share-{i}"),
                        None,
                        Priority::Normal,
                    )
                    .as_ref()
                    == Some(&ep_a)
            })
            .count();
        assert!(
            (900..=1100).contains(&owned_a),
            "expected ~1000/3000 keys on weight-0.5 node, got {owned_a}"
        );
    }

    proptest! {
        #[test]
        fn exp_unit_is_monotonic_finite_and_positive(a in proptest::arbitrary::any::<u64>(), b in proptest::arbitrary::any::<u64>()) {
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            let (e_lo, e_hi) = (exp_unit(lo), exp_unit(hi));
            proptest::prop_assert!(e_lo.is_finite() && e_lo > 0.0);
            proptest::prop_assert!(e_hi.is_finite() && e_hi > 0.0);
            proptest::prop_assert!(e_lo <= e_hi);
            if (lo >> 12) < (hi >> 12) {
                proptest::prop_assert!(e_lo < e_hi);
            }
        }

        #[test]
        fn select_endpoint_matches_sorted_reference_and_equal_weight_pure_rendezvous(
            states in collection::vec((0u8..4, 0u16..=220, 0u8..=100, 1u8..=3), 0..=8),
            kind in "[a-z0-9-]{1,12}",
            key in "[a-z0-9-]{1,16}",
            excl_idx in 0usize..10,
            high_priority in proptest::arbitrary::any::<bool>(),
            cap_network in proptest::arbitrary::any::<bool>(),
        ) {
            let priority = if high_priority { Priority::High } else { Priority::Normal };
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
                let loads = EndpointLoadTable::new(bounds);
                let endpoints: Endpoints = (0..states.len())
                    .map(|i| Endpoint::new(format!("10.0.0.{}:443", i + 1)).unwrap())
                    .collect();
                let t0 = Instant::now();
                let t1 = t0 + Duration::from_secs(12);
                for (ep, &(mode, bps, mem_pct, polls)) in endpoints.iter().zip(&states) {
                    match mode {
                        0 => {}
                        1 => {
                            loads.update(
                                ep.clone(),
                                t0,
                                t0,
                                Some(Stats {
                                    egress_throughput_10s_bps: 200.0,
                                    ..Stats::default()
                                }),
                            );
                        }
                        2 => loads.update(ep.clone(), t1, t1, None),
                        _ => {
                            let sample = Stats {
                                ingress_throughput_10s_bps: f64::from(bps),
                                egress_throughput_10s_bps: f64::from(bps / 2),
                                response_memory_utilization: ResponseMemoryUtilization {
                                    normal: f64::from(mem_pct) / 100.0,
                                    high: f64::from(mem_pct) / 100.0,
                                },
                            };
                            for p in 0..polls {
                                let ts = t1 + Duration::from_secs(u64::from(p) * 2);
                                loads.update(ep.clone(), ts, ts, Some(sample));
                            }
                        }
                    }
                }
                advance(Duration::from_secs(16)).await;

                let excl = endpoints.iter().nth(excl_idx);
                let expected = endpoints
                    .iter()
                    .filter(|ep| excl != Some(*ep))
                    .min_by(|a, b| {
                        let key_of = |ep: &Endpoint| {
                            let hash = rendezvous_hash(&kind, &key, ep);
                            let u = ((hash >> 12) as f64 + 0.5) / ((1u64 << 52) as f64);
                            let score_unit = -(1.0 - u).ln();
                            match loads.endpoint_routing(ep, priority) {
                                EndpointRouting::Reachable(weight) => {
                                    (0u8, score_unit / weight, hash)
                                }
                                EndpointRouting::Failed => (1u8, 0.0, hash),
                            }
                        };
                        let (ta, sa, ha) = key_of(a);
                        let (tb, sb, hb) = key_of(b);
                        ta.cmp(&tb)
                            .then_with(|| sa.total_cmp(&sb))
                            .then_with(|| ha.cmp(&hb))
                    })
                    .cloned();
                let selected = loads.select_endpoint(&endpoints, &kind, &key, excl, priority);
                prop_assert_eq!(&selected, &expected);

                let active_routings: Vec<EndpointRouting> = endpoints
                    .iter()
                    .filter(|ep| excl != Some(*ep))
                    .map(|ep| loads.endpoint_routing(ep, priority))
                    .collect();
                if let Some(&first) = active_routings.first()
                    && active_routings.iter().all(|&r| r == first)
                {
                    let pure = endpoints
                        .rendezvous_hash_sorted(&kind, &key)
                        .into_iter()
                        .find(|ep| excl != Some(ep));
                    prop_assert_eq!(selected, pure);
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn endpoint_load_table_enforces_monotonicity_failure_history_alpha_cap_and_expiry() {
        let ep: Endpoint = "10.0.0.1:443".parse().unwrap();
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(5),
            ..LoadBounds::default()
        };
        let loads = EndpointLoadTable::new(bounds);
        let saturated = Stats {
            egress_throughput_10s_bps: 500.0,
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 1.0,
                high: 1.0,
            },
            ..Stats::default()
        };

        // Drive both priorities down to a low damped weight.
        for step in 0..10 {
            if step > 0 {
                advance(bounds.stats_poll_interval).await;
            }
            let now = Instant::now();
            loads.update(ep.clone(), now, now, Some(saturated));
        }
        let prev_normal = match loads.endpoint_routing(&ep, Priority::Normal) {
            EndpointRouting::Reachable(w) => w,
            EndpointRouting::Failed => panic!("expected reachable"),
        };
        let prev_high = match loads.endpoint_routing(&ep, Priority::High) {
            EndpointRouting::Reachable(w) => w,
            EndpointRouting::Failed => panic!("expected reachable"),
        };
        assert!(prev_normal < 0.25 && prev_high < 0.25);

        // Transient failure via poll None (and mark_failed) must reject older outstanding polls
        // and preserve load history so an overloaded recovery does not snap back toward 1.0.
        let older_poll_start = Instant::now();
        advance(Duration::from_secs(3)).await;
        loads.mark_failed(ep.clone());
        assert_eq!(
            loads.endpoint_routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );
        loads.update(
            ep.clone(),
            older_poll_start,
            Instant::now(),
            Some(Stats::default()),
        );
        assert_eq!(
            loads.endpoint_routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );

        advance(Duration::from_secs(2)).await;
        let recovered_at = Instant::now();
        loads.update(ep.clone(), recovered_at, recovered_at, Some(saturated));
        for (priority, prev) in [(Priority::Normal, prev_normal), (Priority::High, prev_high)] {
            let EndpointRouting::Reachable(w) = loads.endpoint_routing(&ep, priority) else {
                panic!("expected reachable after recovery");
            };
            assert!(
                w <= prev + 1e-9,
                "{priority:?}: weight jumped from {prev} to {w} after transient failure"
            );
        }

        // A delayed poll just before stats_freshness expiry must still obey MAX_DAMPING_ALPHA.
        let EndpointRouting::Reachable(before_delayed) =
            loads.endpoint_routing(&ep, Priority::Normal)
        else {
            panic!("expected reachable");
        };
        advance(Duration::from_secs(19)).await;
        let delayed_at = Instant::now();
        loads.update(ep.clone(), delayed_at, delayed_at, Some(Stats::default()));
        let EndpointRouting::Reachable(after_delayed) =
            loads.endpoint_routing(&ep, Priority::Normal)
        else {
            panic!("expected reachable");
        };
        let expected_after_delayed = (before_delayed.ln() * (1.0 - MAX_DAMPING_ALPHA)).exp();
        assert!(
            (after_delayed - expected_after_delayed).abs() < 1e-9,
            "delayed poll stepped to {after_delayed}, expected {expected_after_delayed}"
        );

        // Expiry past stats_freshness discards stale overload history so a fresh healthy poll
        // immediately returns weight 1.0, and a stale Failed entry reverts to Reachable(1.0).
        advance(Duration::from_secs(21)).await;
        let fresh_at = Instant::now();
        loads.update(ep.clone(), fresh_at, fresh_at, Some(Stats::default()));
        assert_eq!(
            loads.endpoint_routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
        loads.mark_failed(ep.clone());
        assert_eq!(
            loads.endpoint_routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );
        advance(Duration::from_secs(21)).await;
        assert_eq!(
            loads.endpoint_routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[rstest]
    #[case::per_direction_below_soft(60.0, 60.0, 0.0, Priority::Normal, 0.95, 1.0)]
    #[case::normal_full_partition_does_not_shed_high(0.0, 0.0, 0.75, Priority::High, 0.95, 1.0)]
    #[case::ingress_at_target(100.0, 10.0, 0.0, Priority::Normal, 0.95, 0.80_f64.powi(4))]
    #[case::egress_at_target(10.0, 100.0, 0.0, Priority::Normal, 0.95, 0.80_f64.powi(4))]
    #[case::high_uses_high_memory_target(0.0, 0.0, 0.95, Priority::High, 0.95, 0.80_f64.powi(4))]
    #[case::worst_of_network_and_memory_not_sum(
        100.0,
        0.0,
        0.80,
        Priority::Normal,
        0.95,
        0.80_f64.powi(4)
    )]
    #[case::memory_full_normal(0.0, 0.0, 1.0, Priority::Normal, 0.95, (0.80_f64 * 0.80).powi(4))]
    #[case::memory_full_high(0.0, 0.0, 1.0, Priority::High, 0.95, (0.80_f64 * 0.95).powi(4))]
    #[case::memory_full_unit_cap_continuous(0.0, 0.0, 1.0, Priority::High, 1.0, 0.80_f64.powi(4))]
    #[case::nan_and_negative_sanitized(f64::NAN, -50.0, f64::NAN, Priority::Normal, 0.95, 1.0)]
    #[case::infinite_throughput_clamps(0.0, f64::INFINITY, 0.0, Priority::Normal, 0.95, MIN_WEIGHT)]
    fn target_weight_handles_per_direction_bounds_memory_and_non_finite_stats(
        #[case] ingress: f64,
        #[case] egress: f64,
        #[case] mem_util: f64,
        #[case] priority: Priority,
        #[case] high_cap: f64,
        #[case] expected_weight: f64,
    ) {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: high_cap,
            ..LoadBounds::default()
        };
        let stats = Stats {
            ingress_throughput_10s_bps: ingress,
            egress_throughput_10s_bps: egress,
            response_memory_utilization: ResponseMemoryUtilization {
                normal: mem_util,
                high: mem_util,
            },
        };
        let actual = bounds.target_log_weight(&stats, priority).exp();
        assert!(
            (actual - expected_weight).abs() < 1e-9,
            "expected {expected_weight}, got {actual}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn weighted_routing_sheds_unidirectionally_nests_spills_and_recovers_to_pure_rendezvous()
    {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            ..LoadBounds::default()
        };
        let loads = EndpointLoadTable::new(bounds);
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let ep_c: Endpoint = "10.0.0.3:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone(), ep_c.clone()]
            .into_iter()
            .collect();
        let keys: Vec<String> = (0..300).map(|i| format!("obj-{i}")).collect();
        let pure: Vec<Vec<Endpoint>> = keys
            .iter()
            .map(|k| endpoints.rendezvous_hash_sorted("chunks", k))
            .collect();

        let mut prev_spilled = std::collections::HashSet::new();
        for step in 0..6 {
            if step > 0 {
                advance(bounds.stats_poll_interval).await;
            }
            let now = Instant::now();
            loads.update(
                ep_a.clone(),
                now,
                now,
                Some(Stats {
                    egress_throughput_10s_bps: 150.0,
                    ..Stats::default()
                }),
            );
            loads.update(ep_b.clone(), now, now, Some(Stats::default()));
            loads.update(ep_c.clone(), now, now, Some(Stats::default()));

            let mut spilled = std::collections::HashSet::new();
            for (i, key) in keys.iter().enumerate() {
                let selected = loads
                    .select_endpoint(&endpoints, "chunks", key, None, Priority::Normal)
                    .unwrap();
                if pure[i][0] == ep_a {
                    if selected != ep_a {
                        assert_eq!(selected, pure[i][1]);
                        spilled.insert(i);
                    }
                } else {
                    assert_eq!(selected, pure[i][0]);
                }
            }
            assert!(prev_spilled.is_subset(&spilled));
            prev_spilled = spilled;
        }
        assert!(!prev_spilled.is_empty() && prev_spilled.len() < keys.len() / 2);

        for _ in 0..45 {
            advance(bounds.stats_poll_interval).await;
            let now = Instant::now();
            for ep in [&ep_a, &ep_b, &ep_c] {
                loads.update(ep.clone(), now, now, Some(Stats::default()));
            }
        }
        assert_eq!(
            loads.endpoint_routing(&ep_a, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[rstest]
    #[case::moderate_skew_5s(80.0, 40.0, 5, 75.0, 75.0, 5.0)]
    #[case::moderate_skew_10s(80.0, 40.0, 10, 75.0, 75.0, 5.0)]
    #[case::near_bound_skew_5s(78.0, 70.0, 5, 77.0, 75.0, 3.0)]
    #[case::both_overloaded_5s(95.0, 90.0, 5, 95.0, 95.0, 3.0)]
    #[tokio::test(start_paused = true)]
    async fn damped_weighted_routing_stabilizes_two_node_pool_without_oscillation(
        #[case] demand_a: f64,
        #[case] demand_b: f64,
        #[case] poll_secs: u64,
        #[case] max_allowed_a: f64,
        #[case] max_allowed_b: f64,
        #[case] max_ripple_a: f64,
    ) {
        let bounds = LoadBounds {
            network_bps: Some(75.0),
            stats_poll_interval: Duration::from_secs(poll_secs),
            stats_freshness: Duration::from_secs(poll_secs * 3),
            ..LoadBounds::default()
        };
        let loads = EndpointLoadTable::new(bounds);
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone()].into_iter().collect();

        let keys: Vec<String> = (0..1000).map(|i| format!("skew-{i}")).collect();
        let pure_a: Vec<bool> = keys
            .iter()
            .map(|k| endpoints.rendezvous_hash_sorted("chunks", k)[0] == ep_a)
            .collect();
        let count_a = pure_a.iter().filter(|&&is_a| is_a).count() as f64;
        let count_b = (keys.len() as f64) - count_a;
        let demands: Vec<f64> = pure_a
            .iter()
            .map(|&is_a| {
                if is_a {
                    demand_a / count_a
                } else {
                    demand_b / count_b
                }
            })
            .collect();

        let mut ring_a = [demand_a; 10];
        let mut ring_b = [demand_b; 10];
        let mut history_a = Vec::with_capacity(150);
        let mut history_b = Vec::with_capacity(150);

        for sec in 0..150usize {
            if sec.is_multiple_of(poll_secs as usize) {
                let now = Instant::now();
                for (ep, ring) in [(&ep_a, &ring_a), (&ep_b, &ring_b)] {
                    loads.update(
                        ep.clone(),
                        now,
                        now,
                        Some(Stats {
                            egress_throughput_10s_bps: ring.iter().sum::<f64>() / 10.0,
                            ..Stats::default()
                        }),
                    );
                }
            }

            let mut load_a = 0.0;
            let mut load_b = 0.0;
            for (key, &demand) in keys.iter().zip(&demands) {
                if loads
                    .select_endpoint(&endpoints, "chunks", key, None, Priority::Normal)
                    .as_ref()
                    == Some(&ep_a)
                {
                    load_a += demand;
                } else {
                    load_b += demand;
                }
            }
            ring_a[sec % 10] = load_a;
            ring_b[sec % 10] = load_b;
            history_a.push(load_a);
            history_b.push(load_b);
            advance(Duration::from_secs(1)).await;
        }

        let max_a = history_a[80..].iter().copied().fold(0.0_f64, f64::max);
        let min_a = history_a[80..]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let max_b = history_b[80..].iter().copied().fold(0.0_f64, f64::max);
        assert!(max_a <= max_allowed_a, "max_a={max_a} > {max_allowed_a}");
        assert!(max_b <= max_allowed_b, "max_b={max_b} > {max_allowed_b}");
        assert!(
            max_a - min_a <= max_ripple_a,
            "ripple {} > {max_ripple_a} ({min_a}..{max_a})",
            max_a - min_a
        );
    }

    #[rstest]
    #[case::high_both_near_saturation(Priority::High, 0.98, 0.96, 0.99, 0.01, 2)]
    #[case::high_heavy_skew(Priority::High, 1.50, 0.30, 1.00, 0.02, 5)]
    #[case::normal_asymmetric(Priority::Normal, 0.95, 0.45, 0.78, 0.02, 4)]
    #[case::normal_heavy_skew(Priority::Normal, 1.40, 0.20, 0.90, 0.03, 10)]
    #[tokio::test(start_paused = true)]
    async fn damped_weighted_routing_stabilizes_response_memory_without_oscillation(
        #[case] priority: Priority,
        #[case] demand_a: f64,
        #[case] demand_b: f64,
        #[case] max_allowed_a: f64,
        #[case] max_ripple_a: f64,
        #[case] max_steady_flips_per_poll: usize,
    ) {
        let bounds = LoadBounds::default();
        let loads = EndpointLoadTable::new(bounds);
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone()].into_iter().collect();

        let keys: Vec<String> = (0..1000).map(|i| format!("mem-{i}")).collect();
        let pure_a: Vec<bool> = keys
            .iter()
            .map(|k| endpoints.rendezvous_hash_sorted("chunks", k)[0] == ep_a)
            .collect();
        let count_a = pure_a.iter().filter(|&&is_a| is_a).count() as f64;
        let count_b = (keys.len() as f64) - count_a;
        let demands: Vec<f64> = pure_a
            .iter()
            .map(|&is_a| {
                if is_a {
                    demand_a / count_a
                } else {
                    demand_b / count_b
                }
            })
            .collect();

        let mut load_a = demand_a;
        let mut load_b = demand_b;
        let mut prev_owner = pure_a;
        let mut history_a = Vec::with_capacity(40);
        let mut steady_max_flips = 0usize;

        for poll in 0..40usize {
            let now = Instant::now();
            for (ep, offered) in [(&ep_a, load_a), (&ep_b, load_b)] {
                let util = offered.min(1.0);
                let mem = match priority {
                    Priority::Normal => ResponseMemoryUtilization {
                        normal: util,
                        high: util,
                    },
                    Priority::High => ResponseMemoryUtilization {
                        normal: 0.0,
                        high: util,
                    },
                };
                loads.update(
                    ep.clone(),
                    now,
                    now,
                    Some(Stats {
                        response_memory_utilization: mem,
                        ..Stats::default()
                    }),
                );
            }

            let mut next_a = 0.0;
            let mut next_b = 0.0;
            let mut flips = 0usize;
            for ((key, &demand), owner_a) in keys.iter().zip(&demands).zip(&mut prev_owner) {
                let routed_a = loads
                    .select_endpoint(&endpoints, "chunks", key, None, priority)
                    .as_ref()
                    == Some(&ep_a);
                if routed_a != *owner_a {
                    flips += 1;
                    *owner_a = routed_a;
                }
                if routed_a {
                    next_a += demand;
                } else {
                    next_b += demand;
                }
            }
            load_a = next_a;
            load_b = next_b;
            history_a.push(load_a);
            if poll >= 20 {
                steady_max_flips = steady_max_flips.max(flips);
            }
            advance(bounds.stats_poll_interval).await;
        }

        let max_a = history_a[20..].iter().copied().fold(0.0_f64, f64::max);
        let min_a = history_a[20..]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        assert!(max_a <= max_allowed_a, "max_a={max_a} > {max_allowed_a}");
        assert!(
            max_a - min_a <= max_ripple_a,
            "ripple {} > {max_ripple_a} ({min_a}..{max_a})",
            max_a - min_a
        );
        assert!(
            steady_max_flips <= max_steady_flips_per_poll,
            "steady_max_flips={steady_max_flips} > {max_steady_flips_per_poll}"
        );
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
            client
                .endpoint_loads
                .endpoint_routing(&srv_a.endpoint, Priority::Normal),
            EndpointRouting::Reachable(w) if w < 1.0 && w > MIN_WEIGHT
        ));
        assert_eq!(
            client
                .endpoint_loads
                .endpoint_routing(&srv_a.endpoint, Priority::High),
            EndpointRouting::Reachable(1.0)
        );

        let endpoints = client.current_endpoints();
        let find_key = |want_pure: &Endpoint, want_normal: &Endpoint| {
            (0..2048)
                .map(|i| format!("key-{i}"))
                .find(|key| {
                    endpoints.rendezvous_hash_sorted(profile.kind(), key)[0] == *want_pure
                        && client
                            .endpoint_loads
                            .select_endpoint(
                                &endpoints,
                                profile.kind(),
                                key,
                                None,
                                Priority::Normal,
                            )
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
            failover
                .endpoint_loads
                .endpoint_routing(&dead_ep, Priority::Normal),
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
            c503.endpoint_loads
                .endpoint_routing(&srv_503.endpoint, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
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
                    .endpoint_loads
                    .select_endpoint(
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
                &client.endpoint_loads,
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
            let max_age = client
                .endpoint_loads
                .entries
                .iter()
                .map(|entry| entry.recorded_at.elapsed())
                .max()
                .unwrap();
            assert!(
                max_age + stats_timeout < freshness,
                "oldest failed entry ({max_age:?}) would expire before next wave ({stats_timeout:?} vs {freshness:?})"
            );
            for ep in &hung {
                assert_eq!(
                    client.endpoint_loads.endpoint_routing(ep, Priority::Normal),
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
                &client.endpoint_loads,
                &client.high_priority_clients,
                &current,
                &client.endpoints,
                stats_timeout,
            )
            .await;
            let EndpointRouting::Reachable(weight) = client
                .endpoint_loads
                .endpoint_routing(&healthy.endpoint, Priority::Normal)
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
                    client.endpoint_loads.endpoint_routing(ep, Priority::Normal),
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
}
