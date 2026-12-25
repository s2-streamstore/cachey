use std::{sync::Arc, time::Duration};

use futures::future::BoxFuture;

use super::{FetchRequest, ServiceError};
use crate::{
    cache::CacheTier,
    object_store::{
        Backend, DownloadError, DownloadPolicyOverrides, ObjectPiece, PrepareRequest, PreparedRead,
        ReadAttempt, ReplicaLimits, resolve_replicas,
    },
    types::Priority,
};

/// A configured storage client selected by `C0-Backend`. Names must match
/// `[a-z][a-z0-9_]{0,63}`. Requests without a selector use the client named `s3`.
/// Clients of the same type can use different endpoints or credentials.
#[derive(Debug)]
pub struct RegisteredBackend {
    pub(crate) name: String,
    pub(super) backend: Arc<dyn ErasedBackend>,
    pub(super) download_policy: DownloadPolicyOverrides,
    pub(super) cache_tier: CacheTier,
    pub(super) priority: Priority,
}

impl RegisteredBackend {
    pub fn new(name: impl Into<String>, backend: impl Backend) -> Self {
        Self {
            name: name.into(),
            backend: Arc::new(Adapter {
                backend,
                default: Default::default(),
            }),
            download_policy: DownloadPolicyOverrides::default(),
            cache_tier: CacheTier::MemoryAndDisk,
            priority: Priority::Normal,
        }
    }

    /// Select which cache tiers this backend uses. [`CacheTier::MemoryOnly`] skips disk lookup
    /// on misses and drops evicted entries instead of writing them to disk. Defaults to
    /// [`CacheTier::MemoryAndDisk`].
    ///
    /// Orthogonal to [`Priority`]; set [`CacheTier::MemoryOnly`] for low-latency or short-lived
    /// backends. Backends within the same priority using different tiers should use distinct
    /// object `kind`s, because coalesced fetches inherit the leader's tier.
    #[must_use]
    pub fn with_cache_tier(mut self, tier: CacheTier) -> Self {
        self.cache_tier = tier;
        self
    }

    /// Set the cache-memory and admission priority for this backend. [`Priority::High`] gets an
    /// isolated memory partition alongside reserved download and response headroom, can burst
    /// into idle normal admission capacity, and wakes ahead of normal waiters. Defaults to
    /// [`Priority::Normal`].
    ///
    /// Orthogonal to [`CacheTier`]: when both priorities use disk, disk capacity is shared while
    /// read queueing favors [`Priority::High`]. Backends with different priorities should use
    /// distinct object `kind`s.
    #[must_use]
    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    /// Override [`DownloadLimits::replica_timeout`](crate::object_store::DownloadLimits::replica_timeout)
    /// for this backend. Unset overrides inherit [`ServiceConfig::download_limits`](super::ServiceConfig::download_limits),
    /// while admission capacity and throughput remain shared across backends.
    #[must_use]
    pub fn with_replica_timeout(mut self, timeout: Duration) -> Self {
        self.download_policy.replica_timeout = Some(timeout);
        self
    }

    /// Override [`DownloadLimits::download_timeout`](crate::object_store::DownloadLimits::download_timeout)
    /// for this backend. Unset overrides inherit [`ServiceConfig::download_limits`](super::ServiceConfig::download_limits),
    /// while admission capacity and throughput remain shared across backends.
    #[must_use]
    pub fn with_download_timeout(mut self, timeout: Duration) -> Self {
        self.download_policy.download_timeout = Some(timeout);
        self
    }

    /// Override [`DownloadLimits::hedge_budget_percent`](crate::object_store::DownloadLimits::hedge_budget_percent)
    /// for this backend. Unset overrides inherit [`ServiceConfig::download_limits`](super::ServiceConfig::download_limits),
    /// while active hedge caps and retry credits remain shared across backends.
    #[must_use]
    pub fn with_hedge_budget_percent(mut self, percent: u8) -> Self {
        self.download_policy.hedge_budget_percent = Some(percent);
        self
    }

    /// Set the minimum latency margin a non-preferred replica (after the first) must beat the
    /// preferred replica by before Cachey shifts primary routing or admission spillover away from
    /// the preferred replica.
    ///
    /// Non-preferred replicas are evaluated with a locality penalty of
    /// `max(latency / 2, margin)`. Defaults to
    /// [`DEFAULT_REPLICA_LOCALITY_MARGIN`](crate::object_store::DEFAULT_REPLICA_LOCALITY_MARGIN)
    /// (5 ms), which preserves pure 1.5× routing above 10 ms while preventing minor jitter on
    /// low-latency stores from drifting reads cross-AZ. Raise the margin for stricter locality or
    /// set [`Duration::ZERO`] for pure 1.5× relative preference; errors, overload, infeasibility,
    /// deadline rescues, and sustained local saturation still fail over promptly.
    #[must_use]
    pub fn with_replica_locality_margin(mut self, margin: Duration) -> Self {
        self.download_policy.replica_locality_margin = Some(margin);
        self
    }

    /// Set optional per-replica concurrency and byte admission limits for this backend.
    ///
    /// Copies wait for per-replica capacity before replica deadlines, latency observation, and
    /// hedging start. When a replica is at capacity, Cachey steers new copies to healthy feasible
    /// peers with headroom.
    #[must_use]
    pub fn with_replica_limits(mut self, limits: ReplicaLimits) -> Self {
        self.download_policy.replica_limits = Some(limits);
        self
    }

    pub(super) fn validate_name(&self) -> eyre::Result<()> {
        let name = &self.name;
        let mut bytes = name.bytes();
        eyre::ensure!(
            name.len() <= 64
                && bytes.next().is_some_and(|b| b.is_ascii_lowercase())
                && bytes.all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_')),
            "Invalid backend name {name:?}, expected [a-z][a-z0-9_]{{0,63}}"
        );
        Ok(())
    }
}

pub(super) trait ErasedBackend: std::fmt::Debug + Send + Sync {
    fn prepare(
        self: Arc<Self>,
        request: &mut FetchRequest,
    ) -> Result<Box<dyn PreparedRead>, ServiceError>;
}

struct Adapter<B: Backend> {
    backend: B,
    default: B::Config,
}

impl<B: Backend> std::fmt::Debug for Adapter<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.backend.fmt(f)
    }
}

impl<B: Backend> ErasedBackend for Adapter<B> {
    fn prepare(
        self: Arc<Self>,
        request: &mut FetchRequest,
    ) -> Result<Box<dyn PreparedRead>, ServiceError> {
        let replicas = resolve_replicas(&self.backend, &request.replicas)?;
        let config = request
            .config
            .take()
            .map(|header| {
                let value = header.to_str().map_err(|_| {
                    ServiceError::InvalidConfig("Invalid C0-Config header encoding")
                })?;
                self.backend
                    .parse_config(value)
                    .map_err(ServiceError::InvalidConfig)
            })
            .transpose()?;
        let prepared = self
            .backend
            .prepare_request(PrepareRequest {
                object: &request.object,
                byterange: &request.byterange,
                object_size: request.object_size,
                checksum: request.checksum,
                exact: request.exact,
                config: config.as_ref().unwrap_or(&self.default),
            })
            .map_err(ServiceError::InvalidRequest)?;
        Ok(Box::new(ResolvedRead {
            client: self,
            replicas,
            config,
            prepared,
        }))
    }
}

struct ResolvedRead<B: Backend> {
    client: Arc<Adapter<B>>,
    replicas: Vec<B::Replica>,
    config: Option<B::Config>,
    prepared: B::Request,
}

impl<B: Backend> PreparedRead for ResolvedRead<B> {
    fn read<'a>(
        &'a self,
        attempt: ReadAttempt<'a>,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>> {
        let config = self.config.as_ref().unwrap_or(&self.client.default);
        attempt.execute(&self.client.backend, config, &self.replicas, &self.prepared)
    }
}
