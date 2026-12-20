use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use futures::future::BoxFuture;

use super::ServiceError;
use crate::{
    cache::CacheTier,
    object_store::{
        Backend, DownloadError, DownloadPolicyOverrides, ObjectPiece, PreparedRead, ReadAttempt,
        resolve_replicas,
    },
    types::{Priority, ReplicaList},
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
    pub(super) metrics: OnceLock<prometheus::Registry>,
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
            metrics: OnceLock::new(),
        }
    }

    /// Select which cache storage tiers this backend may use. [`CacheTier::MemoryOnly`] skips
    /// disk lookup on misses and drops evicted entries instead of writing them to disk.
    /// Defaults to [`CacheTier::MemoryAndDisk`].
    ///
    /// `CacheTier` is orthogonal to [`Priority`]: low-latency or short-lived backends (such as
    /// S3 Express) should explicitly set [`CacheTier::MemoryOnly`] to bypass disk completely,
    /// while durable latency-sensitive backends can combine [`Priority::High`] with
    /// [`CacheTier::MemoryAndDisk`]. Backends within the same priority that use different cache
    /// tiers should use distinct object `kind`s, because shared keys coalesce in-flight fetches
    /// and inherit the leader's cache tier.
    #[must_use]
    pub fn with_cache_tier(mut self, tier: CacheTier) -> Self {
        self.cache_tier = tier;
        self
    }

    /// Set the admission and cache-memory priority for this backend.
    /// [`Priority::High`] backends get a statically isolated RAM cache partition alongside
    /// reserved download and response headroom that [`Priority::Normal`] backends cannot claim,
    /// can burst into idle normal admission capacity, and wake ahead of normal waiters.
    /// Defaults to [`Priority::Normal`].
    ///
    /// When both priority classes use [`CacheTier::MemoryAndDisk`], disk ring capacity is shared
    /// while disk read queueing reserves slots for and drains [`Priority::High`] ahead of
    /// [`Priority::Normal`]. If all [`Priority::High`] backends use [`CacheTier::MemoryOnly`],
    /// the high-priority partition holds no disk handle. Because `Normal` and `High` use separate
    /// RAM partitions and singleflight tables, backends with different priorities should use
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

    /// Register metrics under `cachey_backend_<name>_`. Each scrape gathers this registry
    /// once. Clone the handle to register collectors after starting the service.
    pub fn metrics_registry(&self) -> eyre::Result<&prometheus::Registry> {
        if let Some(registry) = self.metrics.get() {
            return Ok(registry);
        }
        self.validate_name()?;
        let registry =
            prometheus::Registry::new_custom(Some(format!("cachey_backend_{}", self.name)), None)?;
        Ok(self.metrics.get_or_init(|| registry))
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
        names: &ReplicaList,
        config: Option<http::HeaderValue>,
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
        names: &ReplicaList,
        config: Option<http::HeaderValue>,
    ) -> Result<Box<dyn PreparedRead>, ServiceError> {
        let replicas = resolve_replicas(&self.backend, names)?;
        let config = config
            .map(|header| {
                let value = header.to_str().map_err(|_| {
                    ServiceError::InvalidConfig("Invalid C0-Config header encoding")
                })?;
                self.backend
                    .parse_config(value)
                    .map_err(ServiceError::InvalidConfig)
            })
            .transpose()?;
        Ok(Box::new(ResolvedRead {
            client: self,
            replicas,
            config,
        }))
    }
}

struct ResolvedRead<B: Backend> {
    client: Arc<Adapter<B>>,
    replicas: Vec<B::Replica>,
    config: Option<B::Config>,
}

impl<B: Backend> PreparedRead for ResolvedRead<B> {
    fn read<'a>(
        &'a self,
        attempt: ReadAttempt<'a>,
    ) -> BoxFuture<'a, Result<ObjectPiece, DownloadError>> {
        let config = self.config.as_ref().unwrap_or(&self.client.default);
        attempt.execute(&self.client.backend, config, &self.replicas)
    }
}
