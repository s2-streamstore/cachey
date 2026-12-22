use std::{
    future::Future,
    ops::Range,
    path::PathBuf,
    sync::Arc,
    thread::{self, JoinHandle},
    time::Duration,
};

use bytes::Bytes;
use bytesize::ByteSize;
use parking_lot::{Condvar, Mutex};
use prometheus::{
    HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    register_histogram_vec_with_registry, register_int_counter_vec_with_registry,
    register_int_gauge_vec_with_registry, register_int_gauge_with_registry,
};
use tracing::info;

mod disk;
mod memory;
mod singleflight;
mod ttl;

use disk::{DiskCache, DiskMetricsObserver, DiskReadOutcome, DiskReclaimReason, DiskWriteOutcome};
use memory::{Evicted, InsertMeta, MemoryCache};
use singleflight::{FillOrigin, Filled, Singleflight};
pub(crate) use singleflight::{LookupOutcome, SingleflightError};
use ttl::{AbortOnPanic, CacheClock, Ttl, TtlPolicy};

use crate::{
    service::PAGE_SIZE,
    types::{Checksum, ObjectKey, ObjectKind, Priority, ReplicaName},
};

pub const DEFAULT_HIGH_PRIORITY_MEMORY_PERCENT: u8 = 60;
pub const DEFAULT_DISK_CAPACITY_PERCENT: u8 = 80;

const TARGET_SHARD_BYTES: u64 = 512 * 1024 * 1024;
const MAX_SHARDS: usize = 16;
const FIXED_ENTRY_OVERHEAD: usize = 256;

const DISK_IO_LATENCY_BUCKETS: [f64; 14] = [
    0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
    1.0,
];

/// Storage tiers a backend may use within the cache.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CacheTier {
    /// Use memory and the disk cache (when configured).
    #[default]
    MemoryAndDisk,
    /// Keep entries in memory only: misses skip disk lookup and evicted entries are dropped.
    MemoryOnly,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CacheLayout {
    pub(crate) normal: Option<CacheTier>,
    pub(crate) high: Option<CacheTier>,
}

impl CacheLayout {
    pub(crate) fn register(&mut self, priority: Priority, tier: CacheTier) {
        let slot = match priority {
            Priority::Normal => &mut self.normal,
            Priority::High => &mut self.high,
        };
        *slot = match (*slot, tier) {
            (Some(CacheTier::MemoryAndDisk), _) | (_, CacheTier::MemoryAndDisk) => {
                Some(CacheTier::MemoryAndDisk)
            }
            (_, CacheTier::MemoryOnly) => Some(CacheTier::MemoryOnly),
        };
    }

    pub(crate) const fn has_both_priorities(self) -> bool {
        self.normal.is_some() && self.high.is_some()
    }
}

#[derive(Debug, Clone)]
pub struct CacheConfig {
    pub memory_size: ByteSize,
    /// Percentage of cache memory partitioned for [`Priority::High`] backends (1–99); only splits
    /// memory when both priority classes are registered.
    pub high_priority_memory_percent: u8,
    pub disk_cache: Option<DiskCacheConfig>,
    /// Maximum retention time for cached entries from fetch start (`None` disables expiration;
    /// minimum `1s`). Entries expire ahead of this bound on coarse epochs; expired memory entries
    /// and disk keys are cleaned up in the background.
    pub ttl: Option<Duration>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            memory_size: ByteSize::gib(4),
            high_priority_memory_percent: DEFAULT_HIGH_PRIORITY_MEMORY_PERCENT,
            disk_cache: None,
            ttl: None,
        }
    }
}

pub(crate) fn validate_ttl(ttl: Duration) -> eyre::Result<()> {
    TtlPolicy::new(ttl).map(|_| ())
}

impl CacheConfig {
    pub(crate) fn validate(&self) -> eyre::Result<()> {
        eyre::ensure!(
            (1..100).contains(&self.high_priority_memory_percent),
            "high_priority_memory_percent must be between 1 and 99"
        );
        eyre::ensure!(
            self.memory_size.as_u64() >= PAGE_SIZE,
            "cache memory must hold at least one cache page ({PAGE_SIZE} bytes)"
        );
        if let Some(ttl) = self.ttl {
            validate_ttl(ttl)?;
        }
        if let Some(disk_cfg) = &self.disk_cache {
            match disk_cfg.capacity {
                DiskCapacity::Percent(pct) => {
                    eyre::ensure!(
                        (1..100).contains(&pct),
                        "disk capacity percentage ({pct}%) must be between 1 and 99"
                    );
                }
                DiskCapacity::Bytes(size) => {
                    disk::validate_disk_capacity(size.as_u64())?;
                }
            }
            disk::resolve_max_index_entries(
                self.memory_size.as_u64(),
                disk_cfg.index_memory.map(|size| size.as_u64()),
            )?;
        }
        Ok(())
    }

    pub(crate) fn partition_bytes(
        &self,
        has_normal: bool,
        has_high: bool,
    ) -> eyre::Result<(u64, u64)> {
        self.validate()?;
        let total = self.memory_size.as_u64();
        let (normal, high) = match (has_normal, has_high) {
            (true, true) => {
                let high = ((u128::from(total) * u128::from(self.high_priority_memory_percent))
                    / 100) as u64;
                (total - high, high)
            }
            (true, false) => (total, 0),
            (false, true) => (0, total),
            (false, false) => (0, 0),
        };
        if has_normal {
            eyre::ensure!(
                normal >= PAGE_SIZE,
                "normal-priority cache memory ({normal} bytes, after {}% high-priority partition) must hold at least one cache page ({PAGE_SIZE} bytes)",
                self.high_priority_memory_percent,
            );
        }
        if has_high {
            eyre::ensure!(
                high >= PAGE_SIZE,
                "high-priority cache memory ({high} bytes, at {}% partition) must hold at least one cache page ({PAGE_SIZE} bytes)",
                self.high_priority_memory_percent,
            );
        }
        Ok((normal, high))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskCapacity {
    /// Percentage of available filesystem space (1–99).
    Percent(u8),
    /// Fixed capacity in bytes.
    Bytes(ByteSize),
}

impl Default for DiskCapacity {
    fn default() -> Self {
        Self::Percent(DEFAULT_DISK_CAPACITY_PERCENT)
    }
}

impl std::str::FromStr for DiskCapacity {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if let Some(pct) = trimmed.strip_suffix('%') {
            let value = pct
                .trim()
                .parse::<u8>()
                .map_err(|_| format!("Invalid disk capacity percentage: {s}. Expected 1%-99%"))?;
            if !(1..100).contains(&value) {
                return Err(format!(
                    "Invalid disk capacity percentage: {s}. Expected 1%-99%"
                ));
            }
            return Ok(Self::Percent(value));
        }
        trimmed.parse::<ByteSize>().map(Self::Bytes).map_err(|e| {
            format!("Invalid disk capacity: {e}. Use a percentage like '80%' or size like '100GiB'")
        })
    }
}

#[derive(Debug, Clone)]
pub struct DiskCacheConfig {
    pub path: PathBuf,
    pub capacity: DiskCapacity,
    /// Maximum memory for the in-RAM disk cache index, separate from [`CacheConfig::memory_size`].
    /// Defaults to 4% of [`CacheConfig::memory_size`].
    pub index_memory: Option<ByteSize>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct CacheKey {
    pub(crate) kind: ObjectKind,
    pub(crate) object: ObjectKey,
    /// The requested byte range; the entry's data stops early at the object's end.
    pub(crate) range: Range<u64>,
    pub(crate) checksum: Option<Checksum>,
}

impl CacheKey {
    fn estimated_size(&self) -> usize {
        size_of::<Self>() + self.kind.len() + self.object.len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CacheValue {
    pub(crate) replica: ReplicaName,
    pub(crate) mtime: u32,
    pub(crate) data: Bytes,
    pub(crate) object_size: u64,
    pub(crate) cached_at: u32,
}

impl CacheValue {
    fn estimated_size(&self) -> usize {
        size_of::<Self>() + self.replica.len() + self.data.len()
    }
}

pub(crate) trait CacheEntry: Send + Sync + 'static {
    fn cache_value(&self) -> &CacheValue;
    fn from_cache_value(value: CacheValue) -> Self;
}

impl CacheEntry for CacheValue {
    fn cache_value(&self) -> &CacheValue {
        self
    }

    fn from_cache_value(value: CacheValue) -> Self {
        value
    }
}

fn entry_weight(key: &CacheKey, value: &CacheValue) -> u64 {
    ((key.estimated_size() + value.estimated_size() + FIXED_ENTRY_OVERHEAD) as u64).min(PAGE_SIZE)
}

pub(crate) fn hash_key(key: &CacheKey) -> (u64, [u64; 2]) {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(&(key.kind.len() as u16).to_le_bytes());
    hasher.update(key.kind.as_bytes());
    hasher.update(&(key.object.len() as u16).to_le_bytes());
    hasher.update(key.object.as_bytes());
    hasher.update(&key.range.start.to_le_bytes());
    hasher.update(&key.range.end.to_le_bytes());
    match key.checksum {
        None => hasher.update(&[0u8]),
        Some(Checksum::Crc64Nvme(crc)) => {
            hasher.update(&[1u8]);
            hasher.update(&crc.to_le_bytes());
        }
    }
    let h128 = hasher.digest128();
    let lo = h128 as u64;
    let hi = (h128 >> 64) as u64;
    (lo, [lo, hi])
}

#[cfg(test)]
pub(crate) fn hash_key_128(key: &CacheKey) -> [u64; 2] {
    hash_key(key).1
}

struct DiskCollectors {
    used_bytes: IntGauge,
    capacity_bytes: IntGauge,
    entries: IntGauge,
    index_bytes: IntGauge,
    io_bytes: IntCounterVec,
    io_ops: IntCounterVec,
    io_duration: HistogramVec,
    writes: IntCounterVec,
    reads: IntCounterVec,
    reclaims: IntCounterVec,
}

impl DiskCollectors {
    fn register(registry: &Registry) -> prometheus::Result<Self> {
        let gauge = |name, help| register_int_gauge_with_registry!(Opts::new(name, help), registry);
        let counter = |name, help, labels: &[&str]| {
            register_int_counter_vec_with_registry!(Opts::new(name, help), labels, registry)
        };
        let io_duration = register_histogram_vec_with_registry!(
            HistogramOpts::new(
                "cachey_disk_io_duration_seconds",
                "Duration of individual disk cache I/O operations"
            )
            .buckets(DISK_IO_LATENCY_BUCKETS.to_vec()),
            &["op"],
            registry
        )?;
        Ok(Self {
            used_bytes: gauge(
                "cachey_disk_used_bytes",
                "Bytes currently occupied on disk by active cache regions",
            )?,
            capacity_bytes: gauge(
                "cachey_disk_capacity_bytes",
                "Effective capacity of the disk cache in bytes",
            )?,
            entries: gauge(
                "cachey_disk_entries",
                "Number of entries currently indexed in the disk cache",
            )?,
            index_bytes: gauge(
                "cachey_disk_index_bytes",
                "Estimated in-memory size of the disk cache index in bytes",
            )?,
            io_bytes: counter(
                "cachey_disk_io_bytes_total",
                "Total bytes read from or written to the disk cache",
                &["op"],
            )?,
            io_ops: counter(
                "cachey_disk_io_ops_total",
                "Total read and write I/O operations on the disk cache",
                &["op"],
            )?,
            io_duration,
            writes: counter(
                "cachey_disk_writes_total",
                "Disk cache write outcomes for evicted memory entries",
                &["outcome"],
            )?,
            reads: counter(
                "cachey_disk_reads_total",
                "Disk cache lookup outcomes",
                &["outcome"],
            )?,
            reclaims: counter(
                "cachey_disk_reclaims_total",
                "Disk cache regions reclaimed",
                &["reason"],
            )?,
        })
    }
}

impl DiskMetricsObserver for DiskCollectors {
    fn record_io(&self, op: &'static str, bytes: u64, duration: Duration) {
        self.io_bytes.with_label_values(&[op]).inc_by(bytes);
        self.io_ops.with_label_values(&[op]).inc();
        self.io_duration
            .with_label_values(&[op])
            .observe(duration.as_secs_f64());
    }

    fn record_write(&self, outcome: DiskWriteOutcome) {
        self.writes.with_label_values(&[outcome.as_label()]).inc();
    }

    fn record_read(&self, outcome: DiskReadOutcome) {
        self.reads.with_label_values(&[outcome.as_label()]).inc();
    }

    fn record_reclaim(&self, reason: DiskReclaimReason) {
        self.reclaims.with_label_values(&[reason.as_label()]).inc();
    }
}

struct CacheMetrics {
    registry: Registry,
    memory_bytes: IntGaugeVec,
    memory_limit_bytes: IntGaugeVec,
    memory_entries: IntGaugeVec,
    memory_evictions: IntCounterVec,
    disk: Option<Arc<DiskCollectors>>,
}

impl CacheMetrics {
    fn new(with_disk: bool) -> prometheus::Result<Self> {
        let registry = Registry::new();
        let memory_bytes = register_int_gauge_vec_with_registry!(
            Opts::new(
                "cachey_memory_cache_bytes",
                "Current weighted bytes stored in the in-memory cache by priority partition"
            ),
            &["priority"],
            &registry
        )?;
        let memory_limit_bytes = register_int_gauge_vec_with_registry!(
            Opts::new(
                "cachey_memory_cache_limit_bytes",
                "Configured in-memory cache capacity in bytes by priority partition"
            ),
            &["priority"],
            &registry
        )?;
        let memory_entries = register_int_gauge_vec_with_registry!(
            Opts::new(
                "cachey_memory_cache_entries",
                "Current entry count in the in-memory cache by priority partition"
            ),
            &["priority"],
            &registry
        )?;
        let memory_evictions = register_int_counter_vec_with_registry!(
            Opts::new(
                "cachey_memory_cache_evictions_total",
                "Entries evicted from the in-memory cache by priority partition"
            ),
            &["priority"],
            &registry
        )?;
        let disk = if with_disk {
            Some(Arc::new(DiskCollectors::register(&registry)?))
        } else {
            None
        };
        Ok(Self {
            registry,
            memory_bytes,
            memory_limit_bytes,
            memory_entries,
            memory_evictions,
            disk,
        })
    }

    fn record_evictions(&self, priority: Priority, count: u64) {
        if count > 0 {
            self.memory_evictions
                .with_label_values(&[priority.as_label()])
                .inc_by(count);
        }
    }
}

struct Partition<V, E> {
    memory: Arc<MemoryCache<CacheKey, V>>,
    inflight: Singleflight<CacheKey, V, E>,
    disk: Option<Arc<DiskCache>>,
}

impl<V, E> Partition<V, E>
where
    V: CacheEntry,
    E: Clone + Send + Sync + 'static,
{
    fn new(capacity_bytes: u64, disk: Option<Arc<DiskCache>>, ttl: Option<Ttl>) -> Self {
        Self {
            memory: Arc::new(MemoryCache::with_ttl(
                capacity_bytes,
                TARGET_SHARD_BYTES,
                MAX_SHARDS,
                ttl,
            )),
            inflight: Singleflight::new(),
            disk,
        }
    }
}

fn dispatch_evictions<V: CacheEntry>(
    priority: Priority,
    evicted: Vec<Evicted<CacheKey, V>>,
    disk: Option<&DiskCache>,
    metrics: &CacheMetrics,
) {
    if evicted.is_empty() {
        return;
    }
    metrics.record_evictions(priority, evicted.len() as u64);
    let Some(disk) = disk else {
        return;
    };
    for item in evicted {
        if !item.disk_eligible {
            continue;
        }
        disk.enqueue_evicted(
            item.key,
            item.hash128,
            item.value.cache_value().clone(),
            item.epoch,
            item.from_main,
        );
    }
}

struct TtlSweeper {
    stop: Arc<(Mutex<bool>, Condvar)>,
    handle: Option<JoinHandle<()>>,
}

impl TtlSweeper {
    fn spawn<V: CacheEntry>(
        normal: Option<Arc<MemoryCache<CacheKey, V>>>,
        high: Option<Arc<MemoryCache<CacheKey, V>>>,
        disk: Option<Arc<DiskCache>>,
        interval: Duration,
    ) -> eyre::Result<Self> {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let stop_thread = Arc::clone(&stop);
        let handle = thread::Builder::new()
            .name("cachey-ttl-sweep".to_owned())
            .spawn(move || {
                ttl_sweeper_loop(
                    normal.as_deref(),
                    high.as_deref(),
                    disk.as_deref(),
                    interval,
                    &stop_thread,
                );
            })?;
        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }
}

impl Drop for TtlSweeper {
    fn drop(&mut self) {
        let (mu, cvar) = &*self.stop;
        *mu.lock() = true;
        cvar.notify_all();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn ttl_sweeper_loop<V: CacheEntry>(
    normal: Option<&MemoryCache<CacheKey, V>>,
    high: Option<&MemoryCache<CacheKey, V>>,
    disk: Option<&DiskCache>,
    interval: Duration,
    stop: &(Mutex<bool>, Condvar),
) {
    let _abort_on_panic = AbortOnPanic;
    let (mu, cvar) = stop;

    loop {
        // Destroy expired disk keys (O(1)) before scanning memory shards.
        if let Some(disk) = disk {
            disk.purge_expired_keys();
        }
        for memory in [normal, high].into_iter().flatten() {
            memory.purge_expired();
        }

        let mut stopped = mu.lock();
        if *stopped {
            break;
        }
        let _ = cvar.wait_for(&mut stopped, interval);
        if *stopped {
            break;
        }
    }
}

pub(crate) struct Cache<V, E> {
    _sweeper: Option<TtlSweeper>,
    normal: Option<Partition<V, E>>,
    high: Option<Partition<V, E>>,
    disk: Option<Arc<DiskCache>>,
    ttl: Option<Ttl>,
    metrics: Arc<CacheMetrics>,
}

impl<V, E> Cache<V, E>
where
    V: CacheEntry,
    E: Clone + Send + Sync + 'static,
{
    pub(crate) fn new(config: &CacheConfig, layout: CacheLayout) -> eyre::Result<Self> {
        Self::new_with_clock(config, layout, CacheClock::new())
    }

    fn new_with_clock(
        config: &CacheConfig,
        layout: CacheLayout,
        clock: CacheClock,
    ) -> eyre::Result<Self> {
        let (normal_bytes, high_bytes) =
            config.partition_bytes(layout.normal.is_some(), layout.high.is_some())?;
        let ttl = config
            .ttl
            .map(|d| Ok::<_, eyre::Report>(Ttl::new(TtlPolicy::new(d)?, clock)))
            .transpose()?;
        if let Some(ttl) = &ttl {
            let policy = ttl.policy();
            info!(
                ttl_ms = policy.ttl_ms(),
                effective_ttl_ms = policy.effective_ttl_ms(),
                epoch_ms = policy.epoch_ms(),
                sweep_interval_ms = policy.sweep_interval().as_millis() as u64,
                "configured cache TTL"
            );
        }
        let normal_uses_disk = layout.normal == Some(CacheTier::MemoryAndDisk);
        let high_uses_disk = layout.high == Some(CacheTier::MemoryAndDisk);
        let any_uses_disk = normal_uses_disk || high_uses_disk;
        let enable_disk = any_uses_disk && config.disk_cache.is_some();
        let metrics = Arc::new(CacheMetrics::new(enable_disk)?);

        let disk = match (&config.disk_cache, metrics.disk.as_ref()) {
            (Some(disk_cfg), Some(observer)) => {
                let reserve_high_reads = normal_uses_disk && high_uses_disk;
                Some(Arc::new(DiskCache::open(
                    disk_cfg,
                    config.memory_size.as_u64(),
                    reserve_high_reads,
                    ttl.clone(),
                    Arc::clone(observer) as Arc<dyn DiskMetricsObserver>,
                )?))
            }
            (Some(disk_cfg), None) => {
                info!(
                    path = ?disk_cfg.path,
                    "disk cache configured but all backends are memory-only; skipping disk initialization"
                );
                None
            }
            _ => None,
        };

        let normal_disk = normal_uses_disk
            .then(|| disk.as_ref().map(Arc::clone))
            .flatten();
        let high_disk = high_uses_disk
            .then(|| disk.as_ref().map(Arc::clone))
            .flatten();

        let normal = layout
            .normal
            .map(|_| Partition::new(normal_bytes, normal_disk, ttl.clone()));
        let high = layout
            .high
            .map(|_| Partition::new(high_bytes, high_disk, ttl.clone()));

        let sweeper = ttl
            .as_ref()
            .map(|ttl| {
                TtlSweeper::spawn(
                    normal.as_ref().map(|p| Arc::clone(&p.memory)),
                    high.as_ref().map(|p| Arc::clone(&p.memory)),
                    disk.as_ref().map(Arc::clone),
                    ttl.policy().sweep_interval(),
                )
            })
            .transpose()?;

        Ok(Self {
            _sweeper: sweeper,
            normal,
            high,
            disk,
            ttl,
            metrics,
        })
    }

    fn partition_opt(&self, priority: Priority) -> Option<&Partition<V, E>> {
        match priority {
            Priority::Normal => self.normal.as_ref(),
            Priority::High => self.high.as_ref(),
        }
    }

    fn partition(&self, priority: Priority) -> &Partition<V, E> {
        self.partition_opt(priority)
            .expect("priority partition registered")
    }

    pub(crate) fn get_memory(&self, priority: Priority, key: &CacheKey) -> Option<Arc<V>> {
        let (hash64, _) = hash_key(key);
        self.partition(priority).memory.get(key, hash64)
    }

    pub(crate) async fn get_or_fetch<F, Fut>(
        &self,
        priority: Priority,
        tier: CacheTier,
        key: &CacheKey,
        fetch: F,
    ) -> Result<(Arc<V>, LookupOutcome), SingleflightError<E>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        let partition = self.partition(priority);
        let (hash64, hash128) = hash_key(key);
        if let Some(entry) = partition.memory.get(key, hash64) {
            return Ok((entry, LookupOutcome::Memory));
        }

        let memory = Arc::clone(&partition.memory);
        let disk_for_read = (tier == CacheTier::MemoryAndDisk)
            .then(|| partition.disk.as_ref().map(Arc::clone))
            .flatten();
        let disk_for_evict = partition.disk.as_ref().map(Arc::clone);
        let metrics = Arc::clone(&self.metrics);
        let disk_eligible = tier == CacheTier::MemoryAndDisk && partition.disk.is_some();
        let ttl = self.ttl.clone();

        partition
            .inflight
            .get_or_fetch(
                key,
                hash64,
                || partition.memory.get(key, hash64),
                move |fill_key| async move {
                    if let Some(disk) = disk_for_read
                        && let Some(hit) = disk.read(priority, fill_key, hash128).await
                    {
                        return Ok(Filled {
                            value: Arc::new(V::from_cache_value(hit.value)),
                            origin: FillOrigin::Disk,
                            epoch: hit.epoch,
                        });
                    }
                    let epoch = ttl.as_ref().map_or(0, Ttl::current_epoch);
                    let value = fetch().await?;
                    Ok(Filled {
                        value: Arc::new(value),
                        origin: FillOrigin::Backend,
                        epoch,
                    })
                },
                move |key_arc, filled| {
                    let weight = entry_weight(&key_arc, filled.value.cache_value());
                    let evicted = memory.insert(
                        key_arc,
                        Arc::clone(&filled.value),
                        InsertMeta {
                            hash64,
                            hash128,
                            weight,
                            disk_eligible,
                            epoch: filled.epoch,
                        },
                    );
                    dispatch_evictions(priority, evicted, disk_for_evict.as_deref(), &metrics);
                },
            )
            .await
    }

    pub(crate) fn min_usable_ttl(&self) -> Option<Duration> {
        self.ttl.as_ref().map(|ttl| ttl.policy().min_usable_ttl())
    }

    pub(crate) fn metrics_registry(&self) -> Registry {
        self.metrics.registry.clone()
    }

    pub(crate) fn observe_metrics(&self) {
        for priority in Priority::ALL {
            let label = [priority.as_label()];
            let _ = self.metrics.memory_evictions.with_label_values(&label);
            let (bytes, limit_bytes, entries) =
                self.partition_opt(priority).map_or((0, 0, 0), |p| {
                    let s = p.memory.stats();
                    (s.bytes, s.limit_bytes, s.entries)
                });
            self.metrics
                .memory_bytes
                .with_label_values(&label)
                .set(i64::try_from(bytes).unwrap_or(i64::MAX));
            self.metrics
                .memory_limit_bytes
                .with_label_values(&label)
                .set(i64::try_from(limit_bytes).unwrap_or(i64::MAX));
            self.metrics
                .memory_entries
                .with_label_values(&label)
                .set(i64::try_from(entries).unwrap_or(i64::MAX));
        }

        if let (Some(disk_collectors), Some(disk)) =
            (self.metrics.disk.as_ref(), self.disk.as_ref())
        {
            let stats = disk.stats();
            disk_collectors
                .used_bytes
                .set(i64::try_from(stats.used_bytes).unwrap_or(i64::MAX));
            disk_collectors
                .capacity_bytes
                .set(i64::try_from(stats.capacity_bytes).unwrap_or(i64::MAX));
            disk_collectors
                .entries
                .set(i64::try_from(stats.entries).unwrap_or(i64::MAX));
            disk_collectors
                .index_bytes
                .set(i64::try_from(stats.index_bytes).unwrap_or(i64::MAX));
        }
    }

    #[cfg(test)]
    pub(crate) fn insert_memory(
        &self,
        priority: Priority,
        tier: CacheTier,
        key: CacheKey,
        value: V,
    ) {
        let partition = self.partition(priority);
        let (hash64, hash128) = hash_key(&key);
        let weight = entry_weight(&key, value.cache_value());
        let disk_eligible = tier == CacheTier::MemoryAndDisk && partition.disk.is_some();
        let epoch = self.ttl.as_ref().map_or(0, Ttl::current_epoch);
        let evicted = partition.memory.insert(
            key,
            Arc::new(value),
            InsertMeta {
                hash64,
                hash128,
                weight,
                disk_eligible,
                epoch,
            },
        );
        dispatch_evictions(priority, evicted, partition.disk.as_deref(), &self.metrics);
    }

    #[cfg(test)]
    pub(crate) fn evict_all_memory(&self) {
        for priority in Priority::ALL {
            if let Some(partition) = self.partition_opt(priority) {
                let evicted = partition.memory.evict_all();
                dispatch_evictions(priority, evicted, partition.disk.as_deref(), &self.metrics);
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn flush_disk(&self) {
        if let Some(disk) = &self.disk {
            disk.flush().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn purge_expired(&self) {
        if let Some(disk) = &self.disk {
            disk.purge_expired_keys();
        }
        for priority in Priority::ALL {
            if let Some(partition) = self.partition_opt(priority) {
                partition.memory.purge_expired();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    use bytes::Bytes;
    use bytesize::ByteSize;
    use proptest::{arbitrary::any, prop_assert, prop_assert_eq, proptest};
    use rstest::rstest;

    use super::{
        Cache, CacheConfig, CacheKey, CacheLayout, CacheTier, CacheValue, DiskCacheConfig,
        DiskCapacity, LookupOutcome,
        disk::{REGION_SIZE, WRITE_QUEUE_MAX_BYTES},
        hash_key,
        ttl::{CacheClock, TtlPolicy},
    };
    use crate::{
        service::PAGE_SIZE,
        types::{Checksum, ObjectKey, ObjectKind, Priority, ReplicaName},
    };

    fn page_entry(kind: &str, id: u64, fill: u8, len: usize) -> (CacheKey, CacheValue) {
        let key = CacheKey {
            kind: ObjectKind::new(kind).unwrap(),
            object: ObjectKey::new(format!("obj-{id}")).unwrap(),
            range: 0..len as u64,
            checksum: None,
        };
        let value = CacheValue {
            replica: ReplicaName::new("replica-a").unwrap(),
            mtime: 1_700_000_000,
            data: Bytes::from(vec![fill; len]),
            object_size: len as u64,
            cached_at: 1_700_000_000,
        };
        (key, value)
    }

    #[test]
    fn key_hash_separates_kind_and_object_boundaries() {
        let a = CacheKey {
            kind: ObjectKind::new("ab").unwrap(),
            object: ObjectKey::new("c").unwrap(),
            range: 0..10,
            checksum: None,
        };
        let b = CacheKey {
            kind: ObjectKind::new("a").unwrap(),
            object: ObjectKey::new("bc").unwrap(),
            range: 0..10,
            checksum: None,
        };
        assert_ne!(hash_key(&a), hash_key(&b));
    }

    proptest! {
        #[test]
        fn prop_key_hash_separates_checksums(a in any::<Option<u64>>(), b in any::<Option<u64>>()) {
            proptest::prop_assume!(a != b);
            let make = |crc: Option<u64>| CacheKey {
                kind: ObjectKind::new("kind").unwrap(),
                object: ObjectKey::new("object").unwrap(),
                range: 0..10,
                checksum: crc.map(Checksum::Crc64Nvme),
            };
            let (ka, kb) = (make(a), make(b));
            proptest::prop_assert_ne!(&ka, &kb);
            proptest::prop_assert_ne!(hash_key(&ka), hash_key(&kb));
        }

        #[test]
        fn prop_partition_bytes_invariants(
            memory_mib in 0u64..=256,
            extra_bytes in 0u64..1024,
            high_pct in 0u8..=100,
            has_normal in any::<bool>(),
            has_high in any::<bool>(),
        ) {
            let total = ByteSize::mib(memory_mib).as_u64() + extra_bytes;
            let cfg = CacheConfig {
                memory_size: ByteSize::b(total),
                high_priority_memory_percent: high_pct,
                disk_cache: None,
                ttl: None,
            };

            let res = cfg.partition_bytes(has_normal, has_high);
            if !(1..100).contains(&high_pct) || total < PAGE_SIZE {
                prop_assert!(res.is_err());
                return Ok(());
            }

            if !has_normal || !has_high {
                let (normal, high) = res.unwrap();
                prop_assert_eq!(normal, if has_normal { total } else { 0 });
                prop_assert_eq!(high, if has_high { total } else { 0 });
                return Ok(());
            }

            let high_num = u128::from(total) * u128::from(high_pct);
            if let Ok((normal, high)) = res {
                prop_assert_eq!(normal + high, total);
                prop_assert!(normal >= PAGE_SIZE);
                prop_assert!(high >= PAGE_SIZE);
                prop_assert!(u128::from(high) * 100 <= high_num);
                prop_assert!(u128::from(high + 1) * 100 > high_num);

                if high_pct < 99 {
                    let steeper = CacheConfig {
                        high_priority_memory_percent: high_pct + 1,
                        ..cfg
                    };
                    if let Ok((n2, h2)) = steeper.partition_bytes(true, true) {
                        prop_assert!(h2 >= high);
                        prop_assert!(n2 <= normal);
                    }
                }
            } else {
                let normal_too_small = u128::from(total) * u128::from(100 - high_pct)
                    <= u128::from(PAGE_SIZE - 1) * 100;
                let high_too_small = high_num < u128::from(PAGE_SIZE) * 100;
                prop_assert!(normal_too_small || high_too_small);
            }
        }
    }

    #[rstest]
    #[case::normal_disk_high_mem_only(
        Some(CacheTier::MemoryAndDisk),
        Some(CacheTier::MemoryOnly),
        true,
        true,
        false
    )]
    #[case::both_disk(
        Some(CacheTier::MemoryAndDisk),
        Some(CacheTier::MemoryAndDisk),
        true,
        true,
        true
    )]
    #[case::high_only_disk(None, Some(CacheTier::MemoryAndDisk), true, false, true)]
    #[case::all_memory_only_skips_disk(
        Some(CacheTier::MemoryOnly),
        Some(CacheTier::MemoryOnly),
        false,
        false,
        false
    )]
    fn cache_layout_attaches_disk_handles_only_where_configured(
        #[case] normal: Option<CacheTier>,
        #[case] high: Option<CacheTier>,
        #[case] expect_disk: bool,
        #[case] expect_normal_disk: bool,
        #[case] expect_high_disk: bool,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::<CacheValue, &'static str>::new(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: None,
            },
            CacheLayout { normal, high },
        )
        .unwrap();

        assert_eq!(cache.disk.is_some(), expect_disk);
        assert_eq!(
            cache.normal.as_ref().is_some_and(|p| p.disk.is_some()),
            expect_normal_disk
        );
        assert_eq!(
            cache.high.as_ref().is_some_and(|p| p.disk.is_some()),
            expect_high_disk
        );
    }

    #[rstest]
    #[case::normal_memory_and_disk(Priority::Normal, CacheTier::MemoryAndDisk)]
    #[case::normal_memory_only(Priority::Normal, CacheTier::MemoryOnly)]
    #[case::high_memory_and_disk(Priority::High, CacheTier::MemoryAndDisk)]
    #[case::high_memory_only(Priority::High, CacheTier::MemoryOnly)]
    #[tokio::test]
    async fn cache_tier_controls_disk_spill_lookup_and_metrics(
        #[case] priority: Priority,
        #[case] tier: CacheTier,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let mut layout = CacheLayout::default();
        layout.register(priority, CacheTier::MemoryAndDisk);
        let cache = Cache::<CacheValue, &'static str>::new(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: None,
            },
            layout,
        )
        .unwrap();

        let (key, val) = page_entry("tier-test", 1, 0x55, 64 * 1024);
        cache.insert_memory(priority, tier, key.clone(), val.clone());
        cache.evict_all_memory();
        cache.flush_disk().await;

        let calls = Arc::new(AtomicUsize::new(0));
        let (entry, outcome) = cache
            .get_or_fetch(priority, tier, &key, {
                let calls = Arc::clone(&calls);
                let val = val.clone();
                move || async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Ok(val)
                }
            })
            .await
            .unwrap();
        assert_eq!(*entry, val);

        cache.observe_metrics();
        let metrics = prometheus::TextEncoder::new()
            .encode_to_string(&cache.metrics_registry().gather())
            .unwrap();

        match tier {
            CacheTier::MemoryAndDisk => {
                assert_eq!(outcome, LookupOutcome::Disk);
                assert_eq!(calls.load(Ordering::Relaxed), 0);
                assert!(metrics.contains("cachey_disk_entries 1\n"), "{metrics}");
                assert!(metrics.contains("cachey_disk_capacity_bytes "), "{metrics}");

                // Even when resident on disk, MemoryOnly lookup in the same partition bypasses
                // disk.
                cache.evict_all_memory();
                cache.flush_disk().await;
                let (_, mem_only_outcome) = cache
                    .get_or_fetch(priority, CacheTier::MemoryOnly, &key, {
                        let val = val.clone();
                        move || async move { Ok(val) }
                    })
                    .await
                    .unwrap();
                assert_eq!(mem_only_outcome, LookupOutcome::Backend);
            }
            CacheTier::MemoryOnly => {
                assert_eq!(outcome, LookupOutcome::Backend);
                assert_eq!(calls.load(Ordering::Relaxed), 1);
                assert!(metrics.contains("cachey_disk_entries 0\n"), "{metrics}");
            }
        }
    }

    #[tokio::test]
    async fn minimum_page_size_partition_caches_full_page_and_spills_to_disk() {
        let dir = tempfile::tempdir().unwrap();
        // 64 MiB at 25% gives High an exact PAGE_SIZE (16 MiB) partition.
        let cache = Cache::<CacheValue, &'static str>::new(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: None,
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryAndDisk),
                high: Some(CacheTier::MemoryAndDisk),
            },
        )
        .unwrap();

        let (key_a, val_a) = page_entry("interactive", 1, 0xAA, PAGE_SIZE as usize);
        let (key_b, val_b) = page_entry("interactive", 2, 0xBB, PAGE_SIZE as usize);

        let (entry, outcome) = cache
            .get_or_fetch(Priority::High, CacheTier::MemoryAndDisk, &key_a, {
                let val_a = val_a.clone();
                move || async move { Ok(val_a) }
            })
            .await
            .unwrap();
        assert_eq!(outcome, LookupOutcome::Backend);
        assert_eq!(*entry, val_a);
        assert!(cache.get_memory(Priority::High, &key_a).is_some());

        // Inserting a second full page evicts key_a to disk rather than silently dropping it.
        cache.insert_memory(Priority::High, CacheTier::MemoryAndDisk, key_b, val_b);
        cache.flush_disk().await;

        let (from_disk, outcome) = cache
            .get_or_fetch(Priority::High, CacheTier::MemoryAndDisk, &key_a, || async {
                panic!("expected evicted full page to hit disk")
            })
            .await
            .unwrap();
        assert_eq!(outcome, LookupOutcome::Disk);
        assert_eq!(*from_disk, val_a);
    }

    #[tokio::test]
    async fn full_pages_evicted_together_reach_disk_and_promote_back() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::<CacheValue, &'static str>::new(
            &CacheConfig {
                memory_size: ByteSize::gib(1),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: None,
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryAndDisk),
                high: None,
            },
        )
        .unwrap();

        let count = (WRITE_QUEUE_MAX_BYTES / 2) / PAGE_SIZE;
        let pages: Vec<_> = (0..count)
            .map(|id| page_entry("segments", id, id as u8, PAGE_SIZE as usize))
            .collect();

        for (key, value) in &pages {
            cache.insert_memory(
                Priority::Normal,
                CacheTier::MemoryAndDisk,
                key.clone(),
                value.clone(),
            );
        }
        cache.evict_all_memory();
        cache.flush_disk().await;

        for (key, expected) in &pages {
            assert!(cache.get_memory(Priority::Normal, key).is_none());
            let (entry, outcome) = cache
                .get_or_fetch(Priority::Normal, CacheTier::MemoryAndDisk, key, || async {
                    panic!("expected disk hit")
                })
                .await
                .unwrap();
            assert_eq!(outcome, LookupOutcome::Disk);
            assert_eq!(&*entry, expected);
            assert!(cache.get_memory(Priority::Normal, key).is_some());
        }
    }

    #[tokio::test]
    async fn high_and_normal_memory_partitions_are_statically_isolated() {
        let cache = Cache::<CacheValue, &'static str>::new(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: None,
                ttl: None,
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryOnly),
                high: Some(CacheTier::MemoryOnly),
            },
        )
        .unwrap();

        let high_chunks: Vec<_> = (0..10u64)
            .map(|i| page_entry("native", i, i as u8, 1024 * 1024))
            .collect();
        for (k, v) in &high_chunks {
            cache.insert_memory(Priority::High, CacheTier::MemoryOnly, k.clone(), v.clone());
        }

        for i in 0..25u64 {
            let (k, v) = page_entry("segments", i, i as u8, 4 * 1024 * 1024);
            cache.insert_memory(Priority::Normal, CacheTier::MemoryOnly, k, v);
        }

        for (k, expected) in &high_chunks {
            let entry = cache
                .get_memory(Priority::High, k)
                .expect("high chunk must survive normal churn");
            assert_eq!(&*entry, expected);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_mixed_priority_and_cancellations_remain_consistent() {
        let cache = Arc::new(
            Cache::<CacheValue, &'static str>::new(
                &CacheConfig {
                    memory_size: ByteSize::mib(64),
                    high_priority_memory_percent: 25,
                    disk_cache: None,
                    ttl: None,
                },
                CacheLayout {
                    normal: Some(CacheTier::MemoryOnly),
                    high: Some(CacheTier::MemoryOnly),
                },
            )
            .unwrap(),
        );

        let mut tasks = Vec::new();
        for worker in 0..16u64 {
            let cache = Arc::clone(&cache);
            tasks.push(tokio::spawn(async move {
                let (priority, kind) = if worker % 2 == 0 {
                    (Priority::High, "native")
                } else {
                    (Priority::Normal, "segments")
                };
                for iter in 0..32u64 {
                    let id = (worker + iter) % 8;
                    let (key, expected) = page_entry(kind, id, id as u8, 16 * 1024);
                    let fetch_val = expected.clone();
                    let fut = cache.get_or_fetch(
                        priority,
                        CacheTier::MemoryOnly,
                        &key,
                        move || async move {
                            tokio::task::yield_now().await;
                            Ok(fetch_val)
                        },
                    );
                    if iter % 5 == 0 {
                        let mut fut = Box::pin(fut);
                        let _ = futures::poll!(fut.as_mut());
                        drop(fut);
                    } else {
                        let (actual, _) = fut.await.unwrap();
                        assert_eq!(*actual, expected);
                    }
                }
            }));
        }

        for task in tasks {
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn ttl_is_absolute_across_memory_and_disk_promotion() {
        let dir = tempfile::tempdir().unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let ttl = Duration::from_hours(24);
        let policy = TtlPolicy::new(ttl).unwrap();
        let cache = Cache::<CacheValue, &'static str>::new_with_clock(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: Some(ttl),
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryAndDisk),
                high: None,
            },
            clock,
        )
        .unwrap();

        let (key, val_v1) = page_entry("ttl", 1, 0x11, 64 * 1024);
        let (_, val_v2) = page_entry("ttl", 1, 0x22, 64 * 1024);

        let (entry, outcome) = cache
            .get_or_fetch(Priority::Normal, CacheTier::MemoryAndDisk, &key, {
                let val_v1 = val_v1.clone();
                move || async move { Ok(val_v1) }
            })
            .await
            .unwrap();
        assert_eq!(outcome, LookupOutcome::Backend);
        assert_eq!(*entry, val_v1);

        now_ms.store(10 * 3_600_000, Ordering::Release);
        cache.evict_all_memory();
        cache.flush_disk().await;

        now_ms.store(20 * 3_600_000, Ordering::Release);
        let (entry, outcome) = cache
            .get_or_fetch(Priority::Normal, CacheTier::MemoryAndDisk, &key, || async {
                panic!("expected disk hit before 24h")
            })
            .await
            .unwrap();
        assert_eq!(outcome, LookupOutcome::Disk);
        assert_eq!(*entry, val_v1);

        now_ms.store(policy.epoch_expires_at(0) - 1, Ordering::Release);
        assert_eq!(
            cache.get_memory(Priority::Normal, &key).as_deref(),
            Some(&val_v1)
        );

        // Promotion at t=20h must not extend the original epoch 0 expiry.
        now_ms.store(policy.epoch_expires_at(0), Ordering::Release);
        assert!(cache.get_memory(Priority::Normal, &key).is_none());

        let (entry, outcome) = cache
            .get_or_fetch(Priority::Normal, CacheTier::MemoryAndDisk, &key, {
                let val_v2 = val_v2.clone();
                move || async move { Ok(val_v2) }
            })
            .await
            .unwrap();
        assert_eq!(outcome, LookupOutcome::Backend);
        assert_eq!(*entry, val_v2);

        cache.purge_expired();
        assert_eq!(cache.disk.as_ref().expect("disk").active_keys(), 0);
        assert_eq!(
            cache.get_memory(Priority::Normal, &key).as_deref(),
            Some(&val_v2)
        );
    }

    #[tokio::test]
    async fn slow_backend_fetch_past_retirement_is_returned_uncached() {
        let (clock, now_ms) = CacheClock::manual(0);
        let ttl = Duration::from_secs(10);
        let cache = Cache::<CacheValue, &'static str>::new_with_clock(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: None,
                ttl: Some(ttl),
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryOnly),
                high: None,
            },
            clock,
        )
        .unwrap();

        let (key, val_slow) = page_entry("slow", 1, 0x11, 4096);
        let (_, val_fresh) = page_entry("slow", 1, 0x22, 4096);

        let (entry, outcome) = cache
            .get_or_fetch(Priority::Normal, CacheTier::MemoryOnly, &key, {
                let now_ms = Arc::clone(&now_ms);
                let val_slow = val_slow.clone();
                move || async move {
                    now_ms.store(15_000, Ordering::Release);
                    Ok(val_slow)
                }
            })
            .await
            .unwrap();
        assert_eq!((&*entry, outcome), (&val_slow, LookupOutcome::Backend));
        assert!(cache.get_memory(Priority::Normal, &key).is_none());

        let (entry, outcome) = cache
            .get_or_fetch(Priority::Normal, CacheTier::MemoryOnly, &key, {
                let val_fresh = val_fresh.clone();
                move || async move { Ok(val_fresh) }
            })
            .await
            .unwrap();
        assert_eq!((&*entry, outcome), (&val_fresh, LookupOutcome::Backend));
        assert_eq!(
            cache.get_memory(Priority::Normal, &key).as_deref(),
            Some(&val_fresh)
        );
    }

    #[tokio::test]
    async fn ttl_sweeper_purges_idle_memory_and_crypto_shreds_disk() {
        let dir = tempfile::tempdir().unwrap();
        let (clock, now_ms) = CacheClock::manual(0);
        let policy = TtlPolicy::new(Duration::from_secs(1)).unwrap();
        let cache = Cache::<CacheValue, &'static str>::new_with_clock(
            &CacheConfig {
                memory_size: ByteSize::mib(64),
                high_priority_memory_percent: 25,
                disk_cache: Some(DiskCacheConfig {
                    path: dir.path().to_owned(),
                    capacity: DiskCapacity::Bytes(ByteSize::b(3 * REGION_SIZE)),
                    index_memory: None,
                }),
                ttl: Some(Duration::from_secs(1)),
            },
            CacheLayout {
                normal: Some(CacheTier::MemoryAndDisk),
                high: Some(CacheTier::MemoryOnly),
            },
            clock,
        )
        .unwrap();
        cache.flush_disk().await;

        let (k_disk, v_disk) = page_entry("idle-disk", 1, 0xCC, 16 * 1024);
        cache.insert_memory(Priority::Normal, CacheTier::MemoryAndDisk, k_disk, v_disk);
        cache.evict_all_memory();
        cache.flush_disk().await;

        let (k_mem, v_mem) = page_entry("idle-mem", 2, 0xDD, 16 * 1024);
        cache.insert_memory(Priority::High, CacheTier::MemoryOnly, k_mem, v_mem);

        let disk = cache.disk.as_ref().expect("disk configured");
        assert_eq!(disk.active_keys(), 1);
        assert_eq!(disk.stats().entries, 1);
        assert_eq!(cache.partition(Priority::High).memory.stats().entries, 1);

        now_ms.store(policy.epoch_expires_at(0), Ordering::Release);
        let deadline = Instant::now() + Duration::from_secs(5);
        while cache.partition(Priority::High).memory.stats().entries > 0 || disk.active_keys() > 0 {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for background TTL sweeper to purge memory and disk"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(cache.partition(Priority::High).memory.stats().bytes, 0);
    }
}
