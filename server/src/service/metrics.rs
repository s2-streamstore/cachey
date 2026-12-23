use std::{
    sync::{Arc, LazyLock, OnceLock},
    time::Duration,
};

use dashmap::DashMap;
use metrics::{
    Counter, Histogram, SharedString, Unit, counter, describe_counter, describe_gauge,
    describe_histogram, gauge, histogram,
};

use crate::{
    object_store::{
        Hedge, Predictions, QUANTILES, REPORTED_SIZES, ReplicaAdmissionMetrics, ReplicaLimits,
        ReplicaMetrics,
    },
    types::{ObjectKind, Priority, ReplicaName},
};

static SIZE_LABELS: LazyLock<[Arc<str>; 4]> =
    LazyLock::new(|| REPORTED_SIZES.map(|bytes| Arc::from(bytes.to_string())));

static QUANTILE_LABELS: LazyLock<[Arc<str>; 3]> =
    LazyLock::new(|| QUANTILES.map(|quantile| Arc::from(quantile.to_string())));

const PHASE: &str = "request";

/// Median and p99, as indices into [`QUANTILES`].
const REPORTED_QUANTILES: [usize; 2] = [0, 2];

/// 1, 2.5, and 5 per decade, from cache hits under a millisecond to the default 10 s
/// download timeout.
pub(crate) const LATENCY_BUCKETS: [f64; 15] = [
    0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
    10.0,
];

/// Exponential byte buckets starting at 4 KiB (`4 KiB * 4^i` for `i = 0..7`, up to 16 MiB).
pub(crate) const FETCH_REQUEST_BYTE_BUCKETS: [f64; 7] = [
    4_096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
];

pub(crate) const FETCH_REQUEST_ENTRY_BUCKETS: [f64; 3] = [1.0, 2.0, 4.0];

pub(crate) fn describe() {
    describe_replica();
    describe_service();
    #[cfg(feature = "jemalloc")]
    describe_jemalloc();
}

fn describe_replica() {
    describe_gauge!(
        "cachey_replica_error_ratio",
        "Exponentially decayed fraction of completed replica fetches that failed"
    );
    describe_gauge!(
        "cachey_replica_deprioritized",
        "Whether the replica is deprioritized while remaining eligible for fallback"
    );
    describe_gauge!(
        "cachey_replica_consecutive_failures",
        Unit::Count,
        "Number of consecutive failures per replica"
    );
    describe_gauge!(
        "cachey_replica_latency_seconds",
        Unit::Seconds,
        "Latency quantile at a read size in bytes"
    );
    describe_gauge!(
        "cachey_replica_latency_model_bytes",
        Unit::Bytes,
        "Largest size retained by the latency model"
    );
    describe_gauge!(
        "cachey_replica_hedge_delay_seconds",
        Unit::Seconds,
        "Early hedge delay by the phase it fires in, at a read size in bytes"
    );
    describe_counter!(
        "cachey_replica_latency_predictions_total",
        Unit::Count,
        "Latency observations at sizes the model predicted"
    );
    describe_counter!(
        "cachey_replica_latency_predictions_exceeded_total",
        Unit::Count,
        "Latency observations slower than the model's predicted quantile"
    );
    describe_counter!(
        "cachey_hedges_total",
        Unit::Count,
        "Early hedges of successful downloads by primary replica, phase, target, and outcome"
    );
    describe_gauge!(
        "cachey_replica_inflight_requests",
        Unit::Count,
        "Active copies currently reserved against per-replica admission"
    );
    describe_gauge!(
        "cachey_replica_inflight_requests_limit",
        Unit::Count,
        "Configured per-replica limit on concurrent active copies"
    );
    describe_gauge!(
        "cachey_replica_inflight_bytes",
        Unit::Bytes,
        "Bytes (body plus overhead) currently reserved against per-replica admission"
    );
    describe_gauge!(
        "cachey_replica_inflight_limit_bytes",
        Unit::Bytes,
        "Configured per-replica limit in bytes (body plus overhead) for active copies"
    );
    describe_gauge!(
        "cachey_replica_admission_waiting",
        Unit::Count,
        "Copies currently queued waiting for per-replica admission"
    );
}

fn describe_service() {
    describe_counter!("cachey_fetch_requests_total", Unit::Count, "Fetch requests");
    describe_histogram!(
        "cachey_fetch_request_bytes",
        Unit::Bytes,
        "Number of bytes requested"
    );
    describe_histogram!(
        "cachey_fetch_request_entries",
        Unit::Count,
        "Number of cache entries a fetch spans: pages, or one exact range"
    );
    describe_counter!(
        "cachey_entry_requests_total",
        Unit::Count,
        "Cache entry requests: pages, or exact ranges"
    );
    describe_histogram!(
        "cachey_download_latency_seconds",
        Unit::Seconds,
        "Successful download latency of a cache entry, including retries, hedging, and replica fallback"
    );
    describe_gauge!(
        "cachey_throughput_bytes_per_second",
        "Throughput by direction and time window"
    );
    describe_gauge!(
        "cachey_connections",
        Unit::Count,
        "Current number of active connections"
    );
    describe_counter!(
        "cachey_response_memory_waits_total",
        Unit::Count,
        "Number of times a request queued waiting for response memory"
    );
    describe_gauge!(
        "cachey_response_memory_bytes",
        Unit::Bytes,
        "Current body bytes reserved by active HTTP responses"
    );
    describe_gauge!(
        "cachey_response_memory_limit_bytes",
        Unit::Bytes,
        "Effective response memory limit in bytes per priority (do not sum across priorities)"
    );
    describe_gauge!(
        "cachey_response_memory_waiting",
        Unit::Count,
        "Current number of requests waiting for response memory"
    );
    describe_gauge!(
        "cachey_download_memory_bytes",
        Unit::Bytes,
        "Current body bytes reserved by active object-storage downloads"
    );
    describe_gauge!(
        "cachey_download_memory_limit_bytes",
        Unit::Bytes,
        "Effective download memory limit in bytes per priority (do not sum across priorities)"
    );
    describe_histogram!(
        "cachey_first_chunk_latency_seconds",
        Unit::Seconds,
        "Time to first chunk"
    );
}

#[cfg(feature = "jemalloc")]
fn describe_jemalloc() {
    describe_gauge!(
        "cachey_jemalloc_allocated_bytes",
        Unit::Bytes,
        "jemalloc stats.allocated (live bytes requested by the application)"
    );
    describe_gauge!(
        "cachey_jemalloc_active_bytes",
        Unit::Bytes,
        "jemalloc stats.active (bytes in active pages used for allocations)"
    );
    describe_gauge!(
        "cachey_jemalloc_resident_bytes",
        Unit::Bytes,
        "jemalloc stats.resident (resident physical bytes for jemalloc-managed memory)"
    );
    describe_gauge!(
        "cachey_jemalloc_retained_bytes",
        Unit::Bytes,
        "jemalloc stats.retained (bytes retained in virtual memory mappings for reuse; not RSS: use resident/active/allocated for fragmentation/overhead ratios)"
    );
    describe_gauge!(
        "cachey_jemalloc_mapped_bytes",
        Unit::Bytes,
        "jemalloc stats.mapped (virtual memory mapped by jemalloc)"
    );
    describe_gauge!(
        "cachey_jemalloc_metadata_bytes",
        Unit::Bytes,
        "jemalloc stats.metadata (jemalloc internal metadata bytes)"
    );
}

pub(super) struct ReplicaCollectors {
    backend: Arc<str>,
}

impl ReplicaCollectors {
    pub(super) fn new(backend: &str) -> Self {
        Self {
            backend: Arc::from(backend),
        }
    }

    pub(super) fn set_replica_admission_limits(&self, limits: ReplicaLimits) {
        if let Some(max_requests) = limits.max_inflight_requests {
            gauge!(
                "cachey_replica_inflight_requests_limit",
                "backend" => self.backend.clone(),
            )
            .set(f64::from(max_requests));
        }
        if let Some(max_bytes) = limits.max_inflight_bytes {
            gauge!(
                "cachey_replica_inflight_limit_bytes",
                "backend" => self.backend.clone(),
            )
            .set(max_bytes as f64);
        }
    }

    pub(super) fn set_replica_admission(
        &self,
        replica: &ReplicaName,
        metrics: ReplicaAdmissionMetrics,
    ) {
        let replica: Arc<str> = Arc::from(replica.as_ref());
        gauge!(
            "cachey_replica_inflight_requests",
            "backend" => self.backend.clone(),
            "replica" => replica.clone(),
        )
        .set(f64::from(metrics.inflight_requests));
        if let Some(inflight_bytes) = metrics.inflight_bytes {
            gauge!(
                "cachey_replica_inflight_bytes",
                "backend" => self.backend.clone(),
                "replica" => replica.clone(),
            )
            .set(inflight_bytes as f64);
        }
        gauge!(
            "cachey_replica_admission_waiting",
            "backend" => self.backend.clone(),
            "replica" => replica,
        )
        .set(f64::from(metrics.waiting));
    }

    pub(super) fn set_replica_stats(&self, replica: &ReplicaName, metrics: &ReplicaMetrics) {
        let replica_label: Arc<str> = Arc::from(replica.as_ref());
        gauge!(
            "cachey_replica_error_ratio",
            "backend" => self.backend.clone(),
            "replica" => replica_label.clone(),
        )
        .set(metrics.error_rate);
        gauge!(
            "cachey_replica_deprioritized",
            "backend" => self.backend.clone(),
            "replica" => replica_label.clone(),
        )
        .set(f64::from(u8::from(metrics.deprioritized)));
        gauge!(
            "cachey_replica_consecutive_failures",
            "backend" => self.backend.clone(),
            "replica" => replica_label.clone(),
        )
        .set(f64::from(metrics.consecutive_failures));

        let sizes = metrics
            .request
            .as_ref()
            .map_or(&[][..], |estimate| &estimate.sizes);
        for (bytes, bytes_label) in REPORTED_SIZES.iter().zip(&*SIZE_LABELS) {
            let Some(quantiles) = sizes
                .iter()
                .find(|size| size.bytes == *bytes)
                .map(|size| size.quantiles)
            else {
                continue;
            };
            for index in REPORTED_QUANTILES {
                gauge!(
                    "cachey_replica_latency_seconds",
                    "backend" => self.backend.clone(),
                    "replica" => replica_label.clone(),
                    "phase" => PHASE,
                    "bytes" => bytes_label.clone(),
                    "quantile" => QUANTILE_LABELS[index].clone(),
                )
                .set(quantiles[index].as_secs_f64());
            }
        }
        if let Some(estimate) = &metrics.request {
            gauge!(
                "cachey_replica_latency_model_bytes",
                "backend" => self.backend.clone(),
                "replica" => replica_label.clone(),
                "phase" => PHASE,
            )
            .set(estimate.largest_bytes as f64);
            self.count_predictions(&replica_label, estimate.predictions);
        }
        self.set_hedge_delays(&replica_label, metrics);
    }

    fn set_hedge_delays(&self, replica: &Arc<str>, metrics: &ReplicaMetrics) {
        for (phase, delays) in [
            ("first_byte", &metrics.first_byte_hedge_delays),
            ("body", &metrics.body_hedge_delays),
        ] {
            for (bytes_label, delay) in SIZE_LABELS.iter().zip(delays) {
                let Some(delay) = delay else {
                    continue;
                };
                gauge!(
                    "cachey_replica_hedge_delay_seconds",
                    "backend" => self.backend.clone(),
                    "replica" => replica.clone(),
                    "phase" => phase,
                    "bytes" => bytes_label.clone(),
                )
                .set(delay.as_secs_f64());
            }
        }
    }

    fn count_predictions(&self, replica: &Arc<str>, predictions: Predictions) {
        counter!(
            "cachey_replica_latency_predictions_total",
            "backend" => self.backend.clone(),
            "replica" => replica.clone(),
            "phase" => PHASE,
        )
        .absolute(predictions.observations);
        counter!(
            "cachey_replica_latency_predictions_exceeded_total",
            "backend" => self.backend.clone(),
            "replica" => replica.clone(),
            "phase" => PHASE,
            "quantile" => QUANTILE_LABELS[0].clone(),
        )
        .absolute(predictions.above_median);
        counter!(
            "cachey_replica_latency_predictions_exceeded_total",
            "backend" => self.backend.clone(),
            "replica" => replica.clone(),
            "phase" => PHASE,
            "quantile" => QUANTILE_LABELS[2].clone(),
        )
        .absolute(predictions.above_tail);
    }

    pub(super) fn hedge_count(
        &self,
        kind: &ObjectKind,
        primary_replica: &ReplicaName,
        hedge: Hedge,
    ) {
        let [phase, target, outcome] = hedge.labels();
        counter!(
            "cachey_hedges_total",
            "backend" => self.backend.clone(),
            "kind" => kind.to_string(),
            "phase" => phase,
            "target" => target,
            "outcome" => outcome,
            "replica" => primary_replica.to_string(),
        )
        .increment(1);
    }
}

fn method_label(method: &axum::http::Method) -> SharedString {
    match *method {
        axum::http::Method::GET => SharedString::const_str("GET"),
        axum::http::Method::HEAD => SharedString::const_str("HEAD"),
        _ => method.as_str().to_owned().into(),
    }
}

pub fn fetch_request_count(
    kind: &ObjectKind,
    method: &axum::http::Method,
    typ: impl Into<SharedString>,
) {
    counter!(
        "cachey_fetch_requests_total",
        "kind" => kind.to_string(),
        "method" => method_label(method),
        "status" => typ.into(),
    )
    .increment(1);
}

pub fn fetch_request_bytes(kind: &ObjectKind, bytes: u64) {
    histogram!("cachey_fetch_request_bytes", "kind" => kind.to_string()).record(bytes as f64);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryRequestType {
    /// Total cache entry requests observed by the service.
    Access,
    /// Entry requests that fetched bytes from object storage.
    Download,
    /// Successful entry downloads that started overlapping requests.
    Hedged,
    /// Downloads whose primary attempt used the client-preferred replica.
    ClientPref,
    /// Downloads that succeeded using a copy other than the initially selected one.
    Fallback,
    /// Entry requests that completed successfully, regardless of hit/miss path.
    Success,
    /// Aggregate cache-hit count (includes both memory and disk hits).
    CacheHit,
    /// Cache hits served from in-memory cache.
    CacheHitMemory,
    /// Cache hits served from disk cache.
    CacheHitDisk,
    /// Requests that waited on another in-flight miss for the same entry instead of downloading.
    Coalesced,
}

impl EntryRequestType {
    const COUNT: usize = 10;

    const fn index(self) -> usize {
        match self {
            Self::Access => 0,
            Self::Download => 1,
            Self::Hedged => 2,
            Self::ClientPref => 3,
            Self::Fallback => 4,
            Self::Success => 5,
            Self::CacheHit => 6,
            Self::CacheHitMemory => 7,
            Self::CacheHitDisk => 8,
            Self::Coalesced => 9,
        }
    }

    const fn as_label(self) -> &'static str {
        match self {
            Self::Access => "access",
            Self::Download => "download",
            Self::Hedged => "hedged",
            Self::ClientPref => "client_pref",
            Self::Fallback => "fallback",
            Self::Success => "success",
            Self::CacheHit => "cache_hit",
            Self::CacheHitMemory => "cache_hit_memory",
            Self::CacheHitDisk => "cache_hit_disk",
            Self::Coalesced => "coalesced",
        }
    }
}

pub fn observe_throughput(direction: &'static str, windowed_bps: &[(&'static str, f64)]) {
    for &(window, bps) in windowed_bps {
        gauge!(
            "cachey_throughput_bytes_per_second",
            "direction" => direction,
            "window" => window,
        )
        .set(bps);
    }
}

pub fn set_connection_count(count: usize) {
    gauge!("cachey_connections").set(count as f64);
}

pub fn response_memory_wait(priority: Priority) {
    counter!(
        "cachey_response_memory_waits_total",
        "priority" => priority.as_label(),
    )
    .increment(1);
}

pub fn observe_response_memory(stats: &[(Priority, u64, u64, usize)]) {
    for &(priority, reserved_bytes, limit_bytes, waiting) in stats {
        let label = priority.as_label();
        counter!("cachey_response_memory_waits_total", "priority" => label).increment(0);
        gauge!("cachey_response_memory_bytes", "priority" => label).set(reserved_bytes as f64);
        gauge!("cachey_response_memory_limit_bytes", "priority" => label).set(limit_bytes as f64);
        gauge!("cachey_response_memory_waiting", "priority" => label).set(waiting as f64);
    }
}

pub fn observe_download_memory(stats: &[(Priority, u64, u64)]) {
    for &(priority, reserved_bytes, limit_bytes) in stats {
        let label = priority.as_label();
        gauge!("cachey_download_memory_bytes", "priority" => label).set(reserved_bytes as f64);
        gauge!("cachey_download_memory_limit_bytes", "priority" => label).set(limit_bytes as f64);
    }
}

const MAX_CACHED_KINDS: usize = 256;

#[derive(Debug)]
struct KindMetrics {
    kind: SharedString,
    get_start: OnceLock<Counter>,
    get_success: OnceLock<Counter>,
    head_start: OnceLock<Counter>,
    head_success: OnceLock<Counter>,
    fetch_bytes: OnceLock<Histogram>,
    fetch_entries: OnceLock<Histogram>,
    download_latency: OnceLock<Histogram>,
    first_chunk_hit: OnceLock<Histogram>,
    first_chunk_miss: OnceLock<Histogram>,
    entry_requests: [OnceLock<Counter>; EntryRequestType::COUNT],
}

impl KindMetrics {
    fn new(kind: &ObjectKind) -> Self {
        Self {
            kind: SharedString::from(kind.to_string()),
            get_start: OnceLock::new(),
            get_success: OnceLock::new(),
            head_start: OnceLock::new(),
            head_success: OnceLock::new(),
            fetch_bytes: OnceLock::new(),
            fetch_entries: OnceLock::new(),
            download_latency: OnceLock::new(),
            first_chunk_hit: OnceLock::new(),
            first_chunk_miss: OnceLock::new(),
            entry_requests: std::array::from_fn(|_| OnceLock::new()),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct KindMetricsCache {
    entries: DashMap<ObjectKind, Arc<KindMetrics>>,
}

impl KindMetricsCache {
    pub(crate) fn get(&self, kind: &ObjectKind) -> KindMetricsHandle {
        if let Some(entry) = self.entries.get(kind) {
            return KindMetricsHandle(Some(Arc::clone(&entry)));
        }
        if self.entries.len() >= MAX_CACHED_KINDS {
            return KindMetricsHandle(None);
        }
        let entry = self
            .entries
            .entry(kind.clone())
            .or_insert_with(|| Arc::new(KindMetrics::new(kind)));
        KindMetricsHandle(Some(Arc::clone(&entry)))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct KindMetricsHandle(Option<Arc<KindMetrics>>);

impl KindMetricsHandle {
    fn fetch_request_status(
        &self,
        kind: &ObjectKind,
        method: &axum::http::Method,
        status: &'static str,
    ) {
        if let Some(cached) = &self.0
            && let Some((slot, method_str)) = match (method, status) {
                (&axum::http::Method::GET, "start") => Some((&cached.get_start, "GET")),
                (&axum::http::Method::GET, "success") => Some((&cached.get_success, "GET")),
                (&axum::http::Method::HEAD, "start") => Some((&cached.head_start, "HEAD")),
                (&axum::http::Method::HEAD, "success") => Some((&cached.head_success, "HEAD")),
                _ => None,
            }
        {
            slot.get_or_init(|| {
                counter!(
                    "cachey_fetch_requests_total",
                    "kind" => cached.kind.clone(),
                    "method" => method_str,
                    "status" => status,
                )
            })
            .increment(1);
        } else {
            fetch_request_count(kind, method, status);
        }
    }

    pub(crate) fn fetch_request_start(&self, kind: &ObjectKind, method: &axum::http::Method) {
        self.fetch_request_status(kind, method, "start");
    }

    pub(crate) fn fetch_request_success(&self, kind: &ObjectKind, method: &axum::http::Method) {
        self.fetch_request_status(kind, method, "success");
    }

    pub(crate) fn fetch_request_bytes(&self, kind: &ObjectKind, bytes: u64) {
        if let Some(cached) = &self.0 {
            cached
                .fetch_bytes
                .get_or_init(
                    || histogram!("cachey_fetch_request_bytes", "kind" => cached.kind.clone()),
                )
                .record(bytes as f64);
        } else {
            fetch_request_bytes(kind, bytes);
        }
    }

    pub(crate) fn fetch_request_entries(&self, kind: &ObjectKind, entries: usize) {
        if let Some(cached) = &self.0 {
            cached
                .fetch_entries
                .get_or_init(
                    || histogram!("cachey_fetch_request_entries", "kind" => cached.kind.clone()),
                )
                .record(entries as f64);
        } else {
            histogram!("cachey_fetch_request_entries", "kind" => kind.to_string())
                .record(entries as f64);
        }
    }

    pub(crate) fn entry_request(&self, kind: &ObjectKind, typ: EntryRequestType) {
        if let Some(cached) = &self.0 {
            cached.entry_requests[typ.index()]
                .get_or_init(|| {
                    counter!(
                        "cachey_entry_requests_total",
                        "kind" => cached.kind.clone(),
                        "type" => typ.as_label(),
                    )
                })
                .increment(1);
        } else {
            counter!(
                "cachey_entry_requests_total",
                "kind" => kind.to_string(),
                "type" => typ.as_label(),
            )
            .increment(1);
        }
    }

    pub(crate) fn download_latency(&self, kind: &ObjectKind, latency: Duration) {
        if let Some(cached) = &self.0 {
            cached
                .download_latency
                .get_or_init(
                    || histogram!("cachey_download_latency_seconds", "kind" => cached.kind.clone()),
                )
                .record(latency.as_secs_f64());
        } else {
            histogram!("cachey_download_latency_seconds", "kind" => kind.to_string())
                .record(latency.as_secs_f64());
        }
    }

    pub(crate) fn first_chunk_latency(&self, kind: &ObjectKind, hit: bool, latency: Duration) {
        let hit_str = if hit { "1" } else { "0" };
        if let Some(cached) = &self.0 {
            let slot = if hit {
                &cached.first_chunk_hit
            } else {
                &cached.first_chunk_miss
            };
            slot.get_or_init(|| {
                histogram!(
                    "cachey_first_chunk_latency_seconds",
                    "kind" => cached.kind.clone(),
                    "hit" => hit_str,
                )
            })
            .record(latency.as_secs_f64());
        } else {
            histogram!(
                "cachey_first_chunk_latency_seconds",
                "kind" => kind.to_string(),
                "hit" => hit_str,
            )
            .record(latency.as_secs_f64());
        }
    }
}

#[cfg(feature = "jemalloc")]
pub fn observe_jemalloc_metrics() {
    use tikv_jemalloc_ctl::{epoch, stats};

    if epoch::advance().is_err() {
        return;
    }

    let (Ok(allocated), Ok(active), Ok(resident), Ok(retained), Ok(mapped), Ok(metadata)) = (
        stats::allocated::read(),
        stats::active::read(),
        stats::resident::read(),
        stats::retained::read(),
        stats::mapped::read(),
        stats::metadata::read(),
    ) else {
        return;
    };

    gauge!("cachey_jemalloc_allocated_bytes").set(allocated as f64);
    gauge!("cachey_jemalloc_active_bytes").set(active as f64);
    gauge!("cachey_jemalloc_resident_bytes").set(resident as f64);
    gauge!("cachey_jemalloc_retained_bytes").set(retained as f64);
    gauge!("cachey_jemalloc_mapped_bytes").set(mapped as f64);
    gauge!("cachey_jemalloc_metadata_bytes").set(metadata as f64);
}

#[cfg(not(feature = "jemalloc"))]
pub fn observe_jemalloc_metrics() {}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{EntryRequestType, KindMetricsCache, MAX_CACHED_KINDS, ReplicaCollectors};
    use crate::{
        object_store::ReplicaMetrics,
        types::{ObjectKind, ReplicaName},
    };

    #[test]
    fn replica_metrics_preserve_backend_and_replica_boundaries() {
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        let pairs = [("s3", "westlogs", 1), ("s3west", "logs", 2)];

        metrics::with_local_recorder(&recorder, || {
            for (name, replica, consecutive_failures) in pairs {
                let replica = ReplicaName::new(replica).unwrap();
                let stats = ReplicaMetrics {
                    consecutive_failures,
                    recovery_successes: 0,
                    error_rate: 1.0,
                    deprioritized: false,
                    request: None,
                    first_byte_hedge_delays: [None; 4],
                    body_hedge_delays: [None; 4],
                };
                ReplicaCollectors::new(name).set_replica_stats(&replica, &stats);
            }
        });

        let text = handle.render();
        for (name, replica, consecutive_failures) in pairs {
            let line = format!(
                r#"cachey_replica_consecutive_failures{{backend="{name}",replica="{replica}"}} {consecutive_failures}"#
            );
            assert!(
                text.lines().any(|entry| entry == line),
                "expected {line} in:\n{text}"
            );
        }
    }

    #[test]
    fn kind_metrics_cache_is_lazy_bounded_and_falls_back() {
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        let cache = KindMetricsCache::default();

        metrics::with_local_recorder(&recorder, || {
            let hot = ObjectKind::new("hot").unwrap();
            let km = cache.get(&hot);
            assert!(km.0.is_some());
            km.fetch_request_start(&hot, &axum::http::Method::GET);
            km.entry_request(&hot, EntryRequestType::Access);
            km.first_chunk_latency(&hot, true, Duration::from_millis(2));
            km.fetch_request_success(&hot, &axum::http::Method::GET);

            for i in 1..MAX_CACHED_KINDS {
                let kind = ObjectKind::new(format!("k-{i}")).unwrap();
                assert!(cache.get(&kind).0.is_some());
            }
            let overflow = ObjectKind::new("overflow").unwrap();
            let overflow_km = cache.get(&overflow);
            assert!(overflow_km.0.is_none());
            overflow_km.fetch_request_start(&overflow, &axum::http::Method::HEAD);
            overflow_km.entry_request(&overflow, EntryRequestType::Download);
        });

        assert_eq!(cache.entries.len(), MAX_CACHED_KINDS);
        let text = handle.render();
        assert!(
            text.contains(
                r#"cachey_fetch_requests_total{kind="hot",method="GET",status="start"} 1"#
            )
        );
        assert!(text.contains(
            r#"cachey_fetch_requests_total{kind="hot",method="GET",status="success"} 1"#
        ));
        assert!(text.contains(r#"cachey_entry_requests_total{kind="hot",type="access"} 1"#));
        assert!(!text.contains(r#"kind="hot",method="HEAD""#));
        assert!(!text.contains(r#"kind="hot",type="hedged""#));
        assert!(!text.contains(r#"kind="hot",hit="0""#));
        assert!(text.contains(
            r#"cachey_fetch_requests_total{kind="overflow",method="HEAD",status="start"} 1"#
        ));
        assert!(text.contains(r#"cachey_entry_requests_total{kind="overflow",type="download"} 1"#));
    }
}
