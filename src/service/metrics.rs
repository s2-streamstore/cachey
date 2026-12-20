use std::{sync::LazyLock, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use prometheus::{
    Encoder, GaugeVec, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder, exponential_buckets, register_gauge_vec, register_gauge_vec_with_registry,
    register_histogram_vec, register_int_counter_vec, register_int_counter_vec_with_registry,
    register_int_gauge, register_int_gauge_vec,
};

use crate::{
    object_store::{Hedge, Predictions, QUANTILES, REPORTED_SIZES, ReplicaMetrics},
    types::{ObjectKind, Priority, ReplicaName},
};

static SIZE_LABELS: LazyLock<[String; 4]> =
    LazyLock::new(|| REPORTED_SIZES.map(|bytes| bytes.to_string()));

static QUANTILE_LABELS: LazyLock<[String; 3]> =
    LazyLock::new(|| QUANTILES.map(|quantile| quantile.to_string()));

const PHASE: &str = "request";

/// Median and p99, as indices into [`QUANTILES`].
const REPORTED_QUANTILES: [usize; 2] = [0, 2];

/// 1, 2.5, and 5 per decade, from cache hits under a millisecond to the default 10 s
/// download timeout.
const LATENCY_BUCKETS: [f64; 15] = [
    0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
    10.0,
];

pub(super) struct ReplicaCollectors {
    error_ratio: GaugeVec,
    deprioritized: GaugeVec,
    consecutive_failures: GaugeVec,
    latency: GaugeVec,
    model_bytes: GaugeVec,
    hedge_delay: GaugeVec,
    predictions: IntCounterVec,
    predictions_exceeded: IntCounterVec,
    hedges: IntCounterVec,
    advancing: Mutex<()>,
}

impl ReplicaCollectors {
    pub(super) fn register(backend: &str, registry: &Registry) -> prometheus::Result<Self> {
        // prometheus 0.14 hashes variable label values without separators. A fixed backend
        // label keeps (s3, westlogs) and (s3west, logs) in separate vectors.
        let opts = |name: &str, help: &str| Opts::new(name, help).const_label("backend", backend);
        let gauge = |name, help, labels: &[&str]| {
            register_gauge_vec_with_registry!(opts(name, help), labels, registry)
        };
        let counter = |name, help, labels: &[&str]| {
            register_int_counter_vec_with_registry!(opts(name, help), labels, registry)
        };
        Ok(Self {
            error_ratio: gauge(
                "cachey_replica_error_ratio",
                "Exponentially decayed fraction of completed replica fetches that failed",
                &["replica"],
            )?,
            deprioritized: gauge(
                "cachey_replica_deprioritized",
                "Whether the replica is deprioritized while remaining eligible for fallback",
                &["replica"],
            )?,
            consecutive_failures: gauge(
                "cachey_replica_consecutive_failures",
                "Number of consecutive failures per replica",
                &["replica"],
            )?,
            latency: gauge(
                "cachey_replica_latency_seconds",
                "Latency quantile at a read size in bytes",
                &["replica", "phase", "bytes", "quantile"],
            )?,
            model_bytes: gauge(
                "cachey_replica_latency_model_bytes",
                "Largest size retained by the latency model",
                &["replica", "phase"],
            )?,
            hedge_delay: gauge(
                "cachey_replica_hedge_delay_seconds",
                "Early hedge delay by the phase it fires in, at a read size in bytes",
                &["replica", "phase", "bytes"],
            )?,
            predictions: counter(
                "cachey_replica_latency_predictions_total",
                "Latency observations at sizes the model predicted",
                &["replica", "phase"],
            )?,
            predictions_exceeded: counter(
                "cachey_replica_latency_predictions_exceeded_total",
                "Latency observations slower than the model's predicted quantile",
                &["replica", "phase", "quantile"],
            )?,
            hedges: counter(
                "cachey_hedges_total",
                "Early hedges of successful downloads by primary replica, phase, target, and outcome",
                &["kind", "phase", "target", "outcome", "replica"],
            )?,
            advancing: Mutex::new(()),
        })
    }

    pub(super) fn set_replica_stats(&self, replica: &ReplicaName, metrics: &ReplicaMetrics) {
        self.error_ratio
            .with_label_values(&[replica])
            .set(metrics.error_rate);
        self.deprioritized
            .with_label_values(&[replica])
            .set(f64::from(u8::from(metrics.deprioritized)));
        self.consecutive_failures
            .with_label_values(&[replica])
            .set(f64::from(metrics.consecutive_failures));
        let sizes = metrics
            .request
            .as_ref()
            .map_or(&[][..], |estimate| &estimate.sizes);
        for (bytes, bytes_label) in REPORTED_SIZES.iter().zip(&*SIZE_LABELS) {
            let quantiles = sizes
                .iter()
                .find(|size| size.bytes == *bytes)
                .map(|size| size.quantiles);
            for index in REPORTED_QUANTILES {
                let labels = [replica, PHASE, bytes_label, &QUANTILE_LABELS[index]];
                match quantiles {
                    Some(quantiles) => self
                        .latency
                        .with_label_values(&labels)
                        .set(quantiles[index].as_secs_f64()),
                    None => {
                        let _ = self.latency.remove_label_values(&labels);
                    }
                }
            }
        }
        match &metrics.request {
            Some(estimate) => {
                self.model_bytes
                    .with_label_values(&[replica, PHASE])
                    .set(estimate.largest_bytes as f64);
                self.count_predictions(replica, estimate.predictions);
            }
            None => {
                let _ = self.model_bytes.remove_label_values(&[replica, PHASE]);
            }
        }
        self.set_hedge_delays(replica, metrics);
    }

    fn set_hedge_delays(&self, replica: &ReplicaName, metrics: &ReplicaMetrics) {
        for (phase, delays) in [
            ("first_byte", &metrics.first_byte_hedge_delays),
            ("body", &metrics.body_hedge_delays),
        ] {
            for (bytes_label, delay) in SIZE_LABELS.iter().zip(delays) {
                let labels = [replica, phase, bytes_label];
                match delay {
                    Some(delay) => self
                        .hedge_delay
                        .with_label_values(&labels)
                        .set(delay.as_secs_f64()),
                    None => {
                        let _ = self.hedge_delay.remove_label_values(&labels);
                    }
                }
            }
        }
    }

    /// Advances counters to the cumulative totals of a replica's statistics. Concurrent
    /// scrapes take turns, or each would add the same difference.
    fn count_predictions(&self, replica: &ReplicaName, predictions: Predictions) {
        let _advancing = self.advancing.lock();
        for (counter, total) in [
            (
                self.predictions.with_label_values(&[replica, PHASE]),
                predictions.observations,
            ),
            (
                self.predictions_exceeded
                    .with_label_values(&[replica, PHASE, &QUANTILE_LABELS[0]]),
                predictions.above_median,
            ),
            (
                self.predictions_exceeded
                    .with_label_values(&[replica, PHASE, &QUANTILE_LABELS[2]]),
                predictions.above_tail,
            ),
        ] {
            counter.inc_by(total.saturating_sub(counter.get()));
        }
    }

    pub(super) fn hedge_count(
        &self,
        kind: &ObjectKind,
        primary_replica: &ReplicaName,
        hedge: Hedge,
    ) {
        let [phase, target, outcome] = hedge.labels();
        self.hedges
            .with_label_values(&[&**kind, phase, target, outcome, primary_replica])
            .inc();
    }
}

pub fn fetch_request_count(kind: &ObjectKind, method: &axum::http::Method, typ: &str) {
    static COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
        register_int_counter_vec!(
            "cachey_fetch_requests_total",
            "Fetch requests",
            &["kind", "method", "status"]
        )
        .unwrap()
    });

    COUNTER
        .with_label_values(&[&**kind, method.as_str(), typ])
        .inc();
}

pub fn fetch_request_bytes(kind: &ObjectKind, bytes: u64) {
    static HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
        register_histogram_vec!(
            "cachey_fetch_request_bytes",
            "Number of bytes requested",
            &["kind"],
            exponential_buckets(f64::from(4 << 10), 4.0, 7).unwrap()
        )
        .unwrap()
    });

    HISTOGRAM
        .with_label_values(&[&**kind])
        .observe(bytes as f64);
}

pub fn fetch_request_entries(kind: &ObjectKind, entries: usize) {
    static HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
        register_histogram_vec!(
            "cachey_fetch_request_entries",
            "Number of cache entries a fetch spans: pages, or one exact range",
            &["kind"],
            vec![1.0, 2.0, 4.0]
        )
        .unwrap()
    });

    HISTOGRAM
        .with_label_values(&[&**kind])
        .observe(entries as f64);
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

pub fn entry_request_count(kind: &ObjectKind, typ: EntryRequestType) {
    static COUNTER: LazyLock<IntCounterVec> = LazyLock::new(|| {
        register_int_counter_vec!(
            "cachey_entry_requests_total",
            "Cache entry requests: pages, or exact ranges",
            &["kind", "type"]
        )
        .unwrap()
    });

    COUNTER.with_label_values(&[&**kind, typ.as_label()]).inc();
}

pub fn download_latency(kind: &ObjectKind, latency: std::time::Duration) {
    static HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
        register_histogram_vec!(
            "cachey_download_latency_seconds",
            "Successful download latency of a cache entry, including retries, hedging, and replica fallback",
            &["kind"],
            LATENCY_BUCKETS.to_vec()
        )
        .unwrap()
    });

    HISTOGRAM
        .with_label_values(&[&**kind])
        .observe(latency.as_secs_f64());
}

pub fn observe_throughput(direction: &str, windowed_bps: &[(&str, f64)]) {
    static GAUGE: LazyLock<GaugeVec> = LazyLock::new(|| {
        register_gauge_vec!(
            "cachey_throughput_bytes_per_second",
            "Throughput by direction and time window",
            &["direction", "window"]
        )
        .unwrap()
    });
    for (window, bps) in windowed_bps {
        GAUGE.with_label_values(&[direction, window]).set(*bps);
    }
}

pub fn set_connection_count(count: usize) {
    static CONNECTION_COUNT: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!("cachey_connections", "Current number of active connections").unwrap()
    });

    CONNECTION_COUNT.set(count as i64);
}

static RESPONSE_MEMORY_WAITS: LazyLock<IntCounterVec> = LazyLock::new(|| {
    register_int_counter_vec!(
        "cachey_response_memory_waits_total",
        "Number of times a request queued waiting for response memory",
        &["priority"]
    )
    .unwrap()
});

pub fn response_memory_wait(priority: Priority) {
    RESPONSE_MEMORY_WAITS
        .with_label_values(&[priority.as_label()])
        .inc();
}

pub fn observe_response_memory(stats: &[(Priority, u64, u64, usize)]) {
    static RESERVED_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        register_int_gauge_vec!(
            "cachey_response_memory_bytes",
            "Current body bytes reserved by active HTTP responses",
            &["priority"]
        )
        .unwrap()
    });
    static LIMIT_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        register_int_gauge_vec!(
            "cachey_response_memory_limit_bytes",
            "Effective response memory limit in bytes per priority (do not sum across priorities)",
            &["priority"]
        )
        .unwrap()
    });
    static WAITING: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        register_int_gauge_vec!(
            "cachey_response_memory_waiting",
            "Current number of requests waiting for response memory",
            &["priority"]
        )
        .unwrap()
    });

    for &(priority, reserved_bytes, limit_bytes, waiting) in stats {
        let label = [priority.as_label()];
        let _ = RESPONSE_MEMORY_WAITS.with_label_values(&label);
        RESERVED_BYTES
            .with_label_values(&label)
            .set(i64::try_from(reserved_bytes).unwrap_or(i64::MAX));
        LIMIT_BYTES
            .with_label_values(&label)
            .set(i64::try_from(limit_bytes).unwrap_or(i64::MAX));
        WAITING
            .with_label_values(&label)
            .set(i64::try_from(waiting).unwrap_or(i64::MAX));
    }
}

pub fn observe_download_memory(stats: &[(Priority, u64, u64)]) {
    static RESERVED_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        register_int_gauge_vec!(
            "cachey_download_memory_bytes",
            "Current body bytes reserved by active object-storage downloads",
            &["priority"]
        )
        .unwrap()
    });
    static LIMIT_BYTES: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        register_int_gauge_vec!(
            "cachey_download_memory_limit_bytes",
            "Effective download memory limit in bytes per priority (do not sum across priorities)",
            &["priority"]
        )
        .unwrap()
    });

    for &(priority, reserved_bytes, limit_bytes) in stats {
        let label = [priority.as_label()];
        RESERVED_BYTES
            .with_label_values(&label)
            .set(i64::try_from(reserved_bytes).unwrap_or(i64::MAX));
        LIMIT_BYTES
            .with_label_values(&label)
            .set(i64::try_from(limit_bytes).unwrap_or(i64::MAX));
    }
}

pub fn first_chunk_latency(kind: &ObjectKind, hit: bool, latency: Duration) {
    static HISTOGRAM: LazyLock<HistogramVec> = LazyLock::new(|| {
        register_histogram_vec!(
            "cachey_first_chunk_latency_seconds",
            "Time to first chunk",
            &["kind", "hit"],
            LATENCY_BUCKETS.to_vec()
        )
        .unwrap()
    });

    let hit_str = if hit { "1" } else { "0" };
    HISTOGRAM
        .with_label_values(&[&**kind, hit_str])
        .observe(latency.as_secs_f64());
}

#[cfg(feature = "jemalloc")]
pub fn observe_jemalloc_metrics() {
    use tikv_jemalloc_ctl::{epoch, stats};

    static ALLOCATED: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_allocated_bytes",
            "jemalloc stats.allocated (live bytes requested by the application)"
        )
        .unwrap()
    });
    static ACTIVE: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_active_bytes",
            "jemalloc stats.active (bytes in active pages used for allocations)"
        )
        .unwrap()
    });
    static RESIDENT: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_resident_bytes",
            "jemalloc stats.resident (resident physical bytes for jemalloc-managed memory)"
        )
        .unwrap()
    });
    static RETAINED: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_retained_bytes",
            "jemalloc stats.retained (bytes retained in virtual memory mappings for reuse; not RSS: use resident/active/allocated for fragmentation/overhead ratios)"
        )
        .unwrap()
    });
    static MAPPED: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_mapped_bytes",
            "jemalloc stats.mapped (virtual memory mapped by jemalloc)"
        )
        .unwrap()
    });
    static METADATA: LazyLock<IntGauge> = LazyLock::new(|| {
        register_int_gauge!(
            "cachey_jemalloc_metadata_bytes",
            "jemalloc stats.metadata (jemalloc internal metadata bytes)"
        )
        .unwrap()
    });

    fn usize_to_i64(value: usize) -> i64 {
        i64::try_from(value).unwrap_or(i64::MAX)
    }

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

    ALLOCATED.set(usize_to_i64(allocated));
    ACTIVE.set(usize_to_i64(active));
    RESIDENT.set(usize_to_i64(resident));
    RETAINED.set(usize_to_i64(retained));
    MAPPED.set(usize_to_i64(mapped));
    METADATA.set(usize_to_i64(metadata));
}

#[cfg(not(feature = "jemalloc"))]
pub fn observe_jemalloc_metrics() {}

pub fn gather(registries: &[prometheus::Registry]) -> prometheus::Result<Bytes> {
    let mut families = prometheus::gather();
    if !registries.is_empty() {
        families.extend(registries.iter().flat_map(prometheus::Registry::gather));
        // A stable sort keeps the default registry first, then backend registration order.
        families.sort_by(|a, b| a.name().cmp(b.name()));
        families.dedup_by(|a, b| {
            let duplicate = a.name() == b.name();
            if duplicate {
                tracing::warn!(name = a.name(), "Duplicate metric family");
            }
            duplicate
        });
    }

    let mut buffer = BytesMut::new().writer();
    TextEncoder::new().encode(&families, &mut buffer)?;
    Ok(buffer.into_inner().freeze())
}

#[cfg(test)]
mod tests {
    use super::{ReplicaCollectors, gather};
    use crate::{object_store::ReplicaMetrics, types::ReplicaName};

    #[test]
    fn replica_metrics_preserve_backend_and_replica_boundaries() -> eyre::Result<()> {
        let registry = prometheus::Registry::new();
        let pairs = [("s3", "westlogs", 1), ("s3west", "logs", 2)];
        for (name, replica, consecutive_failures) in pairs {
            let replica = ReplicaName::new(replica).unwrap();
            let stats = ReplicaMetrics {
                consecutive_failures,
                error_rate: 1.0,
                deprioritized: false,
                recovery_successes: 0,
                request: None,
                first_byte_hedge_delays: [None; 4],
                body_hedge_delays: [None; 4],
            };
            ReplicaCollectors::register(name, &registry)?.set_replica_stats(&replica, &stats);
        }

        let snapshot = gather(&[registry])?;
        let text = std::str::from_utf8(&snapshot)?;
        for (name, replica, failures) in pairs {
            let series = format!(
                r#"cachey_replica_consecutive_failures{{backend="{name}",replica="{replica}"}} {failures}"#
            );
            assert!(text.lines().any(|line| line == series), "expected {series}");
        }
        Ok(())
    }
}
