//! Metrics exporter setup, histogram bucket tables, and metric descriptions for Cachey.
//!
//! Cachey records all server, replica, and cache metrics through the [`metrics`] (`0.24`) facade.
//! With the `prometheus` feature enabled (default), call `builder()` before constructing storage
//! clients or calling `server::run` / `server::run_with_backends` when you need custom histogram
//! buckets for backend or application metrics.
//!
//! `server::run` and `server::run_with_backends` lazily install the default Prometheus recorder if
//! none is pre-installed so `/metrics` works out of the box. Callers constructing
//! [`crate::service::CacheyService`] directly should either call
//! `cachey::metrics::builder().install()?` at startup (requires `prometheus`) or install their own
//! [`metrics`] recorder (applying [`HISTOGRAMS`] and calling [`describe`], plus
//! [`crate::service::CacheyService::observe_metrics`] before each scrape; with the `mimalloc`
//! feature, call `encode_mimalloc` to append process-wide `mimalloc_*` series).

#[cfg(feature = "prometheus")]
use std::{
    sync::{
        LazyLock, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
#[cfg(feature = "prometheus")]
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
#[cfg(feature = "prometheus")]
use parking_lot::Mutex;
#[cfg(feature = "prometheus")]
use tracing::warn;

use crate::{cache, service};

#[cfg(feature = "mimalloc")]
mod mimalloc;

/// Recommended Prometheus histogram bucket boundaries for all histograms recorded by `cachey`, as
/// `(metric_name, buckets)` pairs.
///
/// Embedders installing their own [`metrics`] recorder instead of calling
/// `MetricsBuilder::install` can apply these buckets directly to their exporter.
pub const HISTOGRAMS: &[(&str, &[f64])] = &[
    (
        "cachey_fetch_request_bytes",
        &service::metrics::FETCH_REQUEST_BYTE_BUCKETS,
    ),
    (
        "cachey_fetch_request_entries",
        &service::metrics::FETCH_REQUEST_ENTRY_BUCKETS,
    ),
    (
        "cachey_download_latency_seconds",
        &service::metrics::LATENCY_BUCKETS,
    ),
    (
        "cachey_first_chunk_latency_seconds",
        &service::metrics::LATENCY_BUCKETS,
    ),
    (
        "cachey_disk_io_duration_seconds",
        &cache::DISK_IO_LATENCY_BUCKETS,
    ),
];

#[cfg(feature = "prometheus")]
const UPKEEP_INTERVAL: Duration = Duration::from_secs(5);

#[cfg(feature = "prometheus")]
static INSTALL_LOCK: Mutex<()> = Mutex::new(());
#[cfg(feature = "prometheus")]
static PROMETHEUS_HANDLE: OnceLock<Option<PrometheusHandle>> = OnceLock::new();
#[cfg(feature = "prometheus")]
static WARNED_UNINSTALLED_EXPORTER: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "prometheus")]
static PROCESS_COLLECTOR: LazyLock<metrics_process::Collector> =
    LazyLock::new(metrics_process::Collector::default);

#[cfg(feature = "prometheus")]
fn spawn_upkeep(handle: PrometheusHandle) {
    let _ = std::thread::Builder::new()
        .name("cachey-metrics-upkeep".to_owned())
        .spawn(move || {
            loop {
                std::thread::sleep(UPKEEP_INTERVAL);
                handle.run_upkeep();
            }
        });
}

#[cfg(feature = "prometheus")]
fn validate_histogram_buckets(name: &str, buckets: &[f64]) -> eyre::Result<()> {
    eyre::ensure!(
        !buckets.is_empty(),
        "histogram buckets for '{name}' must not be empty"
    );
    let mut prev = f64::NEG_INFINITY;
    for &bound in buckets {
        eyre::ensure!(
            bound.is_finite(),
            "histogram bucket bound for '{name}' must be finite (got {bound})"
        );
        eyre::ensure!(
            bound > prev,
            "histogram bucket bounds for '{name}' must be strictly increasing (got {bound} after {prev})"
        );
        prev = bound;
    }
    Ok(())
}

/// Builder for Cachey's global Prometheus exporter, pre-configured with Cachey's histogram
/// buckets.
#[cfg(feature = "prometheus")]
#[derive(Debug, Default, Clone)]
pub struct MetricsBuilder {
    extra_buckets: Vec<(String, Vec<f64>)>,
}

/// Returns a new [`MetricsBuilder`] pre-configured with Cachey's histogram buckets.
///
/// ```no_run
/// fn init_metrics() -> eyre::Result<()> {
///     cachey::metrics::builder()
///         .with_histogram_buckets("my_backend_latency_seconds", [0.0005, 0.002, 0.01, 0.1, 1.0])
///         .install()?;
///     Ok(())
/// }
/// ```
#[cfg(feature = "prometheus")]
#[must_use]
pub fn builder() -> MetricsBuilder {
    MetricsBuilder::default()
}

#[cfg(feature = "prometheus")]
impl MetricsBuilder {
    /// Configures explicit Prometheus histogram buckets for `metric_name` (exact metric name
    /// match).
    #[must_use]
    pub fn with_histogram_buckets(
        mut self,
        metric_name: impl Into<String>,
        buckets: impl Into<Vec<f64>>,
    ) -> Self {
        self.extra_buckets
            .push((metric_name.into(), buckets.into()));
        self
    }

    /// Configures explicit Prometheus histogram buckets for each `(metric_name, buckets)` pair
    /// (for example, `HISTOGRAMS.iter().copied()` or mapped bucket specs from backend crates).
    #[must_use]
    pub fn with_histograms<N, B>(mut self, histograms: impl IntoIterator<Item = (N, B)>) -> Self
    where
        N: Into<String>,
        B: Into<Vec<f64>>,
    {
        for (name, buckets) in histograms {
            self = self.with_histogram_buckets(name, buckets);
        }
        self
    }

    fn into_prometheus_builder(self) -> eyre::Result<PrometheusBuilder> {
        let mut builder =
            PrometheusBuilder::new().set_buckets(&service::metrics::LATENCY_BUCKETS)?;
        for &(name, buckets) in HISTOGRAMS {
            builder = builder.set_buckets_for_metric(Matcher::Full(name.to_owned()), buckets)?;
        }

        for (name, buckets) in self.extra_buckets {
            validate_histogram_buckets(&name, &buckets)?;
            builder = builder.set_buckets_for_metric(Matcher::Full(name), &buckets)?;
        }
        Ok(builder)
    }

    /// Installs the Prometheus recorder as the process-wide [`metrics`] recorder, spawns a
    /// background upkeep thread to drain histogram buffers between scrapes, registers all Cachey
    /// metric descriptions via [`describe`], and wires the exporter into
    /// [`crate::service::CacheyService::metrics_text`] / `/metrics`.
    pub fn install(self) -> eyre::Result<()> {
        let recorder = self.into_prometheus_builder()?.build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, describe);
        let _guard = INSTALL_LOCK.lock();
        metrics::set_global_recorder(recorder)?;
        if PROMETHEUS_HANDLE.set(Some(handle.clone())).is_ok() {
            spawn_upkeep(handle);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn build_recorder(
        self,
    ) -> eyre::Result<metrics_exporter_prometheus::PrometheusRecorder> {
        Ok(self.into_prometheus_builder()?.build_recorder())
    }
}

/// Registers descriptions and units for all `cachey_*` metrics (and `process_*` metrics when the
/// `prometheus` feature is enabled) with the currently installed [`metrics`] recorder.
///
/// Embedders installing their own [`metrics`] recorder instead of calling
/// `MetricsBuilder::install` should call `describe()` once after installing the recorder and call
/// [`crate::service::CacheyService::observe_metrics`] before each scrape.
pub fn describe() {
    service::metrics::describe();
    cache::describe_metrics();
    #[cfg(feature = "prometheus")]
    PROCESS_COLLECTOR.describe();
}

#[cfg(all(feature = "prometheus", any(feature = "server", test)))]
pub(crate) fn ensure_installed() {
    if PROMETHEUS_HANDLE.get().is_some() {
        return;
    }
    let _guard = INSTALL_LOCK.lock();
    PROMETHEUS_HANDLE.get_or_init(|| {
        let recorder = builder().into_prometheus_builder().ok()?.build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, describe);
        if metrics::set_global_recorder(recorder).is_ok() {
            spawn_upkeep(handle.clone());
            Some(handle)
        } else {
            describe();
            None
        }
    });
}

pub(crate) fn observe_process_metrics() {
    #[cfg(feature = "prometheus")]
    PROCESS_COLLECTOR.collect();
}

/// Snapshots process-wide mimalloc statistics and appends them in Prometheus text format.
///
/// [`crate::service::CacheyService::metrics_text`] / `/metrics` calls this automatically when
/// Cachey's Prometheus exporter is installed. Embedders rendering Prometheus text from their own
/// exporter can call this to include `mimalloc_*` series alongside Cachey's metrics.
///
/// Per-thread mimalloc stats merge into process-wide totals lazily (every ~4 MiB of churn per
/// thread by default via `mi_option_stats_merge_threshold`), so quiet threads below that threshold
/// may lag slightly in scrapes.
#[cfg(feature = "mimalloc")]
pub fn encode_mimalloc(buf: &mut String) {
    mimalloc::encode(buf);
}

#[cfg(feature = "prometheus")]
pub(crate) fn render() -> Bytes {
    if let Some(handle) = PROMETHEUS_HANDLE.get().and_then(Option::as_ref) {
        #[allow(unused_mut)]
        let mut body = handle.render();
        #[cfg(feature = "mimalloc")]
        mimalloc::encode(&mut body);
        Bytes::from(body)
    } else {
        if !WARNED_UNINSTALLED_EXPORTER.swap(true, Ordering::Relaxed) {
            warn!(
                "Cachey Prometheus exporter is not installed; /metrics returns empty bytes \
                 (call cachey::metrics::builder().install() at startup, or call \
                 CacheyService::observe_metrics() and render from your own exporter)"
            );
        }
        Bytes::new()
    }
}

#[cfg(not(feature = "prometheus"))]
pub(crate) fn render() -> Bytes {
    Bytes::new()
}

#[cfg(all(test, feature = "prometheus"))]
mod tests {
    use std::collections::HashSet;

    use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};

    use super::{
        HISTOGRAMS, builder, describe, ensure_installed, render, validate_histogram_buckets,
    };

    #[test]
    fn custom_histogram_buckets_and_cachey_descriptions_render_in_isolated_recorder() {
        let recorder = builder()
            .with_histogram_buckets("custom_op_duration_seconds", [0.0001, 0.001, 0.01])
            .with_histograms([("bulk_op_duration_seconds", [0.0005, 0.005])])
            .build_recorder()
            .unwrap();
        let handle = recorder.handle();

        metrics::with_local_recorder(&recorder, || {
            describe();
            metrics::describe_histogram!(
                "custom_op_duration_seconds",
                metrics::Unit::Seconds,
                "Custom backend operation duration"
            );
            metrics::histogram!("custom_op_duration_seconds", "op" => "read").record(0.0005);
            metrics::histogram!("bulk_op_duration_seconds").record(0.0003);
            metrics::histogram!("cachey_fetch_request_entries", "kind" => "k").record(2.0);
        });

        let text = handle.render();
        assert!(
            text.contains("# HELP custom_op_duration_seconds Custom backend operation duration"),
            "{text}"
        );
        assert!(
            text.contains(r#"custom_op_duration_seconds_bucket{op="read",le="0.0001"} 0"#),
            "{text}"
        );
        assert!(
            text.contains(r#"custom_op_duration_seconds_bucket{op="read",le="0.001"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"bulk_op_duration_seconds_bucket{le="0.0005"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"cachey_fetch_request_entries_bucket{kind="k",le="2"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"cachey_fetch_request_entries_bucket{kind="k",le="4"} 1"#),
            "{text}"
        );
    }

    #[test]
    fn exported_histograms_table_is_valid_unique_and_wires_custom_prometheus_builder() {
        let mut seen = HashSet::new();
        let mut prom = PrometheusBuilder::new();
        for &(name, buckets) in HISTOGRAMS {
            assert!(seen.insert(name), "duplicate histogram spec for {name}");
            validate_histogram_buckets(name, buckets).unwrap();
            prom = prom
                .set_buckets_for_metric(Matcher::Full(name.to_owned()), buckets)
                .unwrap();
        }
        assert_eq!(
            seen,
            HashSet::from([
                "cachey_fetch_request_bytes",
                "cachey_fetch_request_entries",
                "cachey_download_latency_seconds",
                "cachey_first_chunk_latency_seconds",
                "cachey_disk_io_duration_seconds",
            ])
        );

        let recorder = prom.build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            describe();
            for &(name, buckets) in HISTOGRAMS {
                metrics::histogram!(name).record(buckets[0]);
            }
        });
        let text = handle.render();
        for &(name, buckets) in HISTOGRAMS {
            assert!(text.contains(&format!("# HELP {name} ")), "{text}");
            assert!(text.contains(&format!("# TYPE {name} histogram")), "{text}");
            assert!(
                text.contains(&format!(r#"{name}_bucket{{le="{}"}} 1"#, buckets[0])),
                "missing first bucket for {name}:\n{text}"
            );
        }
    }

    #[test]
    fn ensure_installed_describes_global_recorder_even_under_local_recorder() {
        let local = PrometheusBuilder::new().build_recorder();
        let local_handle = local.handle();
        metrics::with_local_recorder(&local, || {
            ensure_installed();
            metrics::gauge!("cachey_connections").set(1.0);
        });
        assert!(
            !local_handle.render().contains("# HELP cachey_connections "),
            "ensure_installed should not leak descriptions into an active local recorder"
        );

        metrics::gauge!("cachey_connections").set(2.0);
        let global = String::from_utf8(render().to_vec()).unwrap();
        assert!(
            global.contains("# HELP cachey_connections "),
            "expected global descriptions after ensure_installed:\n{global}"
        );
    }

    #[test]
    fn invalid_custom_histogram_buckets_are_rejected_with_metric_name() {
        for bad in [
            vec![],
            vec![1.0, 0.5],
            vec![0.5, 0.5],
            vec![0.1, f64::NAN],
            vec![0.1, f64::INFINITY],
            vec![f64::NEG_INFINITY, 1.0],
        ] {
            let err = builder()
                .with_histogram_buckets("bad_hist", bad.clone())
                .build_recorder()
                .unwrap_err();
            assert!(
                err.to_string().contains("bad_hist"),
                "expected metric name for {bad:?}, got {err}"
            );
        }
    }
}
