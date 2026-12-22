//! Prometheus metrics exporter setup and metric descriptions for Cachey.
//!
//! Cachey records all server, replica, and cache metrics through the [`metrics`] (`0.24`) facade.
//! Call [`builder`] before constructing storage clients or calling [`crate::server::run`] /
//! [`crate::server::run_with_backends`] when you need custom histogram buckets for backend or
//! application metrics:
//!
//! ```no_run
//! fn init_metrics() -> eyre::Result<()> {
//!     cachey::metrics::builder()
//!         .with_histogram_buckets("my_backend_latency_seconds", [0.0005, 0.002, 0.01, 0.1, 1.0])
//!         .install()?;
//!     Ok(())
//! }
//! ```
//!
//! If no recorder is pre-installed, [`crate::server::run`], [`crate::server::run_with_backends`],
//! and [`crate::service::CacheyService::new`] lazily install the default Prometheus recorder so
//! `/metrics` and [`crate::service::CacheyService::metrics_text`] work out of the box.

use std::{
    sync::{
        LazyLock, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use tracing::warn;

use crate::{cache, service};

const UPKEEP_INTERVAL: Duration = Duration::from_secs(5);

static PROMETHEUS_HANDLE: OnceLock<Option<PrometheusHandle>> = OnceLock::new();
static WARNED_EXTERNAL_RECORDER: AtomicBool = AtomicBool::new(false);
static PROCESS_COLLECTOR: LazyLock<metrics_process::Collector> =
    LazyLock::new(metrics_process::Collector::default);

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
#[derive(Debug, Default, Clone)]
pub struct MetricsBuilder {
    extra_buckets: Vec<(String, Vec<f64>)>,
}

/// Returns a new [`MetricsBuilder`] pre-configured with Cachey's histogram buckets.
#[must_use]
pub fn builder() -> MetricsBuilder {
    MetricsBuilder::default()
}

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

    fn into_prometheus_builder(self) -> eyre::Result<PrometheusBuilder> {
        let mut builder = PrometheusBuilder::new()
            .set_buckets(&service::metrics::LATENCY_BUCKETS)?
            .set_buckets_for_metric(
                Matcher::Full("cachey_fetch_request_bytes".to_owned()),
                &service::metrics::FETCH_REQUEST_BYTE_BUCKETS,
            )?
            .set_buckets_for_metric(
                Matcher::Full("cachey_fetch_request_entries".to_owned()),
                &service::metrics::FETCH_REQUEST_ENTRY_BUCKETS,
            )?
            .set_buckets_for_metric(
                Matcher::Full("cachey_download_latency_seconds".to_owned()),
                &service::metrics::LATENCY_BUCKETS,
            )?
            .set_buckets_for_metric(
                Matcher::Full("cachey_first_chunk_latency_seconds".to_owned()),
                &service::metrics::LATENCY_BUCKETS,
            )?
            .set_buckets_for_metric(
                Matcher::Full("cachey_disk_io_duration_seconds".to_owned()),
                &cache::DISK_IO_LATENCY_BUCKETS,
            )?;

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
        let handle = self.into_prometheus_builder()?.install_recorder()?;
        if PROMETHEUS_HANDLE.set(Some(handle.clone())).is_ok() {
            spawn_upkeep(handle);
        }
        describe();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn build_recorder(
        self,
    ) -> eyre::Result<metrics_exporter_prometheus::PrometheusRecorder> {
        Ok(self.into_prometheus_builder()?.build_recorder())
    }
}

/// Registers descriptions and units for all `cachey_*` and `process_*` metrics with the currently
/// installed [`metrics`] recorder.
///
/// Embedders installing their own [`metrics`] recorder instead of calling
/// [`MetricsBuilder::install`] should call `describe()` once after installing the recorder and call
/// [`crate::service::CacheyService::observe_metrics`] before each scrape.
pub fn describe() {
    service::metrics::describe();
    cache::describe_metrics();
    PROCESS_COLLECTOR.describe();
}

pub(crate) fn ensure_installed() {
    PROMETHEUS_HANDLE.get_or_init(|| {
        let builder = builder().into_prometheus_builder().ok()?;
        let handle = builder.install_recorder().ok();
        describe();
        if let Some(handle) = &handle {
            spawn_upkeep(handle.clone());
        }
        handle
    });
}

pub(crate) fn observe_process_metrics() {
    PROCESS_COLLECTOR.collect();
}

pub(crate) fn render() -> Bytes {
    ensure_installed();
    if let Some(handle) = PROMETHEUS_HANDLE.get().and_then(Option::as_ref) {
        Bytes::from(handle.render())
    } else {
        if !WARNED_EXTERNAL_RECORDER.swap(true, Ordering::Relaxed) {
            warn!(
                "Cachey Prometheus exporter is not installed because another metrics recorder \
                 was already set; /metrics returns empty bytes (call \
                 CacheyService::observe_metrics() and render from your own exporter instead)"
            );
        }
        Bytes::new()
    }
}

#[cfg(test)]
mod tests {
    use super::{builder, describe};

    #[test]
    fn custom_histogram_buckets_and_cachey_descriptions_render_in_isolated_recorder() {
        let recorder = builder()
            .with_histogram_buckets("custom_op_duration_seconds", [0.0001, 0.001, 0.01])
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
            text.contains(r#"cachey_fetch_request_entries_bucket{kind="k",le="2"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"cachey_fetch_request_entries_bucket{kind="k",le="4"} 1"#),
            "{text}"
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
