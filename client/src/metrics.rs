#![cfg_attr(
    not(feature = "metrics"),
    expect(
        unused_variables,
        clippy::unused_self,
        clippy::needless_pass_by_value,
        reason = "methods are no-ops when the metrics feature is disabled"
    )
)]

use std::{borrow::Cow, time::Duration};

use cachey_common::Priority;

/// 1, 2.5, and 5 per decade, from sub-millisecond RAM hits to multi-second origin fills.
const LATENCY_BUCKETS: [f64; 15] = [
    0.000_25, 0.000_5, 0.001, 0.002_5, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
    10.0,
];

/// Recommended Prometheus histogram bucket boundaries for all histograms recorded by
/// `cachey-client`, as `(metric_name, buckets)` pairs.
pub const HISTOGRAMS: &[(&str, &[f64])] = &[(
    "cachey_client_fetch_success_latency_seconds",
    &LATENCY_BUCKETS,
)];

/// Registers descriptions and units for all `cachey-client` metrics with the installed `metrics`
/// recorder.
///
/// No-op when the `metrics` feature is disabled. [`crate::CacheyClient::new`] and
/// [`crate::Profile::new`] call `describe()` automatically, so manual calls are only needed if you
/// want descriptions registered before constructing any client or profile. Install the global
/// `metrics` recorder before constructing [`crate::CacheyClient`] or [`crate::Profile`], because
/// metric handles bind on construction.
pub fn describe() {
    #[cfg(feature = "metrics")]
    {
        use metrics::Unit;

        metrics::describe_histogram!(
            "cachey_client_fetch_success_latency_seconds",
            Unit::Seconds,
            "End-to-end latency of successful Cachey fetches"
        );
        metrics::describe_counter!(
            "cachey_client_fetch_retries_total",
            Unit::Count,
            "Cachey fetch failover retries attempted on a peer endpoint"
        );
        metrics::describe_counter!(
            "cachey_client_fetch_failures_total",
            Unit::Count,
            "Cachey fetches that returned an error"
        );
        metrics::describe_counter!(
            "cachey_client_pool_dials_total",
            Unit::Count,
            "HTTP/2 connection dial attempts initiated by a Cachey client pool"
        );
        metrics::describe_counter!(
            "cachey_client_pool_dial_failures_total",
            Unit::Count,
            "Failed HTTP/2 connection dial attempts in a Cachey client pool"
        );
        metrics::describe_counter!(
            "cachey_client_pool_same_endpoint_retries_total",
            Unit::Count,
            "Transparent same-endpoint retries after stale or gracefully closed HTTP/2 connections"
        );
        metrics::describe_gauge!(
            "cachey_client_pool_ready_connections",
            Unit::Count,
            "Ready HTTP/2 connections currently held by a Cachey client pool"
        );
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ProfileMetrics {
    #[cfg(feature = "metrics")]
    success_latency: metrics::Histogram,
    #[cfg(feature = "metrics")]
    retry_count: metrics::Counter,
    #[cfg(feature = "metrics")]
    failure_count: metrics::Counter,
}

impl ProfileMetrics {
    pub(crate) fn new(kind: Cow<'static, str>) -> Self {
        describe();
        Self {
            #[cfg(feature = "metrics")]
            success_latency: metrics::histogram!(
                "cachey_client_fetch_success_latency_seconds",
                "kind" => kind.clone()
            ),
            #[cfg(feature = "metrics")]
            retry_count: metrics::counter!(
                "cachey_client_fetch_retries_total",
                "kind" => kind.clone()
            ),
            #[cfg(feature = "metrics")]
            failure_count: metrics::counter!(
                "cachey_client_fetch_failures_total",
                "kind" => kind
            ),
        }
    }

    pub(crate) fn record_success(&self, elapsed: Duration) {
        #[cfg(feature = "metrics")]
        self.success_latency.record(elapsed.as_secs_f64());
    }

    pub(crate) fn inc_retry(&self) {
        #[cfg(feature = "metrics")]
        self.retry_count.increment(1);
    }

    pub(crate) fn inc_failure(&self) {
        #[cfg(feature = "metrics")]
        self.failure_count.increment(1);
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PoolMetrics {
    #[cfg(feature = "metrics")]
    dial_count: metrics::Counter,
    #[cfg(feature = "metrics")]
    dial_failure_count: metrics::Counter,
    #[cfg(feature = "metrics")]
    same_endpoint_retry_count: metrics::Counter,
    #[cfg(feature = "metrics")]
    ready_connections: metrics::Gauge,
}

impl PoolMetrics {
    pub(crate) fn new(priority: Priority) -> Self {
        #[cfg(feature = "metrics")]
        let label = priority.as_label();
        Self {
            #[cfg(feature = "metrics")]
            dial_count: metrics::counter!("cachey_client_pool_dials_total", "priority" => label),
            #[cfg(feature = "metrics")]
            dial_failure_count: metrics::counter!(
                "cachey_client_pool_dial_failures_total",
                "priority" => label
            ),
            #[cfg(feature = "metrics")]
            same_endpoint_retry_count: metrics::counter!(
                "cachey_client_pool_same_endpoint_retries_total",
                "priority" => label
            ),
            #[cfg(feature = "metrics")]
            ready_connections: metrics::gauge!(
                "cachey_client_pool_ready_connections",
                "priority" => label
            ),
        }
    }

    pub(crate) fn inc_dial(&self) {
        #[cfg(feature = "metrics")]
        self.dial_count.increment(1);
    }

    pub(crate) fn inc_dial_failure(&self) {
        #[cfg(feature = "metrics")]
        self.dial_failure_count.increment(1);
    }

    pub(crate) fn inc_same_endpoint_retry(&self) {
        #[cfg(feature = "metrics")]
        self.same_endpoint_retry_count.increment(1);
    }

    pub(crate) fn inc_ready_connections(&self) {
        #[cfg(feature = "metrics")]
        self.ready_connections.increment(1.0);
    }

    pub(crate) fn dec_ready_connections(&self) {
        #[cfg(feature = "metrics")]
        self.ready_connections.decrement(1.0);
    }
}

#[cfg(test)]
mod tests {
    use super::HISTOGRAMS;

    #[test]
    fn histograms_table_has_valid_strictly_increasing_sub_ms_buckets() {
        assert_eq!(HISTOGRAMS.len(), 1);
        let (name, buckets) = HISTOGRAMS[0];
        assert_eq!(name, "cachey_client_fetch_success_latency_seconds");
        assert!(buckets.first().is_some_and(|&first| first < 0.001));
        let mut prev = f64::NEG_INFINITY;
        for &bound in buckets {
            assert!(bound.is_finite());
            assert!(bound > prev);
            prev = bound;
        }
    }
}
