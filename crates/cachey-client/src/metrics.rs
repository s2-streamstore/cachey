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
        Self {
            #[cfg(feature = "metrics")]
            success_latency: metrics::histogram!(
                "cachey_fetch_success_latency_seconds",
                "kind" => kind.clone()
            ),
            #[cfg(feature = "metrics")]
            retry_count: metrics::counter!(
                "cachey_fetch_retries_total",
                "kind" => kind.clone()
            ),
            #[cfg(feature = "metrics")]
            failure_count: metrics::counter!(
                "cachey_fetch_failures_total",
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
    pub(crate) fn new(pool_name: &'static str) -> Self {
        Self {
            #[cfg(feature = "metrics")]
            dial_count: metrics::counter!("cachey_pool_dials_total", "pool" => pool_name),
            #[cfg(feature = "metrics")]
            dial_failure_count: metrics::counter!(
                "cachey_pool_dial_failures_total",
                "pool" => pool_name
            ),
            #[cfg(feature = "metrics")]
            same_endpoint_retry_count: metrics::counter!(
                "cachey_pool_same_endpoint_retries_total",
                "pool" => pool_name
            ),
            #[cfg(feature = "metrics")]
            ready_connections: metrics::gauge!(
                "cachey_pool_ready_connections",
                "pool" => pool_name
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

    pub(crate) fn set_ready_connections(&self, count: usize) {
        #[cfg(feature = "metrics")]
        self.ready_connections.set(count as f64);
    }
}
