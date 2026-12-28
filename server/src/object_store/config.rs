use std::time::Duration;

#[cfg(feature = "s3")]
use aws_sdk_s3::config::{retry::RetryConfig, timeout::TimeoutConfig};

use crate::types::{DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT, normal_priority_cap};

/// Default minimum latency margin applied to non-preferred replicas (after the first).
///
/// Peers are evaluated with a locality penalty of `max(latency / 2, margin)`. At 3 ms this
/// preserves pure 1.5× routing for peers above 6 ms (such as S3 Standard and typical S3 Express
/// reads) while preventing minor sub-millisecond or low-millisecond jitter from drifting reads
/// cross-AZ on fast stores.
pub const DEFAULT_REPLICA_LOCALITY_MARGIN: Duration = Duration::from_millis(3);

#[derive(Debug, Clone, Copy)]
pub struct DownloadLimits {
    /// Shared timeout for a download's copies to one replica, from first admission through
    /// validation.
    pub replica_timeout: Duration,
    /// Maximum duration of a download across replica selection and fallback.
    pub download_timeout: Duration,
    /// Hedge credits earned per successful download, as a percentage (0–100).
    pub hedge_budget_percent: u8,
    /// Active copy limit. Copies smaller than `max_inflight_bytes / max_inflight_requests`
    /// reach it before the memory limit.
    pub max_inflight_requests: u32,
    /// Requested body bytes reserved by active backend requests, separate from the cache.
    pub max_inflight_bytes: u64,
    /// Percentage of download capacity reserved for [`Priority::High`](crate::types::Priority::High)
    /// backends when both priority classes are registered (0–99).
    pub high_priority_reserve_percent: u8,
}

impl Default for DownloadLimits {
    fn default() -> Self {
        Self {
            replica_timeout: Duration::from_secs(5),
            download_timeout: Duration::from_secs(10),
            hedge_budget_percent: 5,
            max_inflight_requests: 1024,
            max_inflight_bytes: 1024 * 1024 * 1024,
            high_priority_reserve_percent: DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DownloadPolicy {
    pub replica_timeout: Duration,
    pub download_timeout: Duration,
    pub hedge_budget_percent: u8,
    pub replica_locality_margin: Duration,
}

impl Default for DownloadPolicy {
    fn default() -> Self {
        DownloadLimits::default().policy()
    }
}

impl DownloadPolicy {
    pub(super) fn replica_share(self, replicas: usize) -> Duration {
        self.download_timeout / u32::try_from(replicas).unwrap_or(u32::MAX)
    }

    pub(crate) fn validate(self) -> eyre::Result<()> {
        eyre::ensure!(
            !self.replica_timeout.is_zero(),
            "replica timeout must be positive"
        );
        eyre::ensure!(
            !self.download_timeout.is_zero(),
            "download timeout must be positive"
        );
        eyre::ensure!(
            self.hedge_budget_percent <= 100,
            "hedge budget must be between 0 and 100 percent"
        );
        eyre::ensure!(
            std::time::Instant::now()
                .checked_add(self.download_timeout)
                .is_some(),
            "download timeout exceeds the clock's supported range"
        );
        Ok(())
    }
}

/// Optional per-replica download admission limits for a backend.
///
/// Caps concurrent active copies and reserved bytes (expected body bytes plus
/// [`per_request_overhead_bytes`](Self::per_request_overhead_bytes)) to each individual replica,
/// independently of [`DownloadLimits`] (which bounds process-wide download memory and concurrency
/// across all backends).
///
/// When a request omits `C0-Object-Size`, Cachey admits paged reads at `PAGE_SIZE` (16 MiB). A
/// backend configuring `max_inflight_bytes` below `PAGE_SIZE + per_request_overhead_bytes` must
/// require a bounded `C0-Object-Size` in [`Backend::prepare_request`](super::Backend::prepare_request);
/// otherwise unsized page reads fail immediately with
/// [`DownloadError::AdmissionExhausted`](super::DownloadError::AdmissionExhausted).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaLimits {
    /// Maximum concurrent active copies to any single replica (`None` = unlimited beyond global).
    pub max_inflight_requests: Option<u32>,
    /// Maximum bytes (expected body + overhead) reserved by active copies to any single replica
    /// (`None` = unlimited beyond global).
    pub max_inflight_bytes: Option<u64>,
    /// Fixed per-copy byte overhead charged against [`max_inflight_bytes`](Self::max_inflight_bytes)
    /// alongside expected body bytes (e.g., transport stream window and framing). Does not charge
    /// global [`DownloadLimits::max_inflight_bytes`].
    pub per_request_overhead_bytes: u64,
}

impl ReplicaLimits {
    #[must_use]
    pub(crate) const fn is_enabled(self) -> bool {
        self.max_inflight_requests.is_some() || self.max_inflight_bytes.is_some()
    }

    #[must_use]
    pub(crate) const fn charge_bytes(self, body_bytes: u64) -> u64 {
        body_bytes.saturating_add(self.per_request_overhead_bytes)
    }

    pub(crate) fn validate(self) -> eyre::Result<()> {
        if let Some(max_requests) = self.max_inflight_requests {
            eyre::ensure!(
                max_requests > 0,
                "per-replica max_inflight_requests must be positive"
            );
        }
        if let Some(max_bytes) = self.max_inflight_bytes {
            eyre::ensure!(
                max_bytes > 0 && i64::try_from(max_bytes).is_ok(),
                "per-replica max_inflight_bytes must be positive and fit in a signed 64-bit integer"
            );
            eyre::ensure!(
                max_bytes > self.per_request_overhead_bytes,
                "per-replica max_inflight_bytes ({max_bytes}) must exceed per_request_overhead_bytes ({})",
                self.per_request_overhead_bytes,
            );
        } else {
            eyre::ensure!(
                self.per_request_overhead_bytes == 0,
                "per_request_overhead_bytes requires per-replica max_inflight_bytes"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DownloadPolicyOverrides {
    pub replica_timeout: Option<Duration>,
    pub download_timeout: Option<Duration>,
    pub hedge_budget_percent: Option<u8>,
    pub replica_locality_margin: Option<Duration>,
    pub replica_limits: Option<ReplicaLimits>,
}

impl DownloadPolicyOverrides {
    pub(crate) fn apply(self, base: DownloadPolicy) -> DownloadPolicy {
        DownloadPolicy {
            replica_timeout: self.replica_timeout.unwrap_or(base.replica_timeout),
            download_timeout: self.download_timeout.unwrap_or(base.download_timeout),
            hedge_budget_percent: self
                .hedge_budget_percent
                .unwrap_or(base.hedge_budget_percent),
            replica_locality_margin: self
                .replica_locality_margin
                .unwrap_or(base.replica_locality_margin),
        }
    }
}

impl DownloadLimits {
    pub(crate) fn policy(self) -> DownloadPolicy {
        DownloadPolicy {
            replica_timeout: self.replica_timeout,
            download_timeout: self.download_timeout,
            hedge_budget_percent: self.hedge_budget_percent,
            replica_locality_margin: DEFAULT_REPLICA_LOCALITY_MARGIN,
        }
    }

    pub(crate) fn normal_max_bytes(self) -> u64 {
        normal_priority_cap(self.max_inflight_bytes, self.high_priority_reserve_percent)
    }

    pub(crate) fn normal_max_requests(self) -> u32 {
        normal_priority_cap(
            u64::from(self.max_inflight_requests),
            self.high_priority_reserve_percent,
        ) as u32
    }

    pub(crate) fn validate(self) -> eyre::Result<()> {
        eyre::ensure!(
            self.max_inflight_requests > 0,
            "max_inflight_requests must be positive"
        );
        eyre::ensure!(
            self.max_inflight_bytes > 0 && i64::try_from(self.max_inflight_bytes).is_ok(),
            "max_inflight_bytes must be positive and fit in a signed 64-bit integer"
        );
        eyre::ensure!(
            self.high_priority_reserve_percent < 100,
            "high_priority_reserve_percent must be between 0 and 99"
        );
        self.policy().validate()
    }
}

/// S3 request overrides parsed from `C0-Config`. Omitted fields use the SDK client settings.
#[cfg(feature = "s3")]
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct S3RequestConfig {
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
    pub operation_timeout: Option<Duration>,
    pub operation_attempt_timeout: Option<Duration>,
    pub max_attempts: Option<u32>,
    pub initial_backoff: Option<Duration>,
    pub max_backoff: Option<Duration>,
    pub force_path_style: Option<bool>,
}

#[cfg(feature = "s3")]
impl std::str::FromStr for S3RequestConfig {
    type Err = &'static str;

    fn from_str(header: &str) -> Result<Self, Self::Err> {
        let duration = |value: &str| {
            value
                .parse::<u64>()
                .map(Duration::from_millis)
                .map_err(|_| "Invalid duration value in C0-Config header")
        };
        let mut config = Self::default();
        for pair in header.split_whitespace() {
            let (key, value) = pair
                .split_once('=')
                .ok_or("Malformed C0-Config header: missing '=' in key-value pair")?;
            match key {
                "ct" => config.connect_timeout = Some(duration(value)?),
                "rt" => config.read_timeout = Some(duration(value)?),
                "ot" => config.operation_timeout = Some(duration(value)?),
                "oat" => config.operation_attempt_timeout = Some(duration(value)?),
                "ma" => {
                    let attempts = value
                        .parse()
                        .map_err(|_| "Invalid value for ma in C0-Config header")?;
                    if !(1..=Self::MAX_ATTEMPTS).contains(&attempts) {
                        return Err("ma in C0-Config header must be between 1 and 16");
                    }
                    config.max_attempts = Some(attempts);
                }
                "ib" => config.initial_backoff = Some(duration(value)?),
                "mb" => config.max_backoff = Some(duration(value)?),
                "fps" => {
                    config.force_path_style = Some(
                        value
                            .parse()
                            .map_err(|_| "Invalid value for fps in C0-Config header")?,
                    );
                }
                _ => {}
            }
        }
        Ok(config)
    }
}

#[cfg(feature = "s3")]
impl S3RequestConfig {
    pub const MAX_ATTEMPTS: u32 = 16;

    #[must_use]
    pub fn is_noop(&self) -> bool {
        self == &Self::default()
    }

    #[must_use]
    pub(super) fn single_attempt(&self) -> Self {
        Self {
            max_attempts: Some(1),
            ..self.clone()
        }
    }

    fn has_retry_overrides(&self) -> bool {
        self.max_attempts.is_some() || self.initial_backoff.is_some() || self.max_backoff.is_some()
    }

    #[must_use]
    pub fn merged_timeout_config(&self, base: Option<&TimeoutConfig>) -> Option<TimeoutConfig> {
        let mut builder = TimeoutConfig::builder();

        if let Some(connect_timeout) = self.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }
        if let Some(read_timeout) = self.read_timeout {
            builder = builder.read_timeout(read_timeout);
        }
        if let Some(timeout) = self.operation_timeout {
            builder = builder.operation_timeout(timeout);
        }
        if let Some(attempt_timeout) = self.operation_attempt_timeout {
            builder = builder.operation_attempt_timeout(attempt_timeout);
        }

        let mut config = builder.build();
        if !config.has_timeouts() {
            return None;
        }
        if let Some(base) = base {
            config.take_defaults_from(base);
        }
        Some(config)
    }

    #[must_use]
    pub fn merged_retry_config(&self, base: Option<&RetryConfig>) -> Option<RetryConfig> {
        if !self.has_retry_overrides() {
            return None;
        }

        let mut config = base.cloned().unwrap_or_else(RetryConfig::standard);

        if let Some(max_attempts) = self.max_attempts {
            config = config.with_max_attempts(max_attempts.clamp(1, Self::MAX_ATTEMPTS));
        }
        if let Some(initial_backoff) = self.initial_backoff {
            config = config.with_initial_backoff(initial_backoff);
        }
        if let Some(max_backoff) = self.max_backoff {
            config = config.with_max_backoff(max_backoff);
        }

        Some(config)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[cfg(feature = "s3")]
    mod s3 {
        use std::time::Duration;

        use aws_sdk_s3::config::{retry::RetryConfig, timeout::TimeoutConfig};

        use super::super::S3RequestConfig;

        #[test]
        fn c0_config_preserves_unspecified_settings() {
            assert_eq!(
                "ct=1000".parse::<S3RequestConfig>().unwrap(),
                S3RequestConfig {
                    connect_timeout: Some(Duration::from_secs(1)),
                    ..S3RequestConfig::default()
                }
            );
        }

        #[test]
        fn c0_config_parses_settings_and_ignores_unknown_keys() {
            let config =
                "ct=1000 rt=2000 ot=3000 oat=1500 unknown=123 ib=100 mb=5000 ma=3 fps=true"
                    .parse::<S3RequestConfig>()
                    .unwrap();
            assert_eq!(
                config,
                S3RequestConfig {
                    connect_timeout: Some(Duration::from_secs(1)),
                    read_timeout: Some(Duration::from_secs(2)),
                    operation_timeout: Some(Duration::from_secs(3)),
                    operation_attempt_timeout: Some(Duration::from_millis(1500)),
                    initial_backoff: Some(Duration::from_millis(100)),
                    max_backoff: Some(Duration::from_secs(5)),
                    max_attempts: Some(3),
                    force_path_style: Some(true),
                }
            );
        }

        #[test]
        fn c0_config_rejects_invalid_headers() {
            for (value, message) in [
                (
                    "ct1000",
                    "Malformed C0-Config header: missing '=' in key-value pair",
                ),
                ("ct=invalid", "Invalid duration value in C0-Config header"),
                ("ma=invalid", "Invalid value for ma in C0-Config header"),
                ("ma=0", "ma in C0-Config header must be between 1 and 16"),
                ("ma=17", "ma in C0-Config header must be between 1 and 16"),
                (
                    "ma=4294967295",
                    "ma in C0-Config header must be between 1 and 16",
                ),
                ("fps=1", "Invalid value for fps in C0-Config header"),
            ] {
                assert_eq!(value.parse::<S3RequestConfig>().unwrap_err(), message);
            }
        }

        #[test]
        fn c0_config_accepts_max_attempts_bounds() {
            for max_attempts in [1, S3RequestConfig::MAX_ATTEMPTS] {
                let config = format!("ma={max_attempts}")
                    .parse::<S3RequestConfig>()
                    .unwrap();
                assert_eq!(config.max_attempts, Some(max_attempts));
            }
        }

        #[test]
        fn timeout_overrides_preserve_disabled_and_inherited_settings() {
            let base = TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(10))
                .disable_read_timeout()
                .operation_timeout(Duration::from_mins(1))
                .build();
            let request = S3RequestConfig {
                connect_timeout: Some(Duration::ZERO),
                ..S3RequestConfig::default()
            };

            let mut merged = request
                .merged_timeout_config(Some(&base))
                .expect("timeout overrides are set");
            merged.take_defaults_from(
                &TimeoutConfig::builder()
                    .read_timeout(Duration::from_secs(30))
                    .operation_attempt_timeout(Duration::from_secs(20))
                    .build(),
            );

            assert_eq!(merged.connect_timeout(), Some(Duration::ZERO));
            assert_eq!(merged.read_timeout(), None);
            assert_eq!(merged.operation_timeout(), Some(Duration::from_mins(1)));
            assert_eq!(
                merged.operation_attempt_timeout(),
                Some(Duration::from_secs(20))
            );
        }

        #[test]
        fn merged_timeout_config_without_timeout_overrides_is_none() {
            let request = S3RequestConfig {
                max_attempts: Some(5),
                ..S3RequestConfig::default()
            };

            assert!(request.merged_timeout_config(None).is_none());
            let base = TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(10))
                .build();
            assert!(request.merged_timeout_config(Some(&base)).is_none());
        }

        #[test]
        fn merged_retry_config_preserves_unset_base_fields() {
            let base = RetryConfig::standard()
                .with_max_attempts(7)
                .with_initial_backoff(Duration::from_millis(250))
                .with_max_backoff(Duration::from_mins(1));
            let request = S3RequestConfig {
                max_attempts: Some(5),
                ..S3RequestConfig::default()
            };

            let merged = request
                .merged_retry_config(Some(&base))
                .expect("retry overrides are set");

            assert_eq!(merged.max_attempts(), 5);
            assert_eq!(merged.initial_backoff(), Duration::from_millis(250));
            assert_eq!(merged.max_backoff(), Duration::from_mins(1));
        }

        #[test]
        fn merged_retry_config_without_base_uses_standard_defaults() {
            let request = S3RequestConfig {
                max_attempts: Some(9),
                ..S3RequestConfig::default()
            };

            let merged = request
                .merged_retry_config(None)
                .expect("retry overrides are set");

            assert_eq!(merged.max_attempts(), 9);
            assert_eq!(merged.initial_backoff(), Duration::from_secs(1));
            assert_eq!(merged.max_backoff(), Duration::from_secs(20));
        }

        #[test]
        fn merged_retry_config_without_retry_overrides_is_none() {
            let request = S3RequestConfig {
                connect_timeout: Some(Duration::from_secs(5)),
                ..S3RequestConfig::default()
            };

            assert!(request.merged_retry_config(None).is_none());
        }

        #[test]
        fn merged_retry_config_clamps_max_attempts() {
            for (requested, expected) in [
                (0, 1),
                (1, 1),
                (S3RequestConfig::MAX_ATTEMPTS, S3RequestConfig::MAX_ATTEMPTS),
                (
                    S3RequestConfig::MAX_ATTEMPTS + 1,
                    S3RequestConfig::MAX_ATTEMPTS,
                ),
                (u32::MAX, S3RequestConfig::MAX_ATTEMPTS),
            ] {
                let request = S3RequestConfig {
                    max_attempts: Some(requested),
                    ..S3RequestConfig::default()
                };
                let merged = request
                    .merged_retry_config(None)
                    .expect("retry overrides are set");
                assert_eq!(merged.max_attempts(), expected, "{requested}");
            }
        }
    }

    #[test]
    fn download_policy_overrides_apply_replica_locality_margin() {
        let base = super::DownloadPolicy::default();
        assert_eq!(
            base.replica_locality_margin,
            super::DEFAULT_REPLICA_LOCALITY_MARGIN
        );

        let inherited = super::DownloadPolicyOverrides::default().apply(base);
        assert_eq!(inherited, base);

        for margin in [Duration::ZERO, Duration::from_millis(10), Duration::MAX] {
            let overridden = super::DownloadPolicyOverrides {
                replica_locality_margin: Some(margin),
                ..super::DownloadPolicyOverrides::default()
            }
            .apply(base);
            assert_eq!(overridden.replica_locality_margin, margin);
            assert_eq!(overridden.replica_timeout, base.replica_timeout);
            assert_eq!(overridden.download_timeout, base.download_timeout);
            assert_eq!(overridden.hedge_budget_percent, base.hedge_budget_percent);
            overridden.validate().expect("valid overridden policy");
        }
    }
}
