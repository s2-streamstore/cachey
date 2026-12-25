use std::path::Path;

use bytesize::MIB;
use eyre::WrapErr as _;
use serde::{Deserialize, Serialize};

use crate::{
    object_store::{DEFAULT_REPLICA_LOCALITY_MARGIN, DownloadLimits, ReplicaLimits},
    service::PAGE_SIZE,
};

const SHORT_BODY_DOMAIN: u64 = 2000;
const SHORT_BODY_LENGTH_DOMAIN: u64 = 2001;
const OBJECT_AGE_DOMAIN: u64 = 2002;
const CANCEL_DOMAIN: u64 = 2003;
const PRIORITY_DOMAIN: u64 = 2004;
const ARRIVAL_DOMAIN: u64 = 2005;
const PPM: u32 = 1_000_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Replica {
    pub headers_ms: u64,
    /// Models a server buffering the response before headers.
    pub headers_ms_per_mib: f64,
    pub body_ms: u64,
    pub body_ms_per_mib: f64,
    pub slots: u32,
    pub queue: u32,
    /// Without it, objects never cool.
    pub hot_cache: Option<HotCache>,
}

/// S3 Standard's cache, which keeps large objects for less time.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HotCache {
    /// An object stays hot while its age times its size in MiB is below this.
    pub hot_mib_ms: u64,
    /// Time a cold object adds before headers. Every copy of a cold read waits for the
    /// first copy's fetch, so a later copy gets headers no sooner.
    pub cold_headers_ms: u64,
}

impl Default for Replica {
    fn default() -> Self {
        Self {
            headers_ms: 3,
            headers_ms_per_mib: 0.0,
            body_ms: 0,
            body_ms_per_mib: 0.0,
            slots: 1024,
            queue: 1024,
            hot_cache: None,
        }
    }
}

impl Replica {
    /// The time a read adds before headers if its object is cold.
    pub fn cold_headers_ms(&self, age_ms: Option<u64>, body_bytes: usize) -> Option<u64> {
        let cache = self.hot_cache.as_ref()?;
        (u128::from(age_ms?) * body_bytes as u128 > u128::from(cache.hot_mib_ms) * u128::from(MIB))
            .then_some(cache.cold_headers_ms)
    }

    pub fn headers_ms(&self, body_bytes: usize) -> f64 {
        self.headers_ms as f64 + self.headers_ms_per_mib * body_bytes as f64 / MIB as f64
    }

    pub fn body_ms(&self, body_bytes: usize) -> f64 {
        self.body_ms as f64 + self.body_ms_per_mib * body_bytes as f64 / MIB as f64
    }

    pub fn read_ms(&self, body_bytes: usize) -> u64 {
        self.headers_ms(body_bytes).round() as u64 + self.body_ms(body_bytes).round() as u64
    }
}

/// Short responses for object tails or exact-range reads.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShortBody {
    pub bytes: usize,
    /// Exclusive upper bound; omit for a fixed size.
    pub max_bytes: Option<usize>,
    /// Sample sizes uniformly in log space; otherwise sample uniformly in bytes.
    #[serde(default)]
    pub log_uniform: bool,
    pub probability_ppm: u32,
}

/// Ages of the objects that reads target, sampled uniformly in log space.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectAges {
    pub min_ms: u64,
    pub max_ms: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FaultKind {
    ServiceError,
    BodyError,
    Missing,
    HeaderStall,
    BodyStall,
    Slow,
    Overload,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Fault {
    pub start_ms: u64,
    pub end_ms: u64,
    pub replicas: Vec<usize>,
    pub kind: FaultKind,
    pub probability_ppm: u32,
    pub correlated: bool,
    pub first_sdk_attempt_only: bool,
    pub duration_ms: u64,
    pub clock_at_arrival: bool,
}

impl Default for Fault {
    fn default() -> Self {
        Self {
            start_ms: 2000,
            end_ms: 8000,
            replicas: vec![0],
            kind: FaultKind::BodyError,
            probability_ppm: 1_000_000,
            correlated: false,
            first_sdk_attempt_only: false,
            duration_ms: 20_000,
            clock_at_arrival: true,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    #[default]
    Streaming,
    Buffered,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArrivalPattern {
    #[default]
    Periodic,
    /// Independent uniform timestamps in `[0, duration_ms)` per batch (conditioned Poisson
    /// process with `reads()` total arrivals and exponential inter-batch spacing).
    Poisson,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    pub delivery: Delivery,
    pub arrival_pattern: ArrivalPattern,
    pub duration_ms: u64,
    pub interval_ms: u64,
    /// Reads arriving together at each interval.
    pub burst: u32,
    pub warmup_per_replica: u32,
    pub body_bytes: usize,
    pub short_body: Option<ShortBody>,
    pub request_bytes: Option<u64>,
    pub object_ages: Option<ObjectAges>,
    pub chunks: u32,
    pub jitter_percent: u32,
    pub replicas: Vec<Replica>,
    pub faults: Vec<Fault>,
    pub replica_timeout_ms: u64,
    pub download_timeout_ms: u64,
    pub hedge_percent: u8,
    pub replica_locality_margin_ms: u64,
    pub max_inflight_requests: u32,
    pub max_inflight_bytes: u64,
    pub high_priority_reserve_percent: u8,
    pub high_priority_ppm: u32,
    pub sdk_attempts: u32,
    pub sdk_backoff_ms: u64,
    pub cancellation_lag_ms: u64,
    pub cancel_read_after_ms: Option<u64>,
    pub cancel_probability_ppm: u32,
    pub replica_max_requests: Option<u32>,
    pub replica_max_bytes: Option<u64>,
    pub replica_per_request_overhead_bytes: u64,
}

impl Default for Scenario {
    fn default() -> Self {
        Self {
            name: String::new(),
            delivery: Delivery::Streaming,
            arrival_pattern: ArrivalPattern::Periodic,
            duration_ms: 12_000,
            interval_ms: 20,
            burst: 1,
            warmup_per_replica: 16,
            body_bytes: 1024,
            short_body: None,
            request_bytes: None,
            object_ages: None,
            chunks: 4,
            jitter_percent: 0,
            replicas: vec![
                Replica::default(),
                Replica {
                    headers_ms: 5,
                    ..Replica::default()
                },
                Replica {
                    headers_ms: 6,
                    ..Replica::default()
                },
            ],
            faults: vec![],
            replica_timeout_ms: 5000,
            download_timeout_ms: 10_000,
            hedge_percent: 0,
            replica_locality_margin_ms: DEFAULT_REPLICA_LOCALITY_MARGIN.as_millis() as u64,
            max_inflight_requests: 1024,
            max_inflight_bytes: 1024 * 1024 * 1024,
            high_priority_reserve_percent: 0,
            high_priority_ppm: 0,
            sdk_attempts: 1,
            sdk_backoff_ms: 10,
            cancellation_lag_ms: 0,
            cancel_read_after_ms: None,
            cancel_probability_ppm: PPM,
            replica_max_requests: None,
            replica_max_bytes: None,
            replica_per_request_overhead_bytes: 0,
        }
    }
}

impl Scenario {
    pub fn validate(&self) -> eyre::Result<()> {
        eyre::ensure!(
            !self.name.is_empty() && self.interval_ms > 0 && self.duration_ms > 0 && self.burst > 0,
            "invalid arrival schedule"
        );
        eyre::ensure!(
            self.body_bytes > 0
                && self.body_bytes as u64 <= PAGE_SIZE
                && self.chunks > 0
                && self.short_body.as_ref().is_none_or(|short| {
                    short.bytes > 0
                        && short.bytes < self.body_bytes
                        && short
                            .max_bytes
                            .is_none_or(|max| max > short.bytes && max <= self.body_bytes)
                        && short.probability_ppm <= PPM
                }),
            "invalid body shape"
        );
        eyre::ensure!(
            !self.replicas.is_empty() && self.replicas.iter().all(|replica| replica.slots > 0),
            "invalid replica capacity"
        );
        eyre::ensure!(
            self.replicas
                .iter()
                .all(|replica| replica.headers_ms_per_mib >= 0.0 && replica.body_ms_per_mib >= 0.0),
            "negative replica latency"
        );
        eyre::ensure!(
            self.object_ages
                .as_ref()
                .is_none_or(|ages| ages.min_ms > 0 && ages.max_ms > ages.min_ms),
            "invalid object ages"
        );
        eyre::ensure!(
            self.object_ages.is_some()
                || self
                    .replicas
                    .iter()
                    .all(|replica| replica.hot_cache.is_none()),
            "a replica with a hot cache needs object ages"
        );
        eyre::ensure!(
            self.sdk_attempts > 0 && self.jitter_percent <= 100,
            "invalid SDK or latency configuration"
        );
        eyre::ensure!(
            self.sdk_attempts == 1 || self.delivery == Delivery::Streaming,
            "SDK retries require a streaming S3 response"
        );
        for fault in &self.faults {
            eyre::ensure!(
                fault.start_ms < fault.end_ms
                    && fault.probability_ppm <= PPM
                    && fault
                        .replicas
                        .iter()
                        .all(|index| *index < self.replicas.len()),
                "invalid fault"
            );
        }
        eyre::ensure!(
            self.request_bytes
                .is_none_or(|bytes| bytes >= self.body_bytes as u64 && bytes <= PAGE_SIZE),
            "requested range must cover the response and fit a cache page"
        );
        eyre::ensure!(
            self.cancel_probability_ppm <= PPM && self.high_priority_ppm <= PPM,
            "probability exceeds 1_000_000 ppm"
        );
        let limits = self.limits();
        limits.validate()?;
        eyre::ensure!(
            limits.normal_max_requests() >= 1 && limits.normal_max_bytes() > 0,
            "normal-priority reserve leaves no capacity for normal traffic"
        );
        if let Some(replica_limits) = self.replica_limits() {
            replica_limits.validate()?;
        }
        Ok(())
    }

    pub fn replica_limits(&self) -> Option<ReplicaLimits> {
        let limits = ReplicaLimits {
            max_inflight_requests: self.replica_max_requests,
            max_inflight_bytes: self.replica_max_bytes,
            per_request_overhead_bytes: self.replica_per_request_overhead_bytes,
        };
        limits.is_enabled().then_some(limits)
    }

    pub fn limits(&self) -> DownloadLimits {
        DownloadLimits {
            replica_timeout: std::time::Duration::from_millis(self.replica_timeout_ms),
            download_timeout: std::time::Duration::from_millis(self.download_timeout_ms),
            hedge_budget_percent: self.hedge_percent,
            max_inflight_requests: self.max_inflight_requests,
            max_inflight_bytes: self.max_inflight_bytes,
            high_priority_reserve_percent: self.high_priority_reserve_percent,
        }
    }

    pub fn read_cancel_after_ms(&self, seed: u64, read: u64) -> Option<u64> {
        self.cancel_read_after_ms.filter(|_| {
            self.cancel_probability_ppm == PPM
                || occurs(
                    draw(seed, read, 0, 0, 0, CANCEL_DOMAIN),
                    self.cancel_probability_ppm,
                )
        })
    }

    pub fn read_is_high_priority(&self, seed: u64, read: u64) -> bool {
        self.high_priority_ppm > 0
            && occurs(
                draw(seed, read, 0, 0, 0, PRIORITY_DOMAIN),
                self.high_priority_ppm,
            )
    }

    pub fn read_body_bytes(&self, seed: u64, read: u64) -> usize {
        match &self.short_body {
            Some(short)
                if occurs(
                    draw(seed, read, 0, 0, 0, SHORT_BODY_DOMAIN),
                    short.probability_ppm,
                ) =>
            {
                short.max_bytes.map_or(short.bytes, |max| {
                    let value = draw(seed, read, 0, 0, 0, SHORT_BODY_LENGTH_DOMAIN);
                    if short.log_uniform {
                        (log_uniform(value, short.bytes as f64, max as f64) as usize)
                            .clamp(short.bytes, max - 1)
                    } else {
                        short.bytes + (value % (max - short.bytes) as u64) as usize
                    }
                })
            }
            _ => self.body_bytes,
        }
    }

    pub fn read_age_ms(&self, seed: u64, read: u64) -> Option<u64> {
        self.object_ages.as_ref().map(|ages| {
            let value = draw(seed, read, 0, 0, 0, OBJECT_AGE_DOMAIN);
            log_uniform(value, ages.min_ms as f64, ages.max_ms as f64) as u64
        })
    }

    /// A fixed page when `request_bytes` is set, otherwise exactly the response.
    pub fn read_request_bytes(&self, seed: u64, read: u64) -> u64 {
        self.request_bytes
            .unwrap_or_else(|| self.read_body_bytes(seed, read) as u64)
    }

    pub fn reads(&self) -> usize {
        self.duration_ms.div_ceil(self.interval_ms) as usize * self.burst as usize
    }

    pub fn arrival_us(&self, seed: u64, read: u64) -> u64 {
        let batch = read / u64::from(self.burst);
        match self.arrival_pattern {
            ArrivalPattern::Periodic => batch * self.interval_ms * 1000,
            ArrivalPattern::Poisson => {
                let span_us = self.duration_ms.saturating_mul(1000);
                draw(seed, batch, 0, 0, 0, ARRIVAL_DOMAIN) % span_us
            }
        }
    }
}

pub fn scenarios() -> Vec<Scenario> {
    serde_json::from_str(include_str!("../../../tests/scenarios/replica_reads.json"))
        .expect("valid checked-in scenarios")
}

pub fn campaign_scenarios() -> eyre::Result<Vec<Scenario>> {
    match std::env::var_os("CACHEY_SIM_FIXTURES") {
        Some(path) if !path.is_empty() => {
            let content = std::fs::read_to_string(Path::new(&path)).with_context(|| {
                format!(
                    "failed to read CACHEY_SIM_FIXTURES from {}",
                    path.to_string_lossy()
                )
            })?;
            serde_json::from_str(&content).with_context(|| {
                format!(
                    "failed to parse CACHEY_SIM_FIXTURES from {}",
                    path.to_string_lossy()
                )
            })
        }
        _ => Ok(scenarios()),
    }
}

pub fn mix(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub fn draw(
    seed: u64,
    read: u64,
    replica: usize,
    invocation: u32,
    attempt: u32,
    domain: u64,
) -> u64 {
    mix(seed
        ^ mix(read)
        ^ mix(replica as u64 + 100)
        ^ mix(u64::from(invocation) + 200)
        ^ mix(u64::from(attempt) + 300)
        ^ mix(domain))
}

fn log_uniform(draw: u64, low: f64, high: f64) -> f64 {
    let fraction = (draw >> 11) as f64 / (1_u64 << 53) as f64;
    low * (high / low).powf(fraction)
}

/// Whether a draw falls within a probability given in parts per million.
pub fn occurs(draw: u64, probability_ppm: u32) -> bool {
    draw % u64::from(PPM) < u64::from(probability_ppm)
}
