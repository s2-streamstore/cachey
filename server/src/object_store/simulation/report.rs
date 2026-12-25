use std::collections::BTreeMap;

use serde::Serialize;

use super::{
    backend::{State, Transport},
    model::Scenario,
};
use crate::object_store::DownloadError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptKind {
    Primary,
    EarlyHedge,
    DeadlineRescue,
    Fallback,
    BodyRetry,
    SdkRetry,
}

#[derive(Debug, Default, Serialize)]
pub struct AttemptStats {
    pub attempts: usize,
    pub wins: usize,
    pub cancelled: usize,
    pub service_us: u64,
    pub cancelled_service_us: u64,
    pub post_read_service_us: u64,
    pub delivered_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Copy {
    pub read: u64,
    pub replica: usize,
    pub kind: AttemptKind,
    pub overlaps: bool,
    pub won: bool,
    pub attempts: u32,
    pub start_us: u64,
    pub end_us: u64,
}

impl Copy {
    fn attempt_kind(&self, attempt: u32) -> AttemptKind {
        if attempt > 1 {
            AttemptKind::SdkRetry
        } else {
            self.kind
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Health {
    pub replica: usize,
    pub deprioritized: bool,
    pub recovery_successes: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct Read {
    pub id: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub high_priority: bool,
    pub body_bytes: usize,
    pub completion_order: usize,
    pub arrival_us: u64,
    pub started_us: u64,
    pub end_us: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub queued_admission_timeout: bool,
    pub error: Option<String>,
    pub primary: Option<usize>,
    pub winner: Option<usize>,
    pub hedged: bool,
    /// The early hedge's phase, target, and outcome.
    pub hedge: Option<String>,
    pub health: Vec<Health>,
}

impl Read {
    pub fn latency_us(&self) -> u64 {
        self.end_us - self.arrival_us
    }
}

#[derive(Debug, Serialize)]
#[allow(clippy::struct_field_names)]
pub struct Latency {
    pub mean_us: u64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

impl Latency {
    fn new(mut values: Vec<u64>) -> Self {
        values.sort_unstable();
        let quantile = |percent: usize| {
            values
                .get((values.len() * percent).div_ceil(100).saturating_sub(1))
                .copied()
                .unwrap_or(0)
        };
        Self {
            mean_us: values
                .iter()
                .sum::<u64>()
                .checked_div(values.len() as u64)
                .unwrap_or(0),
            p50_us: quantile(50),
            p99_us: quantile(99),
            max_us: values.last().copied().unwrap_or(0),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Recovery {
    pub replica: usize,
    pub observed_impaired_us: u64,
    pub restored_us: u64,
    pub successes: u32,
}

#[derive(Debug, Serialize)]
pub struct PrioritySummary {
    pub arrivals: usize,
    pub completed: usize,
    pub instant_sheds: usize,
    pub late_admission_timeouts: usize,
    pub success_latency: Latency,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub scenario: Scenario,
    seed: u64,
    histogram_mode: &'static str,
    histogram_updates_retained: Vec<(u64, usize)>,
    pub arrivals: usize,
    pub completed: usize,
    completed_before_deadline: usize,
    pub errors: BTreeMap<String, usize>,
    pub instant_sheds: usize,
    pub late_admission_timeouts: usize,
    fault_window_arrivals: usize,
    pub fault_window_failures: usize,
    pub outside_fault_window_failures: usize,
    pub admission_wait: Latency,
    pub success_latency: Latency,
    /// Successful latency of full and short responses, in fixtures with short bodies.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    success_latency_by_response: BTreeMap<&'static str, Latency>,
    /// Per-priority breakdown, in fixtures with `high_priority_ppm > 0`.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub by_priority: BTreeMap<&'static str, PrioritySummary>,
    pub all_arrival_latency: Latency,
    copy_operations: usize,
    pub transport_attempts: usize,
    pub attempts_by_kind: BTreeMap<AttemptKind, AttemptStats>,
    pub sdk_invocations: usize,
    peak_copy_operations: usize,
    peak_copy_bytes: u64,
    pub peak_copies_by_replica: Vec<usize>,
    pub peak_bytes_by_replica: Vec<u64>,
    peak_transport_concurrency: usize,
    peak_server_concurrency: usize,
    peak_server_queue: usize,
    capacity_rejections: usize,
    pub cancelled_transports: usize,
    pub service_us: u64,
    pub post_read_service_us: u64,
    server_work_after_last_read_us: u64,
    server_drain_after_last_read_us: u64,
    requested_bytes: u64,
    produced_bytes: u64,
    delivered_bytes: u64,
    useful_bytes: u64,
    pub overlapping_reads: usize,
    /// Early hedges of successful reads by phase, target, and outcome.
    pub hedges: BTreeMap<String, usize>,
    pub primary_by_replica: Vec<usize>,
    pub wins_by_replica: Vec<usize>,
    pub recoveries: Vec<Recovery>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reads: Option<Vec<Read>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    copies: Option<Vec<Copy>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transports: Option<Vec<Transport>>,
}

/// What a simulated run recorded.
pub struct Observations<'a> {
    pub reads: Vec<Read>,
    pub copies: Vec<Copy>,
    pub peak_copies: usize,
    pub peak_bytes: u64,
    pub peak_replica_copies: Vec<usize>,
    pub peak_replica_bytes: Vec<u64>,
    pub backend: &'a State,
    pub last_read_us: u64,
    pub histograms: Vec<(u64, usize)>,
}

fn service_after(transport: &Transport, time: u64) -> u64 {
    transport.service_start_us.map_or(0, |start| {
        transport
            .server_end_us
            .unwrap()
            .saturating_sub(start.max(time))
    })
}

fn summarize_attempts(
    reads: &mut [Read],
    copies: &mut [Copy],
    transports: &[Transport],
) -> BTreeMap<AttemptKind, AttemptStats> {
    let mut by_kind = BTreeMap::<AttemptKind, AttemptStats>::new();
    for transport in transports {
        let index = transport
            .copy
            .expect("transport belongs to an admitted copy");
        let copy = &mut copies[index];
        assert_eq!(
            (transport.read, transport.replica),
            (copy.read, copy.replica)
        );
        copy.attempts += 1;
        assert_eq!(copy.attempts, transport.attempt);
        let stats = by_kind
            .entry(copy.attempt_kind(transport.attempt))
            .or_default();
        stats.attempts += 1;
        let service_us = service_after(transport, 0);
        stats.service_us += service_us;
        if transport.cancelled {
            stats.cancelled += 1;
            stats.cancelled_service_us += service_us;
        }
        stats.post_read_service_us += service_after(transport, reads[copy.read as usize].end_us);
        stats.delivered_bytes += transport.delivered_bytes;
    }
    for copy in copies {
        let read = &mut reads[copy.read as usize];
        if read.error.is_some() {
            read.hedged |= copy.overlaps;
            if copy.kind == AttemptKind::Primary {
                read.primary = Some(copy.replica);
            }
        } else if copy.overlaps {
            assert!(read.hedged);
        }
        if copy.won {
            assert_eq!(read.winner, Some(copy.replica));
            let kind = copy.attempt_kind(copy.attempts);
            by_kind.get_mut(&kind).expect("winning attempt").wins += 1;
        }
    }
    by_kind
}

impl Report {
    #[allow(clippy::too_many_lines)]
    pub fn new(
        scenario: Scenario,
        seed: u64,
        native: bool,
        trace: bool,
        observed: Observations<'_>,
    ) -> Self {
        let Observations {
            mut reads,
            mut copies,
            peak_copies,
            peak_bytes,
            peak_replica_copies,
            peak_replica_bytes,
            backend: state,
            last_read_us,
            mut histograms,
        } = observed;
        let mut errors = BTreeMap::new();
        let mut wins = vec![0; scenario.replicas.len()];
        let mut instant_sheds = 0usize;
        let mut late_admission_timeouts = 0usize;
        for read in &reads {
            if let Some(error) = &read.error {
                *errors.entry(error.clone()).or_default() += 1;
                if error == "admission_timeout" {
                    if read.queued_admission_timeout {
                        late_admission_timeouts += 1;
                    } else {
                        instant_sheds += 1;
                    }
                }
            }
            if let Some(winner) = read.winner {
                wins[winner] += 1;
            }
        }
        let completed = reads.iter().filter(|read| read.error.is_none()).count();
        assert!(peak_copies <= scenario.max_inflight_requests as usize);
        assert!(peak_bytes <= scenario.max_inflight_bytes);
        if let Some(max_requests) = scenario.replica_max_requests {
            assert!(
                peak_replica_copies
                    .iter()
                    .all(|&peak| peak <= max_requests as usize),
                "per-replica peak copies {peak_replica_copies:?} exceeded limit {max_requests}"
            );
        }
        if let Some(max_bytes) = scenario.replica_max_bytes {
            assert!(
                peak_replica_bytes.iter().all(|&peak| peak <= max_bytes),
                "per-replica peak bytes {peak_replica_bytes:?} exceeded limit {max_bytes}"
            );
        }
        let attempts_by_kind = summarize_attempts(&mut reads, &mut copies, &state.transports);
        let mut primaries = vec![0; scenario.replicas.len()];
        for read in &reads {
            if let Some(primary) = read.primary {
                primaries[primary] += 1;
            }
        }
        let mut first_copy_start = vec![None::<u64>; reads.len()];
        for copy in &copies {
            let slot = &mut first_copy_start[copy.read as usize];
            *slot = Some(slot.map_or(copy.start_us, |prev| prev.min(copy.start_us)));
        }
        let admission_waits: Vec<u64> = reads
            .iter()
            .zip(first_copy_start)
            .filter_map(|(read, start)| {
                start.map(|start_us| start_us.saturating_sub(read.started_us))
            })
            .collect();
        assert_eq!(
            attempts_by_kind
                .values()
                .map(|stats| stats.wins)
                .sum::<usize>(),
            completed
        );
        let mut chronological: Vec<_> = reads.iter().collect();
        chronological.sort_by_key(|read| read.completion_order);
        let mut impaired = vec![None; scenario.replicas.len()];
        let mut recoveries = vec![];
        for read in chronological {
            for health in &read.health {
                if health.deprioritized {
                    impaired[health.replica].get_or_insert(read.end_us);
                } else if let Some(since) = impaired[health.replica].take() {
                    recoveries.push(Recovery {
                        replica: health.replica,
                        observed_impaired_us: since,
                        restored_us: read.end_us,
                        successes: health.recovery_successes,
                    });
                }
            }
        }
        let fault_window = |read: &&Read| {
            scenario.faults.iter().any(|fault| {
                let end_ms = if fault.clock_at_arrival {
                    fault.end_ms
                } else {
                    fault.end_ms.saturating_add(fault.duration_ms)
                };
                (fault.start_ms..end_ms).contains(&(read.arrival_us / 1000))
            })
        };
        histograms.sort_unstable();
        let mut latency_by_response = BTreeMap::<&'static str, Vec<u64>>::new();
        if scenario.short_body.is_some() {
            for read in reads.iter().filter(|read| read.error.is_none()) {
                latency_by_response
                    .entry(if read.body_bytes == scenario.body_bytes {
                        "full"
                    } else {
                        "short"
                    })
                    .or_default()
                    .push(read.latency_us());
            }
        }
        let mut by_priority = BTreeMap::new();
        if scenario.high_priority_ppm > 0 {
            for (label, is_high) in [("normal", false), ("high", true)] {
                let mut arrivals = 0usize;
                let mut prio_completed = 0usize;
                let mut prio_instant = 0usize;
                let mut prio_late = 0usize;
                let mut latencies = Vec::new();
                for read in reads.iter().filter(|read| read.high_priority == is_high) {
                    arrivals += 1;
                    match read.error.as_deref() {
                        None => {
                            prio_completed += 1;
                            latencies.push(read.latency_us());
                        }
                        Some("admission_timeout") if read.queued_admission_timeout => {
                            prio_late += 1;
                        }
                        Some("admission_timeout") => prio_instant += 1,
                        Some(_) => {}
                    }
                }
                by_priority.insert(
                    label,
                    PrioritySummary {
                        arrivals,
                        completed: prio_completed,
                        instant_sheds: prio_instant,
                        late_admission_timeouts: prio_late,
                        success_latency: Latency::new(latencies),
                    },
                );
            }
        }
        let is_failure = |read: &&Read| {
            read.error
                .as_deref()
                .is_some_and(|err| err != "caller_cancelled")
        };
        Self {
            seed,
            histogram_mode: if native {
                "production_reservoir_unseeded"
            } else {
                "retain_all_samples"
            },
            histogram_updates_retained: histograms,
            arrivals: reads.len(),
            completed,
            completed_before_deadline: reads
                .iter()
                .filter(|read| {
                    read.error.is_none() && read.latency_us() < scenario.download_timeout_ms * 1000
                })
                .count(),
            errors,
            instant_sheds,
            late_admission_timeouts,
            fault_window_arrivals: reads.iter().filter(fault_window).count(),
            fault_window_failures: reads.iter().filter(fault_window).filter(is_failure).count(),
            outside_fault_window_failures: reads
                .iter()
                .filter(|read| !fault_window(read))
                .filter(is_failure)
                .count(),
            admission_wait: Latency::new(admission_waits),
            success_latency: Latency::new(
                reads
                    .iter()
                    .filter(|read| read.error.is_none())
                    .map(Read::latency_us)
                    .collect(),
            ),
            success_latency_by_response: latency_by_response
                .into_iter()
                .map(|(response, latencies)| (response, Latency::new(latencies)))
                .collect(),
            by_priority,
            all_arrival_latency: Latency::new(reads.iter().map(Read::latency_us).collect()),
            copy_operations: copies.len(),
            transport_attempts: state.transports.len(),
            sdk_invocations: state.sdk_invocations.len(),
            peak_copy_operations: peak_copies,
            peak_copy_bytes: peak_bytes,
            peak_copies_by_replica: peak_replica_copies,
            peak_bytes_by_replica: peak_replica_bytes,
            peak_transport_concurrency: state.peak_client,
            peak_server_concurrency: state.peak_server,
            peak_server_queue: state.peak_queued,
            capacity_rejections: state
                .transports
                .iter()
                .filter(|transport| transport.capacity_rejected)
                .count(),
            cancelled_transports: attempts_by_kind.values().map(|stats| stats.cancelled).sum(),
            service_us: attempts_by_kind
                .values()
                .map(|stats| stats.service_us)
                .sum(),
            post_read_service_us: attempts_by_kind
                .values()
                .map(|stats| stats.post_read_service_us)
                .sum(),
            server_work_after_last_read_us: state
                .transports
                .iter()
                .map(|transport| service_after(transport, last_read_us))
                .sum(),
            server_drain_after_last_read_us: state
                .transports
                .iter()
                .map(|transport| {
                    transport
                        .server_end_us
                        .unwrap()
                        .saturating_sub(last_read_us)
                })
                .max()
                .unwrap_or(0),
            requested_bytes: state
                .transports
                .iter()
                .map(|transport| scenario.read_request_bytes(seed, transport.read))
                .sum(),
            produced_bytes: state
                .transports
                .iter()
                .map(|transport| transport.produced_bytes)
                .sum(),
            delivered_bytes: attempts_by_kind
                .values()
                .map(|stats| stats.delivered_bytes)
                .sum(),
            attempts_by_kind,
            useful_bytes: reads
                .iter()
                .filter(|read| read.error.is_none())
                .map(|read| read.body_bytes as u64)
                .sum(),
            overlapping_reads: reads.iter().filter(|read| read.hedged).count(),
            hedges: reads.iter().filter_map(|read| read.hedge.clone()).fold(
                BTreeMap::new(),
                |mut hedges, hedge| {
                    *hedges.entry(hedge).or_default() += 1;
                    hedges
                },
            ),
            primary_by_replica: primaries,
            wins_by_replica: wins,
            recoveries,
            scenario,
            reads: trace.then_some(reads),
            copies: trace.then_some(copies),
            transports: trace.then(|| state.transports.clone()),
        }
    }
}

pub fn error_name(error: &DownloadError) -> &'static str {
    match error {
        DownloadError::UnknownReplica => "unknown_replica",
        DownloadError::InvalidObjectState(_) => "invalid_object_state",
        DownloadError::NoSuchKey => "missing",
        DownloadError::RangeNotSatisfied { .. } => "range",
        DownloadError::ObjectTooLarge { .. } => "object_too_large",
        DownloadError::BodyStreaming(_) => "body",
        DownloadError::InvalidResponse(_) => "invalid_response",
        DownloadError::Overloaded(_) => "overloaded",
        DownloadError::AdmissionTimeout => "admission_timeout",
        DownloadError::AdmissionExhausted { .. } => "admission_exhausted",
        DownloadError::Timeout { .. } => "timeout",
        DownloadError::Conflict => "conflict",
        DownloadError::Unknown(_) => "unknown",
    }
}
