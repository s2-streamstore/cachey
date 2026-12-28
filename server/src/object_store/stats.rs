mod model;
mod reservoir;

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::{sync::SetOnce, time::Instant};

pub use self::model::{LatencyEstimate, Predictions, QUANTILES, REPORTED_SIZES, SizeLatency};
use self::model::{Median, SizeHistogram, SizeModel, TIMER_RESOLUTION};
use crate::{
    object_store::{
        DownloadPolicy,
        admission::{PermitTiming, ReplicaAdmission, ReplicaHeadroom},
    },
    types::{ReplicaList, ReplicaName},
};

const ERROR_ALPHA: f64 = 0.015;
const LATENCY_ALPHA: f64 = 0.1;
/// Reads the routing factor averages; older ones would weigh under 3.5%.
const RECENT_READS: usize = 32;
/// Latency observations have a 15-second half-life of model time, which advances at most
/// 150 ms per observation so that a half-life spans at least 100 observations.
const LATENCY_DECAY: f64 = std::f64::consts::LN_2 / 15.0;
const OBSERVATION_SPACING: Duration = Duration::from_millis(150);
/// Temporary routing penalties fade sooner than latency observations.
const ROUTING_DECAY: f64 = std::f64::consts::LN_2 / 5.0;
const LATENCY_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);
const RECOVERY_INTERVAL: Duration = Duration::from_secs(30);
const RECOVERY_SUCCESSES: u32 = 20;
const OVERLOAD_INTERVAL: Duration = Duration::from_secs(1);

/// Replica health and latency. Estimates are `None` until measured.
#[derive(Debug, Clone)]
pub struct ReplicaMetrics {
    pub error_rate: f64,
    pub deprioritized: bool,
    pub consecutive_failures: u32,
    pub recovery_successes: u32,
    /// Request start through body validation, by requested bytes, including SDK retries.
    pub request: Option<LatencyEstimate>,
    /// Early hedge delays at [`REPORTED_SIZES`] of requested bytes, before response headers.
    pub first_byte_hedge_delays: [Option<Duration>; 4],
    /// Early hedge delays at [`REPORTED_SIZES`] of body bytes, after response headers.
    pub body_hedge_delays: [Option<Duration>; 4],
}

fn decay(rate: f64, elapsed: Duration) -> f64 {
    (-rate * elapsed.as_secs_f64()).exp()
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Headers {
    pub at: Instant,
    pub body_bytes: u64,
}

/// Request timing and body length from validated headers.
#[derive(Debug, Default)]
pub(super) struct RequestTimeline {
    started: SetOnce<Instant>,
    headers: SetOnce<Headers>,
}

impl RequestTimeline {
    pub fn start(&self) -> Instant {
        let now = Instant::now();
        let _ = self.started.set(now);
        now
    }

    pub fn receive_headers(&self, body_bytes: u64) {
        let _ = self.headers.set(Headers {
            at: Instant::now(),
            body_bytes,
        });
    }

    pub fn started(&self) -> Option<Instant> {
        self.started.get().copied()
    }

    pub fn headers(&self) -> Option<Headers> {
        self.headers.get().copied()
    }

    pub fn announced_body_bytes(&self) -> Option<u64> {
        self.headers().map(|headers| headers.body_bytes)
    }

    pub async fn headers_received(&self) {
        self.headers.wait().await;
    }

    /// Resolves once the request starts, or once headers arrive if it has started.
    pub async fn changed(&self) {
        if self.started().is_none() {
            self.started.wait().await;
        } else {
            self.headers.wait().await;
        }
    }

    fn first_byte(&self) -> Option<Duration> {
        Some(
            self.headers()?
                .at
                .saturating_duration_since(self.started()?),
        )
    }

    fn sample(
        &self,
        completed_at: Instant,
        requested_bytes: u64,
        body_bytes: u64,
    ) -> Option<Sample> {
        let headers = self.headers();
        let first_byte_at = headers.map_or(completed_at, |headers| headers.at);
        Some(Sample {
            requested_bytes: requested_bytes.max(body_bytes),
            first_byte: first_byte_at.saturating_duration_since(self.started()?),
            body_bytes,
            body: headers.map(|headers| completed_at.saturating_duration_since(headers.at)),
        })
    }
}

/// Measurements from one backend request.
#[derive(Debug, Clone, Copy)]
pub(super) struct Sample {
    pub requested_bytes: u64,
    pub first_byte: Duration,
    pub body_bytes: u64,
    /// Time from validated headers to completion. Buffered reads have no separate body phase.
    pub body: Option<Duration>,
}

impl Sample {
    /// An exact-range read, whose response is the requested size.
    #[cfg(test)]
    pub fn from_millis(first_byte_ms: u64, body_bytes: u64, body_ms: u64) -> Self {
        Self {
            requested_bytes: body_bytes,
            first_byte: Duration::from_millis(first_byte_ms),
            body_bytes,
            body: Some(Duration::from_millis(body_ms)),
        }
    }

    /// At least the timer resolution, as the models observe it.
    fn latency(&self) -> Duration {
        self.first_byte
            .saturating_add(self.body.unwrap_or_default())
            .max(TIMER_RESOLUTION)
    }
}

/// Per-replica latency by size. Time to first byte and complete requests are modeled by
/// requested bytes, bodies by the length announced in headers.
#[derive(Debug, Clone, Default)]
pub(super) struct LatencyModel {
    pub first_byte: SizeModel,
    pub body: SizeModel,
    pub request: SizeModel,
}

impl LatencyModel {
    /// Timeouts affect health only after allowing time for each phase reached, using
    /// `unmeasured` for unknown phases. Unless both phases are measured, the request
    /// model is a floor. When both are measured and the body tail fits within the
    /// request tail, the request model caps their sum (keeping at least the first-byte
    /// tail); when the body tail exceeds it, the full phase sum is preserved.
    pub fn timeout_allowance(
        &self,
        requested_bytes: u64,
        announced_body_bytes: Option<u64>,
        unmeasured: Duration,
    ) -> Duration {
        let first_byte = self.first_byte.tail(requested_bytes);
        let body = announced_body_bytes.map(|bytes| self.body.tail(bytes));
        let reached = first_byte
            .unwrap_or(unmeasured)
            .saturating_add(body.map_or(Duration::ZERO, |tail| tail.unwrap_or(unmeasured)));
        let request = self
            .request
            .tail(requested_bytes.max(announced_body_bytes.unwrap_or(0)));
        match (first_byte, body) {
            (Some(first_byte), Some(Some(body))) => match request {
                Some(tail) if body <= tail => reached.min(tail.max(first_byte)),
                _ => reached,
            },
            _ => request
                .or_else(|| self.request.tail(requested_bytes))
                .map_or(reached, |tail| tail.max(reached)),
        }
    }

    /// Expected hold duration (`Median::Observed`) and overdue threshold (`hedge_delay`) for an
    /// active admission permit at `requested_bytes`. Returns `None` outside observed sizes.
    pub fn permit_timing(&self, requested_bytes: u64) -> Option<PermitTiming> {
        let Median::Observed(expected_hold) = self.request.median(requested_bytes)? else {
            return None;
        };
        let overdue_after = self.request.hedge_delay(requested_bytes)?;
        Some(PermitTiming {
            expected_hold,
            overdue_after: overdue_after.max(expected_hold),
        })
    }
}

#[derive(Debug)]
struct LatencyEstimates {
    first_byte: SizeHistogram,
    body: SizeHistogram,
    request: SizeHistogram,
}

impl Default for LatencyEstimates {
    fn default() -> Self {
        Self {
            first_byte: SizeHistogram::new(false),
            body: SizeHistogram::new(true),
            request: SizeHistogram::new(false),
        }
    }
}

impl LatencyEstimates {
    fn record(&mut self, now: Instant, sample: &Sample) {
        self.first_byte
            .update(now, sample.requested_bytes, sample.first_byte);
        if let Some(duration) = sample.body {
            self.body.update(now, sample.body_bytes, duration);
        }
        self.request
            .update(now, sample.requested_bytes, sample.latency());
    }

    fn histograms(&mut self) -> [&mut SizeHistogram; 3] {
        [&mut self.first_byte, &mut self.body, &mut self.request]
    }

    fn model(&self) -> LatencyModel {
        LatencyModel {
            first_byte: self.first_byte.model().clone(),
            body: self.body.model().clone(),
            request: self.request.model().clone(),
        }
    }

    #[cfg(all(test, feature = "s3"))]
    fn retention(&self) -> impl Iterator<Item = (u64, usize)> + '_ {
        [&self.first_byte, &self.body, &self.request]
            .into_iter()
            .flat_map(SizeHistogram::retention)
    }
}

/// An active copy with a predicted tail, ordered by when it becomes overdue.
type TimedCopy = (Instant, Instant);

#[derive(Debug, Clone, Copy)]
struct RecentRead {
    bytes: u64,
    latency: Duration,
    probe: bool,
}

#[derive(Debug)]
struct ReplicaHistory {
    last_outcome: Instant,
    error_rate: f64,
    deprioritized: bool,
    consecutive_failures: u32,
    recovery_successes: u32,
    generation: u64,
    probe_after: Instant,
    probing: bool,
    overload_until: Instant,
    active: usize,
    timed: BTreeMap<TimedCopy, usize>,
    /// Successful reads the routing factor is taken from.
    recent: VecDeque<RecentRead>,
    /// Fraction by which canceled copies outlasted the scaled median.
    routing_excess: f64,
    routing_updated_at: Instant,
    /// Routing latency from canceled copies while no median is known.
    unmeasured_latency: Duration,
    estimates: LatencyEstimates,
    summarized_at: Instant,
}

impl Default for ReplicaHistory {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            last_outcome: now,
            error_rate: 0.0,
            deprioritized: false,
            consecutive_failures: 0,
            recovery_successes: 0,
            generation: 0,
            probe_after: now,
            probing: false,
            overload_until: now,
            active: 0,
            timed: BTreeMap::new(),
            recent: VecDeque::with_capacity(RECENT_READS),
            routing_excess: 0.0,
            routing_updated_at: now,
            unmeasured_latency: Duration::ZERO,
            estimates: LatencyEstimates::default(),
            summarized_at: now,
        }
    }
}

impl ReplicaHistory {
    fn error_rate(&self, now: Instant) -> f64 {
        self.error_rate
            * decay(
                ERROR_ALPHA,
                now.saturating_duration_since(self.last_outcome),
            )
    }

    /// Every success eases the excess; the first measurement and recovery probes clear it.
    fn record(&mut self, now: Instant, sample: &Sample, probe: bool) {
        if probe || !self.estimates.request.is_measured() {
            self.routing_excess = 0.0;
            self.unmeasured_latency = Duration::ZERO;
        } else {
            self.routing_excess = self.routing_excess(now) * (1.0 - LATENCY_ALPHA);
        }
        self.routing_updated_at = now;
        if self.recent.len() == RECENT_READS {
            self.recent.pop_front();
        }
        self.recent.push_back(RecentRead {
            bytes: sample.requested_bytes,
            latency: sample.latency(),
            probe,
        });
        self.estimates.record(now, sample);
    }

    /// Moving average of recent reads' latency over the request model's current median,
    /// which tracks a shift in latency faster than the model; taken against the current
    /// median, it never counts a shift the model has absorbed. Only sizes the model has
    /// observed count, since an extrapolated median can be far off. A recovery probe lowers
    /// the average at once, restoring the replica's preference, but raises it only as any
    /// read does: one sample at a poorly fit size would otherwise make every size look slow,
    /// and a replica that looks slow gets no reads to correct it.
    fn routing_factor(&self) -> f64 {
        let model = self.estimates.request.model();
        self.recent.iter().fold(1.0, |factor, read| {
            let ratio = match model.median(read.bytes) {
                Some(Median::Observed(median)) => Some(read.latency.div_duration_f64(median)),
                _ => None,
            };
            match ratio {
                Some(ratio) if read.probe && ratio < factor => ratio,
                Some(ratio) => factor * (1.0 - LATENCY_ALPHA) + ratio * LATENCY_ALPHA,
                None => factor,
            }
        })
    }

    /// Routing latency from a median, or from canceled copies while unmeasured.
    fn routing_latency(&self, now: Instant, median: Option<Duration>) -> Duration {
        median.map_or(self.unmeasured_latency, |median| {
            median.mul_f64(self.routing_factor() * (1.0 + self.routing_excess(now)))
        })
    }

    fn succeed(&mut self, now: Instant, generation: u64, probe: bool) {
        let error_rate = self.error_rate(now);
        if generation == self.generation {
            self.error_rate = error_rate * (1.0 - ERROR_ALPHA);
            self.consecutive_failures = 0;
            if self.deprioritized {
                self.recovery_successes += 1;
                if self.recovery_successes >= RECOVERY_SUCCESSES {
                    self.deprioritized = false;
                }
            }
            if probe {
                self.probe_after = now;
            }
        } else {
            self.error_rate = error_rate;
        }
        self.last_outcome = now;
    }

    fn fail(&mut self, now: Instant, overload: bool) {
        self.error_rate = self.error_rate(now) * (1.0 - ERROR_ALPHA) + ERROR_ALPHA;
        self.deprioritized = true;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.recovery_successes = 0;
        self.generation = self.generation.wrapping_add(1);
        self.probe_after = now + recovery_delay();
        self.last_outcome = now;
        if overload {
            self.overload_until = now + OVERLOAD_INTERVAL;
        }
    }

    /// An unfinished copy raises routing latency toward its elapsed time, and never lowers
    /// it. Relative to the scaled median, the rise carries over to other sizes. A measured
    /// replica's copy of a size its model has not observed is not judged.
    fn raise_routing_latency(&mut self, now: Instant, elapsed: Duration, requested_bytes: u64) {
        match self.estimates.request.model().median(requested_bytes) {
            Some(Median::Observed(median)) => {
                let excess = self.routing_excess(now);
                let outlasted = elapsed.div_duration_f64(median) / self.routing_factor() - 1.0;
                self.routing_excess = excess + (outlasted - excess).max(0.0) * LATENCY_ALPHA;
                self.routing_updated_at = now;
            }
            Some(Median::Unobserved(_)) => {}
            None => {
                self.unmeasured_latency += elapsed
                    .saturating_sub(self.unmeasured_latency)
                    .mul_f64(LATENCY_ALPHA);
            }
        }
    }

    /// The excess decays even while the replica is idle.
    fn routing_excess(&self, now: Instant) -> f64 {
        self.routing_excess
            * decay(
                ROUTING_DECAY,
                now.saturating_duration_since(self.routing_updated_at),
            )
    }

    /// Three overdue copies count as a stall lasting as long as the third.
    fn stalled_latency(&self, now: Instant, current: Duration) -> Duration {
        let mut count = 0;
        for ((overdue_at, started), active) in &self.timed {
            if *overdue_at > now {
                break;
            }
            count += active;
            if count >= 3 {
                return current.max(now.duration_since(*started));
            }
        }
        current
    }

    fn track(&mut self, copy: Option<TimedCopy>) {
        if let Some(copy) = copy {
            *self.timed.entry(copy).or_default() += 1;
        }
    }

    fn untrack(&mut self, copy: Option<TimedCopy>) {
        if let Some(copy) = copy
            && let Some(count) = self.timed.get_mut(&copy)
        {
            *count -= 1;
            if *count == 0 {
                self.timed.remove(&copy);
            }
        }
    }
}

/// Refits once per interval if `interval` allows, or sooner while observation counts
/// double.
fn refit(stats: &mut ReplicaHistory, now: Instant, interval: bool) {
    let due = interval && now.duration_since(stats.summarized_at) >= LATENCY_SNAPSHOT_INTERVAL;
    if due {
        stats.summarized_at = now;
    }
    for histogram in stats.estimates.histograms() {
        histogram.refit(due);
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Outcome {
    /// A validated response, including its actual size even if the backend omitted headers.
    Success {
        bytes: u64,
        completed_at: Instant,
    },
    Failure,
    Overload,
    Neutral,
}

pub(super) struct ProbePermit {
    stats: Arc<Mutex<ReplicaHistory>>,
}

impl Drop for ProbePermit {
    fn drop(&mut self) {
        self.stats.lock().probing = false;
    }
}

/// Records a copy's outcome when dropped; a copy dropped without one was canceled.
pub(super) struct ReplicaObservation<'a> {
    stats: Arc<Mutex<ReplicaHistory>>,
    started: Instant,
    timed: Option<TimedCopy>,
    timeline: &'a RequestTimeline,
    requested_bytes: u64,
    generation: u64,
    probe: Option<ProbePermit>,
    outcome: Option<Outcome>,
}

impl ReplicaObservation<'_> {
    /// Moves the copy's stall threshold to four times a new expectation.
    pub fn expect(&mut self, expected: Duration) {
        let mut stats = self.stats.lock();
        stats.untrack(self.timed);
        self.timed = timed(self.started, expected);
        stats.track(self.timed);
    }

    pub fn complete(mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }
}

/// A copy becomes overdue after four times its expected latency.
fn timed(started: Instant, expected: Duration) -> Option<TimedCopy> {
    let overdue = expected.saturating_mul(4).max(Duration::from_millis(1));
    Some((started.checked_add(overdue)?, started))
}

impl Drop for ReplicaObservation<'_> {
    fn drop(&mut self) {
        let mut stats = self.stats.lock();
        let now = Instant::now();
        stats.active -= 1;
        stats.untrack(self.timed);
        match self.outcome {
            Some(Outcome::Success {
                bytes,
                completed_at,
            }) => {
                let probe = self.probe.is_some();
                if let Some(sample) =
                    self.timeline
                        .sample(completed_at, self.requested_bytes, bytes)
                {
                    stats.record(now, &sample, probe);
                }
                stats.succeed(now, self.generation, probe);
                return;
            }
            Some(Outcome::Failure) => stats.fail(now, false),
            Some(Outcome::Overload) => stats.fail(now, true),
            Some(Outcome::Neutral) | None => {}
        }
        let requested_bytes = self
            .requested_bytes
            .max(self.timeline.announced_body_bytes().unwrap_or(0));
        if self.outcome.is_none() {
            stats.raise_routing_latency(now, now.duration_since(self.started), requested_bytes);
        }
        // An unvalidated copy still measures any headers it received.
        if let Some(first_byte) = self.timeline.first_byte() {
            stats
                .estimates
                .first_byte
                .update(now, requested_bytes, first_byte);
        }
    }
}

fn recovery_delay() -> Duration {
    #[cfg(all(test, feature = "s3"))]
    if let Some(delay) = super::simulation::recovery_delay() {
        return delay;
    }
    // Sample OS entropy directly so deterministic simulation `getrandom` overrides apply
    // instead of std's cached thread-local `RandomState` seed.
    Duration::from_millis(24_000 + getrandom::u64().unwrap_or(0) % 12_001)
}

#[derive(Debug, Clone, Default)]
pub struct ReplicaStats {
    by_replica: Arc<DashMap<ReplicaName, Arc<Mutex<ReplicaHistory>>>>,
}

/// Locality-adjusted routing cost in nanoseconds. Stored as `u128` so even `Duration::MAX`
/// locality margins never saturate and always preserve latency ordering among non-preferred peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RoutingCost(u128);

impl RoutingCost {
    const ZERO: Self = Self(0);

    fn is_zero(self) -> bool {
        self.0 == 0
    }

    fn locality_adjusted(latency: Duration, index: usize, min_margin: Duration) -> Self {
        let nanos = latency.as_nanos();
        if index == 0 {
            Self(nanos)
        } else {
            Self(nanos + (nanos / 2).max(min_margin.as_nanos()))
        }
    }

    fn add_duration(self, duration: Duration) -> Self {
        Self(self.0 + duration.as_nanos())
    }
}

struct ReplicaSnapshot {
    stats: Arc<Mutex<ReplicaHistory>>,
    model: LatencyModel,
    /// Median latency of a request for the routed size, or a lower bound beyond the
    /// model's reach.
    median: Option<Duration>,
    /// p99 of a request for the routed size.
    tail: Option<Duration>,
    /// Pre-locality routing latency estimate (used to estimate queue wait when saturated).
    raw_latency: Duration,
    routing_cost: RoutingCost,
    deprioritized: bool,
    error_rate: f64,
    overloaded: bool,
    headroom: ReplicaHeadroom,
}

/// A deadline rescue planned from the download's initial routing snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ScheduledRescue {
    pub after: Duration,
    pub index: usize,
    /// Feasibility budget to re-check against when this rescue fires.
    pub budget: Duration,
}

/// Replica state for routing one request size.
pub(super) struct RoutingSnapshot {
    replicas: Vec<ReplicaSnapshot>,
    policy: DownloadPolicy,
}

impl RoutingSnapshot {
    fn compare_base(&self, left: usize, right: usize, remaining: Duration) -> std::cmp::Ordering {
        let left_stats = &self.replicas[left];
        let right_stats = &self.replicas[right];
        (!self.feasible(left, remaining), left_stats.deprioritized)
            .cmp(&(!self.feasible(right, remaining), right_stats.deprioritized))
            .then_with(|| {
                if left_stats.deprioritized {
                    left_stats.error_rate.total_cmp(&right_stats.error_rate)
                } else {
                    std::cmp::Ordering::Equal
                }
            })
    }

    fn compare_without_headroom(
        &self,
        left: usize,
        right: usize,
        remaining: Duration,
    ) -> std::cmp::Ordering {
        let left_stats = &self.replicas[left];
        let right_stats = &self.replicas[right];
        self.compare_base(left, right, remaining)
            .then_with(|| (left_stats.routing_cost, left).cmp(&(right_stats.routing_cost, right)))
    }

    fn estimated_wait(raw_latency: Duration, headroom: ReplicaHeadroom) -> Duration {
        headroom.predicted_wait.unwrap_or_else(|| {
            (raw_latency.saturating_mul(headroom.waiting.saturating_add(1))
                / headroom.active.max(1))
            .max(headroom.head_wait)
        })
    }

    fn effective_cost(&self, index: usize) -> RoutingCost {
        let stats = &self.replicas[index];
        if stats.headroom.has_headroom {
            return stats.routing_cost;
        }
        stats
            .routing_cost
            .add_duration(Self::estimated_wait(stats.raw_latency, stats.headroom))
    }

    /// Whether spilling to `candidate` is preferable to queuing on `full_primary` given its
    /// freshly observed `full_headroom`.
    pub fn should_spill(
        &self,
        candidate: usize,
        full_primary: usize,
        full_headroom: ReplicaHeadroom,
    ) -> bool {
        if full_headroom.has_headroom {
            return false;
        }
        let candidate_cost = self.effective_cost(candidate);
        let primary = &self.replicas[full_primary];
        let wait_cost = primary
            .routing_cost
            .add_duration(Self::estimated_wait(primary.raw_latency, full_headroom));
        // At cold start (`wait_cost == 0`, `candidate_cost == 0`), spill to an unmeasured peer
        // rather than piling onto one replica.
        candidate_cost < wait_cost || (wait_cost.is_zero() && candidate_cost.is_zero())
    }

    fn compare(&self, left: usize, right: usize, remaining: Duration) -> std::cmp::Ordering {
        let left_stats = &self.replicas[left];
        let right_stats = &self.replicas[right];
        self.compare_base(left, right, remaining).then_with(|| {
            (
                self.effective_cost(left),
                !left_stats.headroom.has_headroom,
                left_stats.headroom.waiting,
                left_stats.routing_cost,
                left,
            )
                .cmp(&(
                    self.effective_cost(right),
                    !right_stats.headroom.has_headroom,
                    right_stats.headroom.waiting,
                    right_stats.routing_cost,
                    right,
                ))
        })
    }

    pub fn deprioritized(&self, index: usize) -> bool {
        self.replicas[index].deprioritized
    }

    /// Whether escaping another replica's local queue for `index` could help.
    pub fn worth_escaping_to(&self, index: usize, remaining: Duration) -> bool {
        !self.deprioritized(index) && !self.overloaded(index) && self.feasible(index, remaining)
    }

    pub fn has_headroom(&self, index: usize) -> bool {
        self.replicas[index].headroom.has_headroom
    }

    /// Marks `index` as having immediate headroom because this download already holds a reserved
    /// permit for it and will not contend with its queue.
    pub fn mark_reserved_headroom(&mut self, index: usize) {
        self.replicas[index].headroom = ReplicaHeadroom::default();
    }

    /// A replica is feasible if its predicted tail fits both deadlines or it has no estimate.
    pub fn feasible(&self, index: usize, remaining: Duration) -> bool {
        self.tail(index)
            .is_none_or(|tail| tail < remaining.min(self.policy.replica_timeout))
    }

    pub fn best(&self, eligible: impl Fn(usize) -> bool, remaining: Duration) -> Option<usize> {
        (0..self.replicas.len())
            .filter(|index| eligible(*index))
            .min_by(|left, right| self.compare(*left, *right, remaining))
    }

    pub fn rescue_schedule(&self, primary: usize, probing: bool) -> VecDeque<ScheduledRescue> {
        let policy = self.policy;
        let download_budget = policy.download_timeout;
        let unknown_latency = policy.replica_share(self.replicas.len());
        let reserve_budget = download_budget / 3 * 2;
        let mut planned_reserves = Vec::with_capacity(self.replicas.len());
        planned_reserves.extend((0..self.replicas.len()).filter_map(|index| {
            if index == primary || !self.feasible(index, download_budget) {
                return None;
            }
            let reserve = self
                .tail(index)
                .map_or(unknown_latency, |tail| {
                    tail.saturating_mul(2)
                        .min(reserve_budget)
                        .max(tail.saturating_add(Duration::from_millis(1)))
                })
                .max(Duration::from_millis(20))
                .min(policy.replica_timeout)
                .min(download_budget);
            Some((reserve, index))
        }));
        // Order future deadline rescues by steady-state health and latency rather than momentary
        // `t = 0` headroom (which is stale seconds later when rescues fire).
        planned_reserves.sort_unstable_by(|(_, left), (_, right)| {
            self.compare_without_headroom(*left, *right, download_budget)
        });
        let backup = probing
            .then(|| {
                self.best(
                    |index| index != primary && self.feasible(index, download_budget),
                    download_budget,
                )
            })
            .flatten()
            .map(|index| {
                let grace = self
                    .tail(index)
                    .unwrap_or(unknown_latency)
                    .saturating_mul(2)
                    .max(Duration::from_millis(1));
                let after = grace.min(download_budget);
                let budget = if self.overloaded(index) {
                    download_budget
                } else {
                    download_budget.saturating_sub(after)
                };
                ScheduledRescue {
                    after,
                    index,
                    budget,
                }
            });
        let total = planned_reserves
            .iter()
            .map(|(reserve, _)| *reserve)
            .fold(Duration::ZERO, Duration::saturating_add);
        let scale = if total > reserve_budget && !total.is_zero() {
            reserve_budget.as_secs_f64() / total.as_secs_f64()
        } else {
            1.0
        };
        let primary_tail = self
            .tail(primary)
            .unwrap_or_default()
            .min(policy.replica_timeout)
            .min(download_budget);
        let mut remaining = total.mul_f64(scale);
        let mut schedule = Vec::with_capacity(planned_reserves.len() + usize::from(probing));
        for (reserve, index) in planned_reserves {
            let latest_start = download_budget.saturating_sub(reserve);
            let planned = download_budget.saturating_sub(remaining).max(primary_tail);
            let expected = self.tail(index).unwrap_or(reserve);
            let overloaded = self.overloaded(index);
            let after = if !overloaded && planned.saturating_add(expected) >= download_budget {
                planned.min(latest_start)
            } else {
                planned
            };
            let budget = if overloaded {
                download_budget
            } else {
                download_budget.saturating_sub(after)
            };
            schedule.push(ScheduledRescue {
                after,
                index,
                budget,
            });
            remaining = remaining.saturating_sub(reserve.mul_f64(scale));
        }
        schedule.extend(backup);
        schedule.sort_unstable();
        schedule.into()
    }

    #[cfg(test)]
    pub fn primary(&self, remaining: Duration) -> (usize, Option<ProbePermit>) {
        match self.primary_with_backup(remaining) {
            (_, Some((probe_idx, probe))) => (probe_idx, Some(probe)),
            (winner, None) => (winner, None),
        }
    }

    /// Returns `(best_non_probe, Some((probe_idx, probe)))` when a recovery probe is eligible,
    /// or `(winner, None)` otherwise.
    pub fn primary_with_backup(
        &self,
        remaining: Duration,
    ) -> (usize, Option<(usize, ProbePermit)>) {
        let winner = self
            .best(|_| true, remaining)
            .expect("nonempty replica list");
        let best = &self.replicas[winner];
        if best.deprioritized || !self.feasible(winner, remaining) {
            return (winner, None);
        }
        let now = Instant::now();
        for (index, snapshot) in self.replicas.iter().enumerate() {
            // Probe peers only when they could beat the primary. Always reconsider the first
            // replica. Check before locking so healthy local reads skip peer mutexes.
            if index == winner
                || !snapshot.headroom.has_headroom
                || (index > 0
                    && RoutingCost::locality_adjusted(
                        snapshot.median.unwrap_or_default(),
                        index,
                        self.policy.replica_locality_margin,
                    ) >= best.routing_cost)
            {
                continue;
            }
            let mut stats = snapshot.stats.lock();
            let stale = (index == 0 || snapshot.median.is_some())
                && now.duration_since(stats.last_outcome) >= RECOVERY_INTERVAL;
            if (stats.deprioritized || stale)
                && !stats.probing
                && stats.active == 0
                && now >= stats.probe_after
            {
                stats.probing = true;
                return (
                    winner,
                    Some((
                        index,
                        ProbePermit {
                            stats: snapshot.stats.clone(),
                        },
                    )),
                );
            }
        }
        (winner, None)
    }

    fn tail(&self, index: usize) -> Option<Duration> {
        self.replicas[index].tail
    }

    pub fn model(&self, index: usize) -> &LatencyModel {
        &self.replicas[index].model
    }

    pub fn overloaded(&self, index: usize) -> bool {
        self.replicas[index].overloaded
    }

    pub fn all_overloaded(&self) -> bool {
        self.replicas.iter().all(|replica| replica.overloaded)
    }
}

impl ReplicaStats {
    fn entry(&self, replica: &ReplicaName) -> Arc<Mutex<ReplicaHistory>> {
        if let Some(stats) = self.by_replica.get(replica) {
            return stats.clone();
        }
        self.by_replica.entry(replica.clone()).or_default().clone()
    }

    pub(super) fn begin<'a>(
        &self,
        replica: &ReplicaName,
        probe: Option<ProbePermit>,
        timeline: &'a RequestTimeline,
        requested_bytes: u64,
        expected: Duration,
    ) -> ReplicaObservation<'a> {
        let stats = self.entry(replica);
        let started = Instant::now();
        let timed = timed(started, expected);
        let generation = {
            let mut stats = stats.lock();
            if probe.is_some() {
                stats.probe_after = started + recovery_delay();
            }
            stats.active += 1;
            stats.track(timed);
            stats.generation
        };
        ReplicaObservation {
            stats,
            started,
            timed,
            timeline,
            requested_bytes,
            generation,
            probe,
            outcome: None,
        }
    }

    pub(super) fn snapshot(
        &self,
        replicas: &ReplicaList,
        requested_bytes: u64,
        policy: DownloadPolicy,
        admission: Option<&ReplicaAdmission>,
    ) -> RoutingSnapshot {
        let now = Instant::now();
        let states: Vec<_> = replicas.iter().map(|replica| self.entry(replica)).collect();
        // Only the replica longest without one may refit on the interval, so a snapshot pays
        // for at most one such fit and every replica gets its turn.
        let oldest = states
            .iter()
            .enumerate()
            .min_by_key(|(_, state)| state.lock().summarized_at)
            .map(|(index, _)| index);
        let mut preferred_latency = Duration::ZERO;
        RoutingSnapshot {
            replicas: states
                .into_iter()
                .enumerate()
                .map(|(index, state)| {
                    // Query per-replica headroom before acquiring `ReplicaHistory` to avoid
                    // nesting locks across admission and stats.
                    let headroom = admission.map_or_else(ReplicaHeadroom::default, |ra| {
                        ra.headroom(&replicas[index], requested_bytes)
                    });
                    let mut stats = state.lock();
                    refit(&mut stats, now, Some(index) == oldest);
                    let model = stats.estimates.model();
                    let median = model.request.median(requested_bytes);
                    let tail = model.request.tail(requested_bytes);
                    let current = stats.routing_latency(now, median.map(Median::value));
                    if index == 0 {
                        preferred_latency = current;
                    }
                    let mut latency = stats.stalled_latency(now, current);
                    if index > 0 && !matches!(median, Some(Median::Observed(_))) {
                        latency = latency.max(preferred_latency);
                    }
                    let routing_cost = if index > 0 && latency.is_zero() {
                        // Keep cold-start peers at zero until measurements exist so bursts spill
                        // across headroom instead of piling onto one unmeasured replica.
                        RoutingCost::ZERO
                    } else {
                        RoutingCost::locality_adjusted(
                            latency,
                            index,
                            policy.replica_locality_margin,
                        )
                    };
                    ReplicaSnapshot {
                        stats: state.clone(),
                        model,
                        median: median.map(Median::value),
                        tail,
                        raw_latency: latency,
                        routing_cost,
                        deprioritized: stats.deprioritized,
                        error_rate: stats.error_rate(now),
                        overloaded: now < stats.overload_until,
                        headroom,
                    }
                })
                .collect(),
            policy,
        }
    }

    #[cfg(test)]
    pub(super) fn seed(&self, replica: &ReplicaName, sample: Sample) {
        let stats = self.entry(replica);
        let mut stats = stats.lock();
        let now = Instant::now();
        let generation = stats.generation;
        stats.record(now, &sample, false);
        stats.succeed(now, generation, false);
    }

    /// Seeds a request for the 4-byte objects tests read, whose latency is all time to first byte.
    #[cfg(test)]
    pub(super) fn seed_latency(&self, replica: &ReplicaName, millis: u64) {
        self.seed(replica, Sample::from_millis(millis, 4, 0));
    }

    #[cfg(test)]
    pub(super) fn model(&self, replica: &ReplicaName) -> LatencyModel {
        let stats = self.entry(replica);
        let mut stats = stats.lock();
        refit(&mut stats, Instant::now(), true);
        stats.estimates.model()
    }

    #[cfg(all(test, feature = "s3"))]
    pub(super) fn simulation_histograms(&self) -> Vec<(u64, usize)> {
        self.by_replica
            .iter()
            .flat_map(|entry| {
                entry
                    .value()
                    .lock()
                    .estimates
                    .retention()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub fn export_replica_metrics(&self, mut f: impl FnMut(&ReplicaName, &ReplicaMetrics)) {
        let now = Instant::now();
        let metrics: Vec<_> = self
            .by_replica
            .iter()
            .map(|entry| {
                let stats = entry.value().lock();
                let metrics = ReplicaMetrics {
                    error_rate: stats.error_rate(now),
                    deprioritized: stats.deprioritized,
                    consecutive_failures: stats.consecutive_failures,
                    recovery_successes: stats.recovery_successes,
                    request: stats.estimates.request.estimate(),
                    first_byte_hedge_delays: stats
                        .estimates
                        .first_byte
                        .model()
                        .reported_hedge_delays(),
                    body_hedge_delays: stats.estimates.body.model().reported_hedge_delays(),
                };
                (entry.key().clone(), metrics)
            })
            .collect();
        for (replica, metrics) in metrics {
            f(&replica, &metrics);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytesize::{KIB, MIB};
    use parking_lot::Mutex;
    use proptest::{
        collection, prop_assert, prop_oneof, proptest,
        strategy::Strategy,
        test_runner::{Config as ProptestConfig, TestCaseError},
    };
    use tokio::time::{Instant, advance};

    use super::{
        LATENCY_SNAPSHOT_INTERVAL, Median, OBSERVATION_SPACING, Outcome, ProbePermit,
        RECOVERY_INTERVAL, RECOVERY_SUCCESSES, ReplicaHeadroom, ReplicaHistory, ReplicaObservation,
        ReplicaStats, RequestTimeline, RoutingSnapshot, Sample,
    };
    use crate::{
        object_store::DownloadPolicy,
        types::{ReplicaList, ReplicaName},
    };

    fn replicas() -> ReplicaList {
        ReplicaList::new(["local", "peer", "third"].map(|name| ReplicaName::new(name).unwrap()))
            .unwrap()
    }

    fn success() -> Outcome {
        Outcome::Success {
            bytes: 4,
            completed_at: Instant::now(),
        }
    }

    /// A copy of the 4-byte objects most tests read.
    fn begin<'a>(
        stats: &ReplicaStats,
        replica: &ReplicaName,
        probe: Option<ProbePermit>,
        timeline: &'a RequestTimeline,
    ) -> ReplicaObservation<'a> {
        begin_sized(stats, replica, probe, timeline, 4)
    }

    fn begin_sized<'a>(
        stats: &ReplicaStats,
        replica: &ReplicaName,
        probe: Option<ProbePermit>,
        timeline: &'a RequestTimeline,
        bytes: u64,
    ) -> ReplicaObservation<'a> {
        let expected = stats
            .model(replica)
            .timeout_allowance(bytes, None, Duration::from_secs(1));
        stats.begin(replica, probe, timeline, bytes, expected)
    }

    fn snapshot(stats: &ReplicaStats, replicas: &ReplicaList) -> RoutingSnapshot {
        stats.snapshot(replicas, 4, DownloadPolicy::default(), None)
    }

    fn snapshot_with_margin(
        stats: &ReplicaStats,
        replicas: &ReplicaList,
        margin: Duration,
    ) -> RoutingSnapshot {
        stats.snapshot(
            replicas,
            4,
            DownloadPolicy {
                replica_locality_margin: margin,
                ..DownloadPolicy::default()
            },
            None,
        )
    }

    fn best(stats: &ReplicaStats, replicas: &ReplicaList, remaining: Duration) -> Option<usize> {
        snapshot(stats, replicas).best(|_| true, remaining)
    }

    fn best_with_margin(
        stats: &ReplicaStats,
        replicas: &ReplicaList,
        margin: Duration,
        remaining: Duration,
    ) -> Option<usize> {
        snapshot_with_margin(stats, replicas, margin).best(|_| true, remaining)
    }

    fn best_at(stats: &ReplicaStats, replicas: &ReplicaList, bytes: u64) -> Option<usize> {
        stats
            .snapshot(replicas, bytes, DownloadPolicy::default(), None)
            .best(|_| true, Duration::from_secs(10))
    }

    #[tokio::test(start_paused = true)]
    async fn latency_and_relative_locality_choose_between_healthy_copies() {
        for (latencies, expected) in [
            ([3, 5, 6], 0),
            ([20, 5, 6], 1),
            ([20, 10, 4], 2),
            ([3, 2, 6], 0),
        ] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            for (replica, millis) in replicas.iter().zip(latencies) {
                stats.seed_latency(replica, millis);
            }
            assert_eq!(
                best(&stats, &replicas, Duration::from_secs(1)),
                Some(expected)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_protects_low_latency_local_and_preserves_relative_factor() {
        let replicas = replicas();
        let margin = Duration::from_millis(10);

        // Sub-ms / low-ms Capacitor-like jitter (1.6 ms local vs 1.05 ms peer):
        // pure 1.5x (margin = 0) flips to peer (1.05 * 1.5 = 1.575 < 1.6), while the default
        // 3 ms margin (and a raised 10 ms margin) keeps healthy reads local.
        let stats = ReplicaStats::default();
        stats.seed(
            &replicas[0],
            Sample {
                requested_bytes: 4,
                first_byte: Duration::from_micros(1_600),
                body_bytes: 4,
                body: Some(Duration::ZERO),
            },
        );
        stats.seed(
            &replicas[1],
            Sample {
                requested_bytes: 4,
                first_byte: Duration::from_micros(1_050),
                body_bytes: 4,
                body: Some(Duration::ZERO),
            },
        );
        stats.seed_latency(&replicas[2], 3);
        assert_eq!(
            best_with_margin(&stats, &replicas, Duration::ZERO, Duration::from_secs(1)),
            Some(1)
        );
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
        assert_eq!(
            best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
            Some(0)
        );

        // Default 3 ms margin keeps local up to peer + 3 ms and flips once local exceeds it.
        for (latencies, expected) in [([3, 1, 2], 0), ([4, 1, 2], 0), ([5, 1, 2], 1)] {
            let stats = ReplicaStats::default();
            for (replica, millis) in replicas.iter().zip(latencies) {
                stats.seed_latency(replica, millis);
            }
            assert_eq!(
                best(&stats, &replicas, Duration::from_secs(1)),
                Some(expected),
                "default margin latencies={latencies:?}"
            );
        }

        // With margin = 10 ms, local wins up to peer + 10 ms, loses once genuinely slower, and
        // slower latencies (> 2 * margin) still govern via the 1.5x relative factor.
        for (latencies, expected) in [
            ([5, 1, 2], 0),
            ([11, 1, 2], 0),
            ([12, 1, 2], 1),
            ([12, 3, 1], 2),
            ([55, 40, 50], 0),
            ([65, 40, 50], 1),
        ] {
            let stats = ReplicaStats::default();
            for (replica, millis) in replicas.iter().zip(latencies) {
                stats.seed_latency(replica, millis);
            }
            assert_eq!(
                best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
                Some(expected),
                "latencies={latencies:?}"
            );
        }

        // Even Duration::MAX never saturates peer-vs-peer ordering when index 0 is unavailable.
        let stats = ReplicaStats::default();
        for (replica, millis) in replicas.iter().zip([500, 50, 5]) {
            stats.seed_latency(replica, millis);
        }
        assert_eq!(
            best_with_margin(&stats, &replicas, Duration::MAX, Duration::from_secs(1)),
            Some(0)
        );
        assert_eq!(
            best_with_margin(&stats, &replicas, Duration::MAX, Duration::from_millis(100)),
            Some(2)
        );
        let timeline = RequestTimeline::default();
        begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Failure);
        assert_eq!(
            best_with_margin(&stats, &replicas, Duration::MAX, Duration::from_secs(1)),
            Some(2)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_preserves_failover_stalls_unmeasured_clamping_and_rescues() {
        let replicas = replicas();
        let margin = Duration::from_millis(10);

        // Unmeasured peer never displaces healthy local, but rescues a stalled local replica once
        // the third overdue copy outlasts preferred + margin.
        let stats = ReplicaStats::default();
        stats.seed_latency(&replicas[0], 2);
        assert_eq!(
            best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
            Some(0)
        );
        let timeline = RequestTimeline::default();
        let active: Vec<_> = (0..3)
            .map(|_| begin(&stats, &replicas[0], None, &timeline))
            .collect();
        advance(Duration::from_millis(10)).await;
        assert_eq!(
            best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
            Some(0)
        );
        advance(Duration::from_millis(5)).await;
        assert_eq!(
            best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
            Some(1)
        );
        drop(active);

        // Failure and overload bypass the locality margin immediately.
        for outcome in [Outcome::Failure, Outcome::Overload] {
            let stats = ReplicaStats::default();
            for (replica, millis) in replicas.iter().zip([2, 1, 3]) {
                stats.seed_latency(replica, millis);
            }
            begin(&stats, &replicas[0], None, &timeline).complete(outcome);
            assert_eq!(
                best_with_margin(&stats, &replicas, margin, Duration::from_secs(1)),
                Some(1)
            );
        }

        // For primary == 0, deadline rescue schedules only rank peers > 0 and are invariant to
        // replica_locality_margin.
        let stats = ReplicaStats::default();
        for (replica, millis) in replicas.iter().zip([2, 1, 3]) {
            stats.seed_latency(replica, millis);
        }
        let baseline = snapshot(&stats, &replicas).rescue_schedule(0, false);
        assert_eq!(
            snapshot_with_margin(&stats, &replicas, margin).rescue_schedule(0, false),
            baseline
        );
        assert_eq!(
            snapshot_with_margin(&stats, &replicas, Duration::MAX).rescue_schedule(0, false),
            baseline
        );

        // For a non-preferred primary (index 1), deadline rescues follow the same steady-state
        // locality preference as fallback and hedging when index 0 is healthy, while putting
        // healthy peers ahead of a deprioritized index 0 regardless of margin.
        let stats = ReplicaStats::default();
        for (replica, millis) in replicas.iter().zip([15, 1, 9]) {
            stats.seed_latency(replica, millis);
        }
        let healthy_order: Vec<_> = snapshot_with_margin(&stats, &replicas, margin)
            .rescue_schedule(1, false)
            .into_iter()
            .map(|rescue| rescue.index)
            .collect();
        assert_eq!(healthy_order, [0, 2]);
        begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Failure);
        let deprioritized_order: Vec<_> = snapshot_with_margin(&stats, &replicas, Duration::MAX)
            .rescue_schedule(1, false)
            .into_iter()
            .map(|rescue| rescue.index)
            .collect();
        assert_eq!(deprioritized_order, [2, 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_governs_recovery_probes() {
        let replicas = replicas();
        let margin = Duration::from_millis(10);
        let timeline = RequestTimeline::default();

        // A deprioritized peer whose median + margin cannot beat healthy local is not probed.
        let stats = ReplicaStats::default();
        for (replica, millis) in replicas.iter().zip([2, 1, 3]) {
            stats.seed_latency(replica, millis);
        }
        begin(&stats, &replicas[1], None, &timeline).complete(Outcome::Failure);
        advance(Duration::from_secs(40)).await;
        let (index, probe) =
            snapshot_with_margin(&stats, &replicas, margin).primary(Duration::from_secs(1));
        assert_eq!(index, 0);
        assert!(probe.is_none());

        // Once local degrades past peer + margin, the deprioritized peer becomes probe-eligible.
        for _ in 0..32 {
            stats.seed_latency(&replicas[0], 20);
        }
        let (index, probe) =
            snapshot_with_margin(&stats, &replicas, margin).primary(Duration::from_secs(1));
        assert_eq!(index, 1);
        assert!(probe.is_some());
        drop(probe);

        // An unmeasured deprioritized peer also skips probing when margin >= local latency, since
        // even a 0 ms peer cannot beat local once penalized.
        let stats = ReplicaStats::default();
        stats.seed_latency(&replicas[0], 2);
        begin(&stats, &replicas[1], None, &timeline).complete(Outcome::Failure);
        advance(Duration::from_secs(40)).await;
        let (index, probe) =
            snapshot_with_margin(&stats, &replicas, margin).primary(Duration::from_secs(1));
        assert_eq!(index, 0);
        assert!(probe.is_none());

        // Deprioritized index 0 is always probed once eligible, even under Duration::MAX margin.
        let stats = ReplicaStats::default();
        for (replica, millis) in replicas.iter().zip([2, 1, 3]) {
            stats.seed_latency(replica, millis);
        }
        begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Failure);
        advance(Duration::from_secs(40)).await;
        let (index, probe) =
            snapshot_with_margin(&stats, &replicas, Duration::MAX).primary(Duration::from_secs(1));
        assert_eq!(index, 0);
        assert!(probe.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn replica_locality_margin_governs_should_spill() {
        let replicas = replicas();
        let margin = Duration::from_millis(10);

        let stats = ReplicaStats::default();
        stats.seed_latency(&replicas[0], 1);
        stats.seed_latency(&replicas[1], 1);
        let routing = snapshot_with_margin(&stats, &replicas, margin);

        // Peer cost is 11 ms; local wait of 5 ms (total 6 ms) stays local, 12 ms (total 13 ms)
        // spills.
        assert!(!routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: false,
                active: 64,
                waiting: 4,
                predicted_wait: Some(Duration::from_millis(5)),
                head_wait: Duration::from_millis(1),
            }
        ));
        assert!(routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: false,
                active: 64,
                waiting: 64,
                predicted_wait: Some(Duration::from_millis(12)),
                head_wait: Duration::from_millis(8),
            }
        ));

        // Cold start (neither replica measured): spills across headroom instead of piling onto one
        // unmeasured replica. Once index 0 is measured, an unmeasured peer is clamped to index 0's
        // latency and gets the locality margin so microbursts stay local while deep queues spill.
        let cold = snapshot_with_margin(&ReplicaStats::default(), &replicas, margin);
        let full_zero_wait = ReplicaHeadroom {
            has_headroom: false,
            active: 64,
            waiting: 0,
            predicted_wait: None,
            head_wait: Duration::ZERO,
        };
        assert!(cold.should_spill(1, 0, full_zero_wait));
        assert!(cold.should_spill(2, 1, full_zero_wait));

        let warm_local_only = ReplicaStats::default();
        warm_local_only.seed_latency(&replicas[0], 1);
        let routing_warm_local = snapshot_with_margin(&warm_local_only, &replicas, margin);
        assert!(!routing_warm_local.should_spill(
            1,
            0,
            ReplicaHeadroom {
                predicted_wait: Some(Duration::from_millis(5)),
                ..full_zero_wait
            }
        ));
        assert!(routing_warm_local.should_spill(
            1,
            0,
            ReplicaHeadroom {
                predicted_wait: Some(Duration::from_millis(12)),
                ..full_zero_wait
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn an_occasional_large_body_does_not_displace_the_preferred_copy() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..10 {
            stats.seed(&replicas[0], Sample::from_millis(5, 4096, 2));
            stats.seed(&replicas[1], Sample::from_millis(20, 4096, 2));
        }
        stats.seed(&replicas[0], Sample::from_millis(5, 2 * MIB, 100));
        assert_eq!(best(&stats, &replicas, Duration::from_secs(10)), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn request_tails_and_feasibility_follow_the_routed_size() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..4 {
            stats.seed(&replicas[0], Sample::from_millis(20, 4096, 1));
            stats.seed(&replicas[0], Sample::from_millis(20, 16 * MIB, 180));
        }
        let remaining = Duration::from_millis(150);
        for (bytes, tail, feasible) in [(4096, 21, true), (16 * MIB, 200, false)] {
            let routing = stats.snapshot(&replicas, bytes, DownloadPolicy::default(), None);
            let predicted = routing.tail(0).unwrap();
            assert!(
                predicted.abs_diff(Duration::from_millis(tail)) < Duration::from_millis(1),
                "{bytes}: {predicted:?}"
            );
            assert_eq!(routing.feasible(0, remaining), feasible);
        }
    }

    /// With one snapshot per interval, each replica's turn to refit still comes.
    #[tokio::test(start_paused = true)]
    async fn sparse_snapshots_refit_every_replica_in_turn() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for replica in replicas.iter() {
            for _ in 0..8 {
                stats.seed_latency(replica, 10);
            }
        }
        snapshot(&stats, &replicas);
        let mut routing = None;
        for _ in 0..replicas.len() {
            advance(LATENCY_SNAPSHOT_INTERVAL).await;
            for replica in replicas.iter() {
                stats.seed_latency(replica, 30);
            }
            routing = Some(snapshot(&stats, &replicas));
        }
        let routing = routing.unwrap();
        for index in 0..replicas.len() {
            assert_eq!(
                routing.tail(index),
                Some(Duration::from_millis(30)),
                "{index}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn elapsed_time_and_pre_failure_completions_do_not_restore_health() {
        let stats = ReplicaStats::default();
        let replica = &replicas()[0];
        let timeline = RequestTimeline::default();
        timeline.start();
        timeline.receive_headers(4);
        let old = (0..RECOVERY_SUCCESSES)
            .map(|_| begin(&stats, replica, None, &timeline))
            .collect::<Vec<_>>();
        begin(&stats, replica, None, &timeline).complete(Outcome::Failure);
        for observation in old {
            observation.complete(success());
        }
        advance(Duration::from_secs(300)).await;
        assert!(stats.entry(replica).lock().deprioritized);
        assert_eq!(stats.entry(replica).lock().recovery_successes, 0);
        for _ in 0..RECOVERY_SUCCESSES - 1 {
            stats.seed_latency(replica, 3);
        }
        assert!(stats.entry(replica).lock().deprioritized);
        stats.seed_latency(replica, 3);
        assert!(!stats.entry(replica).lock().deprioritized);
    }

    #[tokio::test(start_paused = true)]
    async fn probing_is_exclusive_and_a_success_preserves_failure_history() {
        for local_latency in [None, Some(3)] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            for (replica, millis) in replicas.iter().zip([local_latency, Some(5), Some(6)]) {
                if let Some(millis) = millis {
                    stats.seed_latency(replica, millis);
                }
            }
            let timeline = RequestTimeline::default();
            begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Failure);
            advance(Duration::from_secs(37)).await;
            let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
            assert_eq!(index, 0);
            assert!(probe.is_some());
            assert_eq!(
                snapshot(&stats, &replicas)
                    .primary(Duration::from_secs(1))
                    .0,
                1
            );
            timeline.start();
            let observation = begin(&stats, &replicas[0], probe, &timeline);
            advance(Duration::from_millis(3)).await;
            timeline.receive_headers(4);
            observation.complete(success());
            assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(1));
            let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
            assert_eq!(index, 0);
            assert!(probe.is_some());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn validated_latency_excludes_delayed_accounting() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, streaming) in replicas.iter().zip([false, true]) {
            let timeline = RequestTimeline::default();
            let observation = begin_sized(&stats, replica, None, &timeline, 2);
            timeline.start();
            advance(Duration::from_millis(1)).await;
            if streaming {
                timeline.receive_headers(4);
            }
            advance(Duration::from_millis(3)).await;
            let validated = success();
            advance(Duration::from_millis(20)).await;
            observation.complete(validated);

            let model = stats.model(replica);
            assert_eq!(model.request.tail(4), Some(Duration::from_millis(4)));
            let first_byte_ms = if streaming { 1 } else { 4 };
            assert_eq!(
                model.first_byte.hedge_delay(4),
                Some(Duration::from_millis(first_byte_ms))
            );
            assert_eq!(
                model.body.hedge_delay(4),
                streaming.then_some(Duration::from_millis(3))
            );
        }
    }

    /// Before a replica has a median, canceled copies raise its routing latency directly, or
    /// a replica that never completes a read would keep looking instant.
    #[tokio::test(start_paused = true)]
    async fn canceled_copies_slow_a_replica_with_no_measurements() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for replica in replicas.iter().skip(1) {
            stats.seed_latency(replica, 100);
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(10)), Some(0));
        let timeline = RequestTimeline::default();
        for _ in 0..10 {
            let canceled = begin(&stats, &replicas[0], None, &timeline);
            advance(Duration::from_millis(500)).await;
            drop(canceled);
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(10)), Some(1));
    }

    /// A slow recovery probe raises routing latency only as any read does, since a replica
    /// that looks slow gets no reads to correct it.
    #[tokio::test(start_paused = true)]
    async fn a_slow_probe_does_not_send_reads_away_at_once() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([10, 30, 60]) {
            for _ in 0..4 {
                stats.seed_latency(replica, millis);
            }
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
        stats.entry(&replicas[0]).lock().record(
            Instant::now(),
            &Sample::from_millis(100, 4, 0),
            true,
        );
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
    }

    /// A recovery probe at a size the model has not observed has no ratio to lower the
    /// routing factor with.
    #[tokio::test(start_paused = true)]
    async fn a_probe_at_an_unobserved_size_leaves_the_routing_factor_alone() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..12 {
            stats.seed_latency(&replicas[0], 10);
        }
        stats.model(&replicas[0]);
        for _ in 0..20 {
            stats.seed_latency(&replicas[0], 30);
        }
        let entry = stats.entry(&replicas[0]);
        let before = entry.lock().routing_factor();
        assert!(before > 1.5, "{before}");
        entry
            .lock()
            .record(Instant::now(), &Sample::from_millis(10, 16 * MIB, 0), true);
        let after = entry.lock().routing_factor();
        assert!((after - before).abs() < 1e-9, "{before} became {after}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_successful_probe_replaces_routing_history_but_not_estimates() {
        for probe_succeeds in [false, true] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            for (replica, millis) in replicas.iter().zip([30, 50, 60]) {
                stats.seed_latency(replica, millis);
            }
            for _ in 0..4 {
                stats.seed(&replicas[0], Sample::from_millis(9, 4 * MIB, 250));
            }
            let timeline = RequestTimeline::default();
            begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Failure);
            advance(Duration::from_secs(37)).await;
            let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
            assert_eq!(index, 0);
            timeline.start();
            let observation = begin(&stats, &replicas[0], probe, &timeline);
            advance(Duration::from_millis(3)).await;
            if probe_succeeds {
                timeline.receive_headers(4);
                observation.complete(success());
            } else {
                observation.complete(Outcome::Failure);
            }
            let latency = snapshot(&stats, &replicas).replicas[0].raw_latency;
            assert_eq!(
                latency.abs_diff(Duration::from_millis(3)) < Duration::from_micros(1),
                probe_succeeds,
                "{latency:?}"
            );
            assert_eq!(
                stats.model(&replicas[0]).body.tail(4 * MIB),
                Some(Duration::from_millis(250))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_slowdown_moves_routing_before_the_model_refits() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([3, 5, 6]) {
            for _ in 0..16 {
                stats.seed_latency(replica, millis);
            }
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
        for _ in 0..5 {
            stats.seed_latency(&replicas[0], 30);
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(1));
    }

    /// A run of large reads on the local replica does not send its small reads elsewhere.
    #[tokio::test(start_paused = true)]
    async fn routing_compares_latency_at_the_read_size() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..4 {
            stats.seed(&replicas[0], Sample::from_millis(5, 4096, 1));
            stats.seed(&replicas[0], Sample::from_millis(5, 8 * MIB, 95));
        }
        for replica in replicas.iter().skip(1) {
            stats.seed(replica, Sample::from_millis(19, 4096, 1));
        }
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
    }

    /// Copies of a size beyond a replica's history neither slow its routing at known sizes
    /// nor make it look fast at the new size.
    #[tokio::test(start_paused = true)]
    async fn sizes_a_replica_cannot_predict_do_not_steer_routing() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..20 {
            stats.seed(&replicas[0], Sample::from_millis(5, 4096, 0));
            stats.seed(&replicas[1], Sample::from_millis(19, 4096, 0));
        }
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
        let timeline = RequestTimeline::default();
        let canceled = begin_sized(&stats, &replicas[0], None, &timeline, 8 * MIB);
        advance(Duration::from_millis(300)).await;
        drop(canceled);
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
        for _ in 0..6 {
            stats.seed(&replicas[0], Sample::from_millis(5, 8 * MIB, 95));
        }
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
        advance(LATENCY_SNAPSHOT_INTERVAL).await;
        stats.model(&replicas[0]);
        assert_eq!(best_at(&stats, &replicas, 8 * MIB), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn beyond_its_history_a_replica_is_no_faster_than_at_its_largest_size() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..4 {
            stats.seed(&replicas[0], Sample::from_millis(300, 4096, 0));
            stats.seed(&replicas[1], Sample::from_millis(10, 8 * MIB, 50));
        }
        assert_eq!(best_at(&stats, &replicas, 8 * MIB), Some(1));
    }

    /// Once the median catches up to a shift, the routing factor no longer counts it.
    #[tokio::test(start_paused = true)]
    async fn a_refit_does_not_count_a_shift_twice() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([10, 40, 50]) {
            for _ in 0..16 {
                stats.seed_latency(replica, millis);
            }
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
        for _ in 0..40 {
            stats.seed_latency(&replicas[0], 30);
        }
        stats.model(&replicas[0]);
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
    }

    /// A refit that learns how size affects latency explains the factor's deviation rather
    /// than inflating it to keep a stale prediction.
    #[tokio::test(start_paused = true)]
    async fn a_refit_learning_size_does_not_inflate_the_factor() {
        for slow_large_reads in [0, 3] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            stats.seed(&replicas[0], Sample::from_millis(200, 16 * MIB, 0));
            best_at(&stats, &replicas, 4096);
            for _ in 0..slow_large_reads {
                stats.seed(&replicas[0], Sample::from_millis(400, 16 * MIB, 0));
            }
            stats.seed(&replicas[0], Sample::from_millis(5, 4096, 0));
            advance(LATENCY_SNAPSHOT_INTERVAL).await;
            let routing = stats.snapshot(&replicas, 4096, DownloadPolicy::default(), None);
            assert!(
                routing.replicas[0].raw_latency < Duration::from_millis(20),
                "{slow_large_reads}: {:?}",
                routing.replicas[0].raw_latency
            );
        }
    }

    /// A canceled copy raises routing latency in proportion at other sizes, rather than by
    /// its whole overrun.
    #[tokio::test(start_paused = true)]
    async fn a_canceled_large_copy_does_not_send_small_reads_away() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..4 {
            stats.seed(&replicas[0], Sample::from_millis(5, 4096, 0));
            stats.seed(&replicas[0], Sample::from_millis(5, 16 * MIB, 195));
        }
        for replica in replicas.iter().skip(1) {
            stats.seed(replica, Sample::from_millis(15, 4096, 0));
        }
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
        let timeline = RequestTimeline::default();
        let canceled = begin_sized(&stats, &replicas[0], None, &timeline, 16 * MIB);
        advance(Duration::from_millis(600)).await;
        drop(canceled);
        assert_eq!(best_at(&stats, &replicas, 4096), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_instant_probe_keeps_routing_latency_finite() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        stats.seed(&replicas[0], Sample::from_millis(5, 4096, 0));
        best_at(&stats, &replicas, 4096);
        stats.entry(&replicas[0]).lock().record(
            Instant::now(),
            &Sample::from_millis(0, 4096, 0),
            true,
        );
        let timeline = RequestTimeline::default();
        let canceled = begin_sized(&stats, &replicas[0], None, &timeline, 4096);
        advance(Duration::from_millis(50)).await;
        drop(canceled);
        best_at(&stats, &replicas, 4096);
    }

    /// A first replica last measured as slow is still probed once stale, or it could never
    /// win its reads back after recovering.
    #[tokio::test(start_paused = true)]
    async fn a_stale_first_replica_is_probed_however_slow_it_was() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([60, 20, 25]) {
            stats.seed_latency(replica, millis);
        }
        advance(RECOVERY_INTERVAL).await;
        let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
        assert_eq!(index, 0);
        assert!(probe.is_some());
    }

    /// Likewise a first replica that only canceled copies have made look slow, since only a
    /// read can clear their routing latency.
    #[tokio::test(start_paused = true)]
    async fn a_stale_unmeasured_first_replica_is_probed() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for replica in replicas.iter().skip(1) {
            stats.seed_latency(replica, 100);
        }
        let timeline = RequestTimeline::default();
        let canceled = begin(&stats, &replicas[0], None, &timeline);
        advance(Duration::from_secs(2)).await;
        drop(canceled);
        let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
        assert_eq!(index, 1);
        assert!(probe.is_none());
        advance(RECOVERY_INTERVAL).await;
        let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
        assert_eq!(index, 0);
        assert!(probe.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_copys_stall_threshold_follows_its_announced_length() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([3, 5, 6]) {
            stats.seed_latency(replica, millis);
        }
        let timeline = RequestTimeline::default();
        let mut active = (0..3)
            .map(|_| begin(&stats, &replicas[0], None, &timeline))
            .collect::<Vec<_>>();
        for observation in &mut active {
            observation.expect(Duration::from_millis(100));
        }
        advance(Duration::from_millis(20)).await;
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn metrics_callbacks_run_without_holding_statistics_locks() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for replica in replicas.iter() {
            stats.seed_latency(replica, 3);
            stats.model(replica);
        }
        let mut exported = 0;
        stats.export_replica_metrics(|replica, metrics| {
            assert_eq!(
                metrics
                    .request
                    .as_ref()
                    .map(|estimate| estimate.largest_bytes),
                Some(4)
            );
            let entry = stats
                .by_replica
                .try_get_mut(replica)
                .try_unwrap()
                .expect("metrics callbacks must not hold a map lock");
            assert!(entry.value().try_lock().is_some());
            exported += 1;
        });
        assert_eq!(exported, replicas.len());
    }

    #[tokio::test(start_paused = true)]
    async fn unmeasured_transfers_receive_the_cold_timeout_allowance() {
        let stats = ReplicaStats::default();
        let replica = ReplicaName::new("local").unwrap();
        let page = 16 * MIB;
        // A page read of a small object.
        stats.seed(
            &replica,
            Sample {
                requested_bytes: page,
                first_byte: Duration::from_millis(20),
                body_bytes: 4096,
                body: Some(Duration::from_millis(1)),
            },
        );
        let model = stats.model(&replica);
        let unmeasured = Duration::from_millis(100);
        assert_eq!(model.body.tail(4096), Some(Duration::from_millis(1)));
        assert_eq!(model.body.tail(page), None);
        for (announced, allowance) in [(None, 21), (Some(4096), 21), (Some(page), 120)] {
            assert_eq!(
                model.timeout_allowance(page, announced, unmeasured),
                Duration::from_millis(allowance),
                "{announced:?}"
            );
        }
        let cold = ReplicaStats::default().model(&replica);
        assert_eq!(cold.timeout_allowance(page, None, unmeasured), unmeasured);
        assert_eq!(
            cold.timeout_allowance(page, Some(4096), unmeasured),
            Duration::from_millis(200)
        );

        for _ in 0..4 {
            stats.seed(
                &replica,
                Sample {
                    requested_bytes: page,
                    first_byte: Duration::from_millis(20),
                    body_bytes: 4 * MIB,
                    body: Some(Duration::from_millis(251)),
                },
            );
        }
        advance(LATENCY_SNAPSHOT_INTERVAL).await;
        let model = stats.model(&replica);
        assert!(
            model
                .body
                .tail(page)
                .unwrap()
                .abs_diff(Duration::from_millis(1001))
                <= Duration::from_millis(1)
        );
        assert_eq!(model.request.tail(page), Some(Duration::from_millis(271)));

        // An understated requested size whose announced body is past a flat request
        // model's reach still preserves the requested-size floor.
        let stats = ReplicaStats::default();
        for bytes in [4096, 65_536] {
            for _ in 0..4 {
                stats.seed(&replica, Sample::from_millis(10, bytes, 200));
            }
        }
        let model = stats.model(&replica);
        assert_eq!(model.request.tail(page), None);
        assert_eq!(model.request.tail(4096), Some(Duration::from_millis(210)));
        assert_eq!(model.body.tail(page), None);
        assert_eq!(
            model.timeout_allowance(4096, Some(page), Duration::from_millis(20)),
            Duration::from_millis(210)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_allowance_caps_phase_sum_unless_the_body_tail_exceeds_request_tail() {
        let stats = ReplicaStats::default();
        let replica = ReplicaName::new("local").unwrap();
        for _ in 0..4 {
            stats.seed(&replica, Sample::from_millis(300, 4, 50));
            stats.seed(&replica, Sample::from_millis(50, 4, 300));
        }
        let model = stats.model(&replica);
        assert_eq!(model.first_byte.tail(4), Some(Duration::from_millis(300)));
        assert_eq!(model.body.tail(4), Some(Duration::from_millis(300)));
        assert_eq!(model.request.tail(4), Some(Duration::from_millis(350)));
        assert_eq!(
            model.timeout_allowance(4, Some(4), Duration::from_millis(100)),
            Duration::from_millis(350)
        );

        let page = 16 * MIB;
        let stats = ReplicaStats::default();
        for _ in 0..199 {
            stats.seed(
                &replica,
                Sample {
                    requested_bytes: page,
                    first_byte: Duration::from_millis(20),
                    body_bytes: 4096,
                    body: Some(Duration::from_millis(1)),
                },
            );
        }
        stats.seed(&replica, Sample::from_millis(20, page, 600));
        let model = stats.model(&replica);
        assert_eq!(model.request.tail(page), Some(Duration::from_millis(21)));
        assert_eq!(model.body.tail(page), Some(Duration::from_millis(600)));
        assert_eq!(
            model.timeout_allowance(page, Some(page), Duration::from_millis(100)),
            Duration::from_millis(620)
        );

        // Slow unfinished headers can lift first_byte above request; the cap still holds
        // at first_byte rather than adding body on top.
        let stats = ReplicaStats::default();
        stats.seed(&replica, Sample::from_millis(10, 4, 10));
        let timeline = RequestTimeline::default();
        timeline.start();
        let unfinished = begin(&stats, &replica, None, &timeline);
        advance(Duration::from_millis(495)).await;
        timeline.receive_headers(4);
        drop(unfinished);
        advance(LATENCY_SNAPSHOT_INTERVAL).await;
        let model = stats.model(&replica);
        assert_eq!(model.first_byte.tail(4), Some(Duration::from_millis(495)));
        assert_eq!(model.body.tail(4), Some(Duration::from_millis(10)));
        assert_eq!(model.request.tail(4), Some(Duration::from_millis(20)));
        assert_eq!(
            model.timeout_allowance(4, Some(4), Duration::from_millis(100)),
            Duration::from_millis(495)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unfinished_copies_measure_only_headers_they_received() {
        let stats = ReplicaStats::default();
        let replica = ReplicaName::new("local").unwrap();
        stats.seed(&replica, Sample::from_millis(10, 4, 1));
        for (received_headers, outcome) in
            [(false, None), (true, None), (true, Some(Outcome::Failure))]
        {
            let timeline = RequestTimeline::default();
            timeline.start();
            let observation = begin(&stats, &replica, None, &timeline);
            if received_headers {
                advance(Duration::from_millis(30)).await;
                timeline.receive_headers(4);
            }
            advance(Duration::from_millis(500)).await;
            match outcome {
                Some(outcome) => observation.complete(outcome),
                None => drop(observation),
            }
        }
        advance(LATENCY_SNAPSHOT_INTERVAL).await;
        let model = stats.model(&replica);
        assert_eq!(model.first_byte.tail(4), Some(Duration::from_millis(30)));
        assert_eq!(model.body.tail(4), Some(Duration::from_millis(1)));
        assert_eq!(model.request.tail(4), Some(Duration::from_millis(11)));
    }

    /// One or two slow copies may be unlucky; three overdue copies are a stall.
    #[tokio::test(start_paused = true)]
    async fn a_stall_takes_three_overdue_copies() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([3, 5, 6]) {
            stats.seed_latency(replica, millis);
        }
        let timeline = RequestTimeline::default();
        let mut active = Vec::new();
        for stalled in [false, false, true] {
            active.push(begin(&stats, &replicas[0], None, &timeline));
            advance(Duration::from_millis(20)).await;
            assert_eq!(
                best(&stats, &replicas, Duration::from_secs(1)),
                Some(usize::from(stalled))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_and_cancelled_reads_affect_routing_without_poisoning_health() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([3, 5, 6]) {
            stats.seed_latency(replica, millis);
        }
        let timeline = RequestTimeline::default();
        let active = (0..3)
            .map(|_| begin(&stats, &replicas[0], None, &timeline))
            .collect::<Vec<_>>();
        advance(Duration::from_millis(22)).await;
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(1));
        drop(active);
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(1));
        stats.seed_latency(&replicas[0], 3);
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_outlier_stops_steering_reads_away_once_its_rise_decays() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for (replica, millis) in replicas.iter().zip([3, 4, 5]) {
            stats.seed_latency(replica, millis);
        }
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
        let timeline = RequestTimeline::default();
        let stall = begin(&stats, &replicas[0], None, &timeline);
        advance(Duration::from_millis(100)).await;
        drop(stall);
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(1));
        advance(Duration::from_secs(10)).await;
        assert_eq!(best(&stats, &replicas, Duration::from_secs(1)), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn reads_within_their_own_request_tail_are_not_stalls() {
        for (requested, stalled) in [(16 * MIB, false), (4096, true)] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            for _ in 0..4 {
                stats.seed(&replicas[0], Sample::from_millis(20, 4096, 1));
                stats.seed(&replicas[0], Sample::from_millis(20, 16 * MIB, 180));
            }
            for replica in replicas.iter().skip(1) {
                stats.seed_latency(replica, 250);
            }
            let timeline = RequestTimeline::default();
            let _active = (0..3)
                .map(|_| begin_sized(&stats, &replicas[0], None, &timeline, requested))
                .collect::<Vec<_>>();
            advance(Duration::from_millis(500)).await;
            assert_eq!(
                best(&stats, &replicas, Duration::from_secs(10)),
                Some(usize::from(stalled)),
                "{requested}"
            );
            advance(Duration::from_millis(400)).await;
            assert_eq!(best(&stats, &replicas, Duration::from_secs(10)), Some(1));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn copies_of_unpredicted_sizes_are_not_stalls() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for _ in 0..4 {
            stats.seed(&replicas[0], Sample::from_millis(20, 4096, 1));
        }
        for replica in replicas.iter().skip(1) {
            stats.seed_latency(replica, 250);
        }
        let timeline = RequestTimeline::default();
        let _active = (0..3)
            .map(|_| begin_sized(&stats, &replicas[0], None, &timeline, 16 * MIB))
            .collect::<Vec<_>>();
        advance(Duration::from_millis(500)).await;
        assert_eq!(best(&stats, &replicas, Duration::from_secs(10)), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_overloaded_primary_does_not_delay_rescues_past_the_deadline() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        for replica in replicas.iter() {
            stats.seed_latency(replica, 4_000);
        }
        let timeline = RequestTimeline::default();
        begin(&stats, &replicas[0], None, &timeline).complete(Outcome::Overload);
        let routing = snapshot(&stats, &replicas);
        let budget = DownloadPolicy::default().download_timeout;
        for rescue in routing.rescue_schedule(0, false) {
            assert!(rescue.after + routing.tail(rescue.index).unwrap() < budget);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn neutral_outcomes_and_idle_peers_preserve_local_preference() {
        for peer_latencies in [None, Some([60, 150])] {
            let stats = ReplicaStats::default();
            let replicas = replicas();
            snapshot(&stats, &replicas);
            stats.seed_latency(&replicas[0], 10);
            if let Some(latencies) = peer_latencies {
                for (replica, millis) in replicas.iter().skip(1).zip(latencies) {
                    stats.seed_latency(replica, millis);
                }
            }
            let timeline = RequestTimeline::default();
            let active = (0..3)
                .map(|_| begin(&stats, &replicas[0], None, &timeline))
                .collect::<Vec<_>>();
            advance(Duration::from_secs(1)).await;
            for observation in active {
                observation.complete(Outcome::Neutral);
            }
            advance(Duration::from_secs(60)).await;
            let (index, probe) = snapshot(&stats, &replicas).primary(Duration::from_secs(1));
            assert_eq!(index, 0);
            assert!(probe.is_none());
            assert!(!stats.entry(&replicas[0]).lock().deprioritized);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn should_spill_returns_false_when_primary_regains_headroom_with_zero_active() {
        let stats = ReplicaStats::default();
        let replicas = replicas();
        stats.seed_latency(&replicas[0], 10);
        stats.seed_latency(&replicas[1], 12);
        let routing = snapshot(&stats, &replicas);

        assert!(!routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: true,
                active: 0,
                waiting: 0,
                predicted_wait: None,
                head_wait: Duration::ZERO,
            }
        ));
        assert!(routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: false,
                active: 1,
                waiting: 0,
                predicted_wait: None,
                head_wait: Duration::ZERO,
            }
        ));
        assert!(!routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: false,
                active: 64,
                waiting: 0,
                predicted_wait: None,
                head_wait: Duration::ZERO,
            }
        ));
        assert!(routing.should_spill(
            1,
            0,
            ReplicaHeadroom {
                has_headroom: false,
                active: 64,
                waiting: 1,
                predicted_wait: None,
                head_wait: Duration::from_millis(10),
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn permit_timing_uses_observed_median_and_hedge_delay() {
        let stats = ReplicaStats::default();
        let replica = ReplicaName::new("s3").unwrap();
        assert!(stats.model(&replica).permit_timing(4096).is_none());

        // Bimodal warm (30 ms, 60%) / cold (110 ms, 40%) at 1 MiB.
        for _ in 0..60 {
            stats.seed(&replica, Sample::from_millis(30, MIB, 0));
        }
        for _ in 0..40 {
            stats.seed(&replica, Sample::from_millis(110, MIB, 0));
        }
        let model = stats.model(&replica);
        assert!(model.permit_timing(4096).is_none());
        let timing = model.permit_timing(MIB).expect("observed at 1 MiB");
        assert_eq!(timing.expected_hold, Duration::from_millis(30));
        // Overdue threshold waits past normal cold mode (>= 110 ms) without false-triggering.
        assert!(timing.overdue_after >= Duration::from_millis(110));

        // 2% 1000 ms blips stay capped at 5x median (150 ms).
        let blip_replica = ReplicaName::new("blip").unwrap();
        for i in 0..100 {
            let ms = if i % 50 == 0 { 1000 } else { 30 };
            stats.seed(&blip_replica, Sample::from_millis(ms, MIB, 0));
        }
        let blip_timing = stats.model(&blip_replica).permit_timing(MIB).unwrap();
        assert_eq!(blip_timing.expected_hold, Duration::from_millis(30));
        assert!(blip_timing.overdue_after <= Duration::from_millis(150));
    }

    /// Sizes in distinct bands, from small reads to whole pages.
    const ROUTED_SIZES: [u64; 4] = [4 * KIB, 64 * KIB, MIB, 16 * MIB];
    /// Speed shifts span 4x and jitter 1.56x, so a size observed at one speed can route up
    /// to 6.25x from its observations once other sizes see another.
    const ROUTING_SLACK: f64 = 8.0;

    #[derive(Debug, Clone)]
    enum Finish {
        Success { jitter_percent: u32, probe: bool },
        Cancel { elapsed_percent: u32 },
    }

    #[derive(Debug, Clone)]
    enum Event {
        Copy {
            size: usize,
            finish: Finish,
        },
        /// Every size slows down or speeds up by the same factor.
        Shift {
            percent: u32,
        },
        Idle {
            secs: u64,
        },
    }

    fn event() -> impl Strategy<Value = Event> {
        let finish = prop_oneof![
            9 => (80_u32..=125, proptest::bool::weighted(0.1))
                .prop_map(|(jitter_percent, probe)| Finish::Success { jitter_percent, probe }),
            2 => (25_u32..=800).prop_map(|elapsed_percent| Finish::Cancel { elapsed_percent }),
        ];
        prop_oneof![
            11 => (0..ROUTED_SIZES.len(), finish)
                .prop_map(|(size, finish)| Event::Copy { size, finish }),
            1 => (50_u32..=200).prop_map(|percent| Event::Shift { percent }),
            1 => (1_u64..=60).prop_map(|secs| Event::Idle { secs }),
        ]
    }

    /// A replica whose latency is linear in size, scaled by its current speed.
    struct Backend {
        fixed_ms: f64,
        ms_per_mib: f64,
        speed: f64,
    }

    impl Backend {
        fn latency(&self, size: usize, percent: u32) -> Duration {
            let ms = self.fixed_ms + self.ms_per_mib * ROUTED_SIZES[size] as f64 / MIB as f64;
            Duration::from_secs_f64(ms * self.speed * f64::from(percent) / 100_000.0)
        }
    }

    /// Routes a read as a download does, which is when models refit.
    fn route(stats: &ReplicaStats, replicas: &ReplicaList, size: usize) -> Duration {
        stats
            .snapshot(
                replicas,
                ROUTED_SIZES[size],
                DownloadPolicy::default(),
                None,
            )
            .replicas[0]
            .raw_latency
    }

    fn record_success(stats: &Mutex<ReplicaHistory>, bytes: u64, latency: Duration, probe: bool) {
        let mut stats = stats.lock();
        let now = Instant::now();
        let generation = stats.generation;
        let sample = Sample {
            requested_bytes: bytes,
            first_byte: latency,
            body_bytes: bytes,
            body: Some(Duration::ZERO),
        };
        stats.record(now, &sample, probe);
        stats.succeed(now, generation, probe);
    }

    async fn follow_latency(
        mut backend: Backend,
        events: Vec<(u64, Event)>,
    ) -> Result<(), TestCaseError> {
        let stats = ReplicaStats::default();
        let replicas = ReplicaList::from(ReplicaName::new("bucket").unwrap());
        let entry = stats.entry(&replicas[0]);
        let mut successes = 0;
        // The range of latencies observed at each size, and the first success that observed it.
        let mut observed: [(Duration, Duration, Option<u64>); ROUTED_SIZES.len()] =
            std::array::from_fn(|_| (Duration::MAX, Duration::ZERO, None));
        for (gap_ms, event) in events {
            advance(Duration::from_millis(gap_ms)).await;
            let (size, finish) = match event {
                Event::Copy { size, finish } => (size, finish),
                Event::Shift { percent } => {
                    backend.speed = f64::from(percent) / 100.0;
                    continue;
                }
                Event::Idle { secs } => {
                    advance(Duration::from_secs(secs)).await;
                    continue;
                }
            };
            let latency = route(&stats, &replicas, size);
            {
                let stats = entry.lock();
                // The factor averages recent reads against the current model, starting at 1.
                let model = stats.estimates.request.model();
                let ratios = stats
                    .recent
                    .iter()
                    .filter_map(|read| match model.median(read.bytes) {
                        Some(Median::Observed(median)) => {
                            Some(read.latency.div_duration_f64(median))
                        }
                        _ => None,
                    })
                    .fold((1.0_f64, 1.0_f64), |(low, high), ratio| {
                        (low.min(ratio), high.max(ratio))
                    });
                let factor = stats.routing_factor();
                prop_assert!(
                    ratios.0 - 1e-9 <= factor && factor <= ratios.1 + 1e-9,
                    "factor {factor} outside {ratios:?}"
                );
                let (low, high, first) = &observed[size];
                // A size is judged once a fit includes its first observation.
                let judged =
                    first.is_some_and(|first| stats.estimates.request.fitted_updates() >= first);
                let scaled = latency.div_f64(1.0 + stats.routing_excess(Instant::now()));
                prop_assert!(
                    !judged
                        || (low.div_f64(ROUTING_SLACK) <= scaled
                            && scaled <= high.mul_f64(ROUTING_SLACK)),
                    "{scaled:?} routed where {low:?}..={high:?} was observed"
                );
            }
            match finish {
                Finish::Success {
                    jitter_percent,
                    probe,
                } => {
                    let latency = backend.latency(size, jitter_percent);
                    successes += 1;
                    let (low, high, first) = &mut observed[size];
                    *low = (*low).min(latency);
                    *high = (*high).max(latency);
                    first.get_or_insert(successes);
                    record_success(&entry, ROUTED_SIZES[size], latency, probe);
                }
                Finish::Cancel { elapsed_percent } => {
                    let timeline = RequestTimeline::default();
                    let copy =
                        begin_sized(&stats, &replicas[0], None, &timeline, ROUTED_SIZES[size]);
                    advance(backend.latency(size, elapsed_percent)).await;
                    drop(copy);
                }
            }
        }
        // Once the replica settles, routing latency converges on its latency at each size.
        for _ in 0..50 {
            for (size, &bytes) in ROUTED_SIZES.iter().enumerate() {
                advance(OBSERVATION_SPACING).await;
                route(&stats, &replicas, size);
                let latency = backend.latency(size, 100);
                record_success(&entry, bytes, latency, false);
            }
        }
        advance(Duration::from_secs(60)).await;
        for size in 0..ROUTED_SIZES.len() {
            let routed = route(&stats, &replicas, size);
            let latency = backend.latency(size, 100);
            prop_assert!(
                latency.mul_f64(0.8) <= routed && routed <= latency.mul_f64(1.25),
                "{routed:?} routed for a settled {latency:?}"
            );
        }
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// The routing factor stays within the ratios of recent reads to the current model,
        /// routing latency stays near what each size has observed, and both settle once the
        /// replica does.
        #[test]
        fn routing_latency_follows_observed_latency(
            fixed_ms in 3.0_f64..50.0,
            ms_per_mib in 0.0_f64..20.0,
            events in collection::vec((20_u64..=150, event()), 1..200),
        ) {
            let backend = Backend { fixed_ms, ms_per_mib, speed: 1.0 };
            tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(follow_latency(backend, events))?;
        }
    }

    /// Histories the property test found, each of which routed a size 8-50x from what it
    /// had observed.
    #[tokio::test(start_paused = true)]
    async fn routing_latency_follows_observed_latency_in_found_histories() {
        let success = |size, jitter_percent, probe| {
            let finish = Finish::Success {
                jitter_percent,
                probe,
            };
            (20, Event::Copy { size, finish })
        };
        let read = |size, jitter_percent| success(size, jitter_percent, false);
        let probe = |size, jitter_percent| success(size, jitter_percent, true);
        let shift = |percent| (20, Event::Shift { percent });
        let cancel = |size, elapsed_percent| {
            let finish = Finish::Cancel { elapsed_percent };
            (20, Event::Copy { size, finish })
        };
        for (fixed_ms, ms_per_mib, events) in [
            // A slope fit to noise extrapolated 16 MiB reads far beyond the largest size.
            (
                28.3,
                0.0,
                vec![
                    read(0, 80),
                    read(0, 80),
                    shift(122),
                    read(0, 80),
                    read(1, 80),
                    probe(3, 80),
                    read(0, 80),
                ],
            ),
            // One observed size predicted smaller ones.
            (
                3.0,
                5.35,
                vec![
                    read(3, 80),
                    read(3, 80),
                    read(3, 80),
                    read(3, 80),
                    probe(0, 80),
                    read(3, 80),
                ],
            ),
            // A probe at a poorly fit size set the factor for every size.
            (
                6.17,
                19.89,
                vec![
                    read(2, 80),
                    read(2, 80),
                    read(0, 80),
                    read(2, 80),
                    read(2, 80),
                    shift(109),
                    read(0, 80),
                    read(0, 80),
                    read(3, 114),
                    probe(0, 98),
                    read(2, 80),
                ],
            ),
            // Reads at two speeds, with cancellations at both.
            (
                20.48,
                19.53,
                vec![
                    read(0, 80),
                    cancel(0, 84),
                    cancel(1, 538),
                    read(3, 110),
                    cancel(1, 146),
                    read(0, 80),
                    shift(50),
                    read(2, 80),
                    cancel(2, 792),
                    read(2, 80),
                    read(2, 80),
                    read(2, 80),
                    read(0, 80),
                    read(0, 80),
                ],
            ),
        ] {
            let backend = Backend {
                fixed_ms,
                ms_per_mib,
                speed: 1.0,
            };
            follow_latency(backend, events).await.unwrap();
        }
    }
}
