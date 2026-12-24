use std::{collections::VecDeque, sync::Arc, time::Duration};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{DownloadError, DownloadLimits, ReplicaLimits};
use crate::types::{Priority, ReplicaName};

/// Exponential time constant (seconds) for grant-pace and wave-cadence estimation.
const PACE_TAU_SECS: f64 = 0.5;
/// A queue younger than this is absorbing a burst rather than standing.
const BURST_WINDOW: Duration = Duration::from_millis(100);
/// The shortest a copy may wait in a standing queue, so short reads are not shed.
pub(super) const MIN_WAIT: Duration = Duration::from_millis(100);
/// Maximum wait on a final per-replica queue (unless `allowance` is larger), so short bursts are
/// absorbed without building multi-second queues under sustained overload.
const FINAL_REPLICA_WAIT_CAP: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy)]
struct DownloadCaps {
    max_bytes: u64,
    normal_max_bytes: u64,
    max_requests: u32,
    normal_max_requests: u32,
}

impl DownloadCaps {
    const fn limit_bytes(self, priority: Priority) -> u64 {
        match priority {
            Priority::Normal => self.normal_max_bytes,
            Priority::High => self.max_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GrantSample {
    generation: u64,
    granted_at: Instant,
    held: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitGrant {
    Single(Option<GrantSample>),
    Both(Option<GrantSample>),
    RetryGlobal,
}

#[derive(Debug, Clone, Copy)]
enum GrantSource {
    /// Active permit freed capacity: stamp grants with the current queue generation, release time,
    /// and how long the releasing permit was held.
    ActiveRelease(Instant),
    /// Unconsumed waiter grant returned to its queue: preserve its original sample while the queue
    /// priority and generation still match.
    Transfer(Priority, Option<GrantSample>),
    /// Unblocking behind an abandoned waiter (no active permit freed): do not sample pace.
    Unblock,
}

impl GrantSource {
    fn sample_for(
        self,
        priority: Priority,
        generation: u64,
        clock: &mut Option<Instant>,
    ) -> Option<GrantSample> {
        match self {
            Self::ActiveRelease(acquired_at) => {
                let granted_at = *clock.get_or_insert_with(Instant::now);
                Some(GrantSample {
                    generation,
                    granted_at,
                    held: granted_at.saturating_duration_since(acquired_at),
                })
            }
            Self::Transfer(source_priority, sample) if source_priority == priority => {
                sample.filter(|sample| sample.generation == generation)
            }
            Self::Transfer(..) | Self::Unblock => None,
        }
    }
}

#[derive(Debug)]
struct WaiterEntry {
    id: u64,
    bytes: u64,
    tx: oneshot::Sender<WaitGrant>,
    /// Paired global reservation `(priority, bytes)` for waiters queued on a per-replica budget so
    /// releasing capacity can atomically hand off both global and replica permits.
    paired_global: Option<(Priority, u64)>,
}

/// Copies waiting for admission, whose wait is predicted from consumed permit grants.
#[derive(Debug, Default)]
struct Queue {
    waiting: u32,
    /// When the queue last became non-empty.
    formed_at: Option<Instant>,
    /// Earliest and latest consumed grant timestamps in the current standing queue.
    grant_bounds: Option<(Instant, Instant)>,
    /// Continuous time-decayed elapsed seconds and consumed grant count (`interval = secs /
    /// grants`).
    decayed_secs: f64,
    decayed_grants: f64,
    /// Time-weighted inter-grant gap (`cadence = gap_sum / gap_weight`), dominated by gaps between
    /// release waves rather than microsecond spacings inside a wave.
    gap_sum: f64,
    gap_weight: f64,
    /// Time-decayed hold duration of permits whose release produced consumed grants
    /// (`held = held_sum / held_weight`), flooring stall detection before a full service cycle has
    /// elapsed so an initial synchronized wave does not trigger false stalls.
    held_sum: f64,
    held_weight: f64,
}

impl Queue {
    /// Returns `(interval, cadence)`: per-grant pace and time-weighted gap between grant waves.
    fn pace(&self) -> Option<(Duration, Duration)> {
        if self.decayed_grants <= 0.0 || self.gap_weight <= 0.0 {
            return None;
        }
        let interval = Duration::try_from_secs_f64(self.decayed_secs / self.decayed_grants)
            .ok()
            .filter(|interval| !interval.is_zero())?;
        let cadence = Duration::try_from_secs_f64(self.gap_sum / self.gap_weight)
            .ok()?
            .max(interval);
        Some((interval, cadence))
    }

    fn held_duration(&self) -> Duration {
        if self.held_weight <= 0.0 {
            return Duration::ZERO;
        }
        Duration::try_from_secs_f64(self.held_sum / self.held_weight).unwrap_or_default()
    }

    #[cfg(test)]
    fn interval(&self) -> Option<Duration> {
        self.pace().map(|(interval, _)| interval)
    }

    /// Predicts wait from per-grant `interval` and wave `cadence`: at least one `cadence` when
    /// fewer than a wave of copies are queued, counting down by `elapsed` until `cadence` and
    /// growing continuously with overdue time once `elapsed` outlasts the stall cadence. Before a
    /// full permit hold duration has elapsed between grants, `stall_cadence` is floored by the
    /// releasing permits' hold duration so a synchronized first wave does not infer a microsecond
    /// stall cadence before the second wave arrives. For single-grant waves (`cadence == interval`
    /// once `span >= held`), this reduces to `interval * (waiting + 1) - elapsed` while
    /// `elapsed <= interval` and `max(interval * waiting, elapsed)` during a stall.
    fn predicted_wait(&self, now: Instant) -> Option<Duration> {
        let (first, last) = self.grant_bounds?;
        let (interval, cadence) = self.pace()?;
        let elapsed = now.saturating_duration_since(last);
        let total = interval.saturating_mul(self.waiting + 1).max(cadence);
        let span = last.saturating_duration_since(first);
        let held = self.held_duration();
        let stall_cadence = if span < held {
            cadence.max(held)
        } else {
            cadence
        };
        let wait = if elapsed <= cadence {
            total.saturating_sub(elapsed).max(interval)
        } else if elapsed <= stall_cadence {
            total
                .checked_sub(elapsed)
                .filter(|remaining| !remaining.is_zero())?
                .max(interval)
        } else {
            let stall = elapsed.saturating_sub(stall_cadence.saturating_sub(interval));
            total.saturating_sub(stall_cadence).max(stall)
        };
        Some(wait)
    }

    /// Decrements queue depth and returns whether the queue became empty.
    fn leave(&mut self) -> bool {
        self.waiting -= 1;
        if self.waiting == 0 {
            *self = Self::default();
            return true;
        }
        false
    }

    fn record_grant(&mut self, granted_at: Instant, held: Duration) {
        if self.waiting == 0 {
            return;
        }
        let held_secs = held.as_secs_f64();
        let Some((first, last)) = self.grant_bounds else {
            self.grant_bounds = Some((granted_at, granted_at));
            self.held_sum = held_secs;
            self.held_weight = 1.0;
            return;
        };
        if granted_at >= last {
            let dt = granted_at.saturating_duration_since(last).as_secs_f64();
            self.grant_bounds = Some((first, granted_at));
            let neg_x = -dt / PACE_TAU_SECS;
            let decay = neg_x.exp();
            let weight = -neg_x.exp_m1();
            self.decayed_secs = self.decayed_secs * decay + dt;
            self.decayed_grants = self.decayed_grants * decay + 1.0;
            self.gap_sum = self.gap_sum * decay + dt * weight;
            self.gap_weight = self.gap_weight * decay + weight;
            self.held_sum = self.held_sum * decay + held_secs;
            self.held_weight = self.held_weight * decay + 1.0;
        } else if granted_at < first {
            let dt = first.saturating_duration_since(granted_at).as_secs_f64();
            let age = last.saturating_duration_since(first).as_secs_f64();
            self.grant_bounds = Some((granted_at, last));
            let atten = (-age / PACE_TAU_SECS).exp();
            let weight = -(-dt / PACE_TAU_SECS).exp_m1();
            self.decayed_secs += dt * atten;
            self.decayed_grants += atten;
            self.gap_sum += dt * weight * atten;
            self.gap_weight += weight * atten;
            let held_atten = (-(age + dt) / PACE_TAU_SECS).exp();
            self.held_sum += held_secs * held_atten;
            self.held_weight += held_atten;
        } else {
            let age = last.saturating_duration_since(granted_at).as_secs_f64();
            let atten = (-age / PACE_TAU_SECS).exp();
            self.decayed_grants += atten;
            self.held_sum += held_secs * atten;
            self.held_weight += atten;
        }
    }
}

/// FIFO waiter queue paired with grant-interval wait prediction.
#[derive(Debug, Default)]
struct WaiterQueue {
    next_waiter_id: u64,
    /// Incremented whenever the queue empties so delayed samples from a previous standing queue
    /// cannot affect a newly formed one.
    generation: u64,
    waiters: VecDeque<WaiterEntry>,
    queue: Queue,
}

impl WaiterQueue {
    fn is_empty(&self) -> bool {
        self.waiters.is_empty()
    }

    fn waiting(&self) -> u32 {
        self.queue.waiting
    }

    fn front(&self) -> Option<&WaiterEntry> {
        self.waiters.front()
    }

    fn pop_front(&mut self) -> Option<WaiterEntry> {
        let waiter = self.waiters.pop_front()?;
        if self.queue.leave() {
            self.generation = self.generation.wrapping_add(1);
        }
        Some(waiter)
    }

    fn record_grant(&mut self, sample: Option<GrantSample>) {
        if let Some(sample) = sample
            && sample.generation == self.generation
        {
            self.queue.record_grant(sample.granted_at, sample.held);
        }
    }

    fn enqueue(
        &mut self,
        bytes: u64,
        now: Instant,
        track_burst: bool,
        paired_global: Option<(Priority, u64)>,
    ) -> (u64, oneshot::Receiver<WaitGrant>) {
        if track_burst {
            self.queue.formed_at.get_or_insert(now);
        }
        self.queue.waiting += 1;
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        let (tx, rx) = oneshot::channel();
        self.waiters.push_back(WaiterEntry {
            id,
            bytes,
            tx,
            paired_global,
        });
        (id, rx)
    }

    fn remove(&mut self, id: u64) -> bool {
        if let Some(position) = self.waiters.iter().position(|entry| entry.id == id) {
            self.waiters.remove(position);
            if self.queue.leave() {
                self.generation = self.generation.wrapping_add(1);
            }
            return true;
        }
        false
    }
}

/// Cancel-safe wait guard: if dropped after capacity was granted via `oneshot`, immediately
/// releases that capacity; otherwise removes the waiter and wakes any unblocked waiters behind it.
struct WaitGuard<'a> {
    admission: &'a DownloadAdmission,
    priority: Priority,
    id: u64,
    bytes: u64,
    rx: oneshot::Receiver<WaitGrant>,
    paired_global: Option<(Priority, u64)>,
    active: bool,
}

impl<'a> WaitGuard<'a> {
    fn new(
        admission: &'a DownloadAdmission,
        priority: Priority,
        id: u64,
        bytes: u64,
        rx: oneshot::Receiver<WaitGrant>,
        paired_global: Option<(Priority, u64)>,
    ) -> Self {
        Self {
            admission,
            priority,
            id,
            bytes,
            rx,
            paired_global,
            active: true,
        }
    }

    async fn wait(mut self, latest_start: Instant) -> Result<WaitGrant, DownloadError> {
        let grant = timeout_at(latest_start, &mut self.rx)
            .await
            .map_err(|_| DownloadError::AdmissionTimeout)?
            .map_err(|_| DownloadError::AdmissionTimeout)?;
        self.active = false;
        Ok(grant)
    }
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.rx.close();
        match self.rx.try_recv() {
            Ok(WaitGrant::Single(sample)) => {
                self.admission.release(
                    self.priority,
                    self.bytes,
                    GrantSource::Transfer(self.priority, sample),
                );
            }
            Ok(WaitGrant::Both(sample)) => {
                let global = self
                    .admission
                    .paired_global
                    .as_ref()
                    .expect("paired grant requires paired global admission");
                let (g_prio, g_bytes) = self
                    .paired_global
                    .expect("paired grant requires paired global reservation");
                release_paired(
                    global,
                    g_prio,
                    g_bytes,
                    GrantSource::Unblock,
                    self.admission,
                    self.bytes,
                    GrantSource::Transfer(Priority::High, sample),
                );
            }
            Ok(WaitGrant::RetryGlobal) => {}
            Err(_) => {
                if let Some(global) = &self.admission.paired_global {
                    let mut g = global.state.lock();
                    let mut r = self.admission.state.lock();
                    if r.queues[self.priority.index()].remove(self.id) && r.has_waiters() {
                        grant_replica_waiters(
                            &mut g,
                            global.caps,
                            &mut r,
                            self.admission.caps,
                            GrantSource::Unblock,
                        );
                    }
                } else {
                    let mut state = self.admission.state.lock();
                    if state.queues[self.priority.index()].remove(self.id) && state.has_waiters() {
                        state.grant_waiters(self.admission.caps, GrantSource::Unblock);
                    }
                }
            }
        }
    }
}

#[derive(Debug, Default)]
struct BudgetState {
    reserved_bytes: [u64; Priority::COUNT],
    reserved_requests: [u32; Priority::COUNT],
    queues: [WaiterQueue; Priority::COUNT],
}

impl BudgetState {
    fn total_reserved_bytes(&self) -> u64 {
        self.reserved_bytes[Priority::Normal.index()] + self.reserved_bytes[Priority::High.index()]
    }

    fn total_reserved_requests(&self) -> u32 {
        self.reserved_requests[Priority::Normal.index()]
            + self.reserved_requests[Priority::High.index()]
    }

    fn free_bytes(&self, priority: Priority, caps: DownloadCaps) -> u64 {
        let total_free = caps.max_bytes.saturating_sub(self.total_reserved_bytes());
        match priority {
            Priority::High => total_free,
            Priority::Normal => caps
                .normal_max_bytes
                .saturating_sub(self.reserved_bytes[Priority::Normal.index()])
                .min(total_free),
        }
    }

    fn free_requests(&self, priority: Priority, caps: DownloadCaps) -> u32 {
        let total_free = caps
            .max_requests
            .saturating_sub(self.total_reserved_requests());
        match priority {
            Priority::High => total_free,
            Priority::Normal => caps
                .normal_max_requests
                .saturating_sub(self.reserved_requests[Priority::Normal.index()])
                .min(total_free),
        }
    }

    fn has_waiters(&self) -> bool {
        !self.queues[Priority::High.index()].is_empty()
            || !self.queues[Priority::Normal.index()].is_empty()
    }

    fn has_waiters_ahead(&self, priority: Priority) -> bool {
        !self.queues[Priority::High.index()].is_empty()
            || (priority == Priority::Normal && !self.queues[Priority::Normal.index()].is_empty())
    }

    fn has_headroom(&self, priority: Priority, bytes: u64, caps: DownloadCaps) -> bool {
        !self.has_waiters_ahead(priority)
            && self.free_requests(priority, caps) > 0
            && bytes <= self.free_bytes(priority, caps)
    }

    fn reserve(&mut self, priority: Priority, bytes: u64) {
        let idx = priority.index();
        self.reserved_bytes[idx] += bytes;
        self.reserved_requests[idx] += 1;
    }

    fn try_reserve(&mut self, priority: Priority, bytes: u64, caps: DownloadCaps) -> bool {
        if !self.has_headroom(priority, bytes, caps) {
            return false;
        }
        self.reserve(priority, bytes);
        true
    }

    fn try_enqueue_waiter(
        &mut self,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
        paired_global: Option<(Priority, u64)>,
    ) -> Result<(u64, oneshot::Receiver<WaitGrant>, Instant), DownloadError> {
        let now = Instant::now();
        let waiters = &mut self.queues[priority.index()];
        let latest_start = if let Some(expected) = expected {
            let standing = waiters
                .queue
                .formed_at
                .is_some_and(|formed_at| now.saturating_duration_since(formed_at) >= BURST_WINDOW);
            match now.checked_add(expected.max(MIN_WAIT)) {
                Some(patience) if standing => latest_start.min(patience),
                _ => latest_start,
            }
        } else {
            latest_start
        };
        if now
            .checked_add(waiters.queue.predicted_wait(now).unwrap_or_default())
            .is_none_or(|eta| eta >= latest_start)
        {
            return Err(DownloadError::AdmissionTimeout);
        }
        let (id, rx) = waiters.enqueue(bytes, now, expected.is_some(), paired_global);
        Ok((id, rx, latest_start))
    }

    fn release(&mut self, priority: Priority, bytes: u64) {
        let idx = priority.index();
        self.reserved_bytes[idx] -= bytes;
        self.reserved_requests[idx] -= 1;
    }

    /// Directly hands freed capacity to waiters in strict FIFO order per priority (`High` ahead of
    /// `Normal`), so smaller arrivals and `try_acquire` callers cannot starve a large head waiter.
    fn grant_waiters(&mut self, caps: DownloadCaps, source: GrantSource) {
        let mut clock = None;
        for priority in [Priority::High, Priority::Normal] {
            if priority == Priority::Normal && !self.queues[Priority::High.index()].is_empty() {
                break;
            }
            let idx = priority.index();
            while let Some(front) = self.queues[idx].front() {
                if self.free_requests(priority, caps) == 0
                    || front.bytes > self.free_bytes(priority, caps)
                {
                    break;
                }
                let Some(waiter) = self.queues[idx].pop_front() else {
                    break;
                };
                if waiter.tx.is_closed() {
                    continue;
                }
                let sample = (!self.queues[idx].is_empty())
                    .then(|| source.sample_for(priority, self.queues[idx].generation, &mut clock))
                    .flatten();
                if waiter.tx.send(WaitGrant::Single(sample)).is_ok() {
                    self.reserve(priority, waiter.bytes);
                }
            }
        }
    }
}

/// Grants freed per-replica capacity while holding both `global` and `replica` locks (in strict
/// `global -> replica` order). Paired waiters receive both permits atomically when global capacity
/// fits (without jumping ahead of queued high-priority global waiters), or `RetryGlobal` if global
/// is now the bottleneck so they never strand behind an idle replica.
fn grant_replica_waiters(
    global: &mut BudgetState,
    global_caps: DownloadCaps,
    replica: &mut BudgetState,
    replica_caps: DownloadCaps,
    source: GrantSource,
) {
    let r_idx = Priority::High.index();
    let mut clock = None;
    while let Some(front) = replica.queues[r_idx].front() {
        if replica.free_requests(Priority::High, replica_caps) == 0
            || front.bytes > replica.free_bytes(Priority::High, replica_caps)
        {
            break;
        }
        let Some(waiter) = replica.queues[r_idx].pop_front() else {
            break;
        };
        if waiter.tx.is_closed() {
            continue;
        }
        let mut next_sample = || {
            (!replica.queues[r_idx].is_empty())
                .then(|| {
                    source.sample_for(Priority::High, replica.queues[r_idx].generation, &mut clock)
                })
                .flatten()
        };
        match waiter.paired_global {
            None => {
                if waiter.tx.send(WaitGrant::Single(next_sample())).is_ok() {
                    replica.reserve(Priority::High, waiter.bytes);
                }
            }
            Some((priority, g_bytes)) => {
                let high_global_waiting = priority == Priority::Normal
                    && !global.queues[Priority::High.index()].is_empty();
                let global_fits = !high_global_waiting
                    && global.free_requests(priority, global_caps) > 0
                    && g_bytes <= global.free_bytes(priority, global_caps);
                if global_fits {
                    if waiter.tx.send(WaitGrant::Both(next_sample())).is_ok() {
                        global.reserve(priority, g_bytes);
                        replica.reserve(Priority::High, waiter.bytes);
                    }
                } else {
                    let _ = waiter.tx.send(WaitGrant::RetryGlobal);
                }
            }
        }
    }
}

fn release_paired(
    global: &DownloadAdmission,
    priority: Priority,
    global_bytes: u64,
    global_source: GrantSource,
    replica: &DownloadAdmission,
    replica_bytes: u64,
    replica_source: GrantSource,
) {
    let mut g = global.state.lock();
    g.release(priority, global_bytes);
    {
        let mut r = replica.state.lock();
        r.release(Priority::High, replica_bytes);
        if r.has_waiters() {
            grant_replica_waiters(&mut g, global.caps, &mut r, replica.caps, replica_source);
        }
    }
    if g.has_waiters() {
        g.grant_waiters(global.caps, global_source);
    }
}

pub(super) struct DownloadPermit {
    admission: Option<Arc<DownloadAdmission>>,
    priority: Priority,
    bytes: u64,
    acquired_at: Instant,
}

impl DownloadPermit {
    fn into_parts(mut self) -> (Arc<DownloadAdmission>, Priority, u64, Instant) {
        let admission = self.admission.take().expect("permit already consumed");
        (admission, self.priority, self.bytes, self.acquired_at)
    }
}

impl Drop for DownloadPermit {
    fn drop(&mut self) {
        if let Some(admission) = self.admission.take() {
            admission.release(
                self.priority,
                self.bytes,
                GrantSource::ActiveRelease(self.acquired_at),
            );
        }
    }
}

#[derive(Debug)]
pub(super) struct DownloadAdmission {
    caps: DownloadCaps,
    paired_global: Option<Arc<DownloadAdmission>>,
    state: Mutex<BudgetState>,
}

impl DownloadAdmission {
    fn from_caps(caps: DownloadCaps, paired_global: Option<Arc<DownloadAdmission>>) -> Arc<Self> {
        Arc::new(Self {
            caps,
            paired_global,
            state: Mutex::new(BudgetState::default()),
        })
    }

    pub(super) fn new(limits: DownloadLimits) -> Arc<Self> {
        Self::from_caps(
            DownloadCaps {
                max_bytes: limits.max_inflight_bytes,
                normal_max_bytes: limits.normal_max_bytes(),
                max_requests: limits.max_inflight_requests,
                normal_max_requests: limits.normal_max_requests(),
            },
            None,
        )
    }

    pub(super) fn memory_stats(&self) -> [(Priority, u64, u64); Priority::COUNT] {
        let reserved = self.state.lock().reserved_bytes;
        Priority::ALL.map(|priority| {
            (
                priority,
                reserved[priority.index()],
                self.caps.limit_bytes(priority),
            )
        })
    }

    pub(super) fn headroom(&self, priority: Priority, bytes: u64) -> ReplicaHeadroom {
        let state = self.state.lock();
        let queue = &state.queues[priority.index()];
        let has_headroom = bytes <= self.caps.limit_bytes(priority)
            && state.has_headroom(priority, bytes, self.caps);
        ReplicaHeadroom {
            has_headroom,
            active: state.total_reserved_requests(),
            waiting: queue.waiting(),
            predicted_wait: if has_headroom {
                None
            } else {
                queue.queue.predicted_wait(Instant::now())
            },
        }
    }

    fn admission_metrics(&self, priority: Priority, track_bytes: bool) -> ReplicaAdmissionMetrics {
        let state = self.state.lock();
        let idx = priority.index();
        ReplicaAdmissionMetrics {
            inflight_requests: state.reserved_requests[idx],
            inflight_bytes: track_bytes.then_some(state.reserved_bytes[idx]),
            waiting: state.queues[idx].waiting(),
        }
    }

    #[cfg(test)]
    fn reserved_bytes(&self, priority: Priority) -> u64 {
        self.state.lock().reserved_bytes[priority.index()]
    }

    fn new_permit(self: &Arc<Self>, priority: Priority, bytes: u64) -> DownloadPermit {
        DownloadPermit {
            admission: Some(Arc::clone(self)),
            priority,
            bytes,
            acquired_at: Instant::now(),
        }
    }

    fn release(&self, priority: Priority, bytes: u64, source: GrantSource) {
        if let Some(global) = &self.paired_global {
            let mut g = global.state.lock();
            let mut r = self.state.lock();
            r.release(priority, bytes);
            if r.has_waiters() {
                grant_replica_waiters(&mut g, global.caps, &mut r, self.caps, source);
            }
        } else {
            let mut state = self.state.lock();
            state.release(priority, bytes);
            if state.has_waiters() {
                state.grant_waiters(self.caps, source);
            }
        }
    }

    pub(super) fn check_fits(&self, priority: Priority, bytes: u64) -> Result<(), DownloadError> {
        let limit_bytes = self.caps.limit_bytes(priority);
        if bytes > limit_bytes {
            return Err(DownloadError::AdmissionExhausted {
                requested_bytes: bytes,
                limit_bytes,
            });
        }
        Ok(())
    }

    /// Free capacity admits a copy at once. Otherwise it queues while it can still start by
    /// `latest_start`. When `expected` is `Some`, a standing queue (older than `BURST_WINDOW`)
    /// caps waits to `expected.max(MIN_WAIT)` so copies are not delayed behind sustained global
    /// overload; when `expected` is `None` (per-replica admission), copies absorb bursts up to
    /// `latest_start`. A copy whose predicted wait already reaches `latest_start` fails at once.
    pub(super) async fn acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
    ) -> Result<DownloadPermit, DownloadError> {
        self.check_fits(priority, bytes)?;
        let (waiter_id, rx, latest_start) = {
            let mut state = self.state.lock();
            if state.try_reserve(priority, bytes, self.caps) {
                return Ok(self.new_permit(priority, bytes));
            }
            state.try_enqueue_waiter(priority, bytes, latest_start, expected, None)?
        };

        let grant = WaitGuard::new(self, priority, waiter_id, bytes, rx, None)
            .wait(latest_start)
            .await?;
        let WaitGrant::Single(sample) = grant else {
            unreachable!("unpaired waiter expects single grant");
        };
        if sample.is_some() {
            self.state.lock().queues[priority.index()].record_grant(sample);
        }
        Ok(self.new_permit(priority, bytes))
    }

    pub(super) fn try_acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
    ) -> Option<DownloadPermit> {
        if bytes > self.caps.limit_bytes(priority) {
            return None;
        }
        let mut state = self.state.lock();
        if !state.try_reserve(priority, bytes, self.caps) {
            return None;
        }
        drop(state);
        Some(self.new_permit(priority, bytes))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReplicaHeadroom {
    pub has_headroom: bool,
    pub active: u32,
    pub waiting: u32,
    pub predicted_wait: Option<Duration>,
}

impl Default for ReplicaHeadroom {
    fn default() -> Self {
        Self {
            has_headroom: true,
            active: 0,
            waiting: 0,
            predicted_wait: None,
        }
    }
}

/// Scrape-time snapshot of one replica's per-replica admission usage and queue depth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplicaAdmissionMetrics {
    pub inflight_requests: u32,
    pub inflight_bytes: Option<u64>,
    pub waiting: u32,
}

/// Per-replica concurrency and byte admission for a single registered backend.
#[derive(Debug)]
pub(super) struct ReplicaAdmission {
    limits: ReplicaLimits,
    caps: DownloadCaps,
    paired_global: Option<Arc<DownloadAdmission>>,
    by_replica: DashMap<ReplicaName, Arc<DownloadAdmission>>,
}

impl ReplicaAdmission {
    pub(super) fn new(
        limits: ReplicaLimits,
        paired_global: Option<Arc<DownloadAdmission>>,
    ) -> Arc<Self> {
        debug_assert!(limits.is_enabled());
        let max_bytes = limits.max_inflight_bytes.unwrap_or(u64::MAX);
        let max_requests = limits.max_inflight_requests.unwrap_or(u32::MAX);
        Arc::new(Self {
            limits,
            caps: DownloadCaps {
                max_bytes,
                normal_max_bytes: max_bytes,
                max_requests,
                normal_max_requests: max_requests,
            },
            paired_global,
            by_replica: DashMap::new(),
        })
    }

    fn budget(&self, replica: &ReplicaName) -> Arc<DownloadAdmission> {
        if let Some(budget) = self.by_replica.get(replica) {
            return Arc::clone(&budget);
        }
        Arc::clone(
            &self.by_replica.entry(replica.clone()).or_insert_with(|| {
                DownloadAdmission::from_caps(self.caps, self.paired_global.clone())
            }),
        )
    }

    fn charge(&self, body_bytes: u64) -> u64 {
        if self.limits.max_inflight_bytes.is_some() {
            self.limits.charge_bytes(body_bytes)
        } else {
            0
        }
    }

    pub(super) fn check_fits(&self, body_bytes: u64) -> Result<(), DownloadError> {
        let requested_bytes = self.charge(body_bytes);
        if requested_bytes > self.caps.max_bytes {
            return Err(DownloadError::AdmissionExhausted {
                requested_bytes,
                limit_bytes: self.caps.max_bytes,
            });
        }
        Ok(())
    }

    pub(super) fn headroom(&self, replica: &ReplicaName, body_bytes: u64) -> ReplicaHeadroom {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return ReplicaHeadroom {
                has_headroom: false,
                active: 0,
                waiting: 0,
                predicted_wait: None,
            };
        }
        self.by_replica
            .get(replica)
            .map_or_else(ReplicaHeadroom::default, |budget| {
                budget.headroom(Priority::High, charge)
            })
    }

    pub(super) const fn limits(&self) -> ReplicaLimits {
        self.limits
    }

    pub(super) fn observe_metrics(&self, mut f: impl FnMut(&ReplicaName, ReplicaAdmissionMetrics)) {
        let track_bytes = self.limits.max_inflight_bytes.is_some();
        for entry in &self.by_replica {
            f(
                entry.key(),
                entry.value().admission_metrics(Priority::High, track_bytes),
            );
        }
    }

    pub(super) fn try_acquire(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
    ) -> Option<DownloadPermit> {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return None;
        }
        if let Some(budget) = self.by_replica.get(replica) {
            return budget.try_acquire(Priority::High, charge);
        }
        self.budget(replica).try_acquire(Priority::High, charge)
    }

    #[cfg(test)]
    pub(super) async fn acquire(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
        latest_start: Instant,
    ) -> Result<DownloadPermit, DownloadError> {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return Err(DownloadError::AdmissionExhausted {
                requested_bytes: charge,
                limit_bytes: self.caps.max_bytes,
            });
        }
        self.budget(replica)
            .acquire(Priority::High, charge, latest_start, None)
            .await
    }
}

/// Combined admission permits held for the lifetime of an active backend copy.
///
/// Releasing a paired permit coordinates `global -> replica` lock order so waiting per-replica
/// copies receive both permits atomically without ping-ponging between the two queues.
pub(super) struct CopyPermit {
    global: Arc<DownloadAdmission>,
    priority: Priority,
    global_bytes: u64,
    global_acquired_at: Instant,
    replica: Option<(Arc<DownloadAdmission>, u64, Instant)>,
}

impl CopyPermit {
    pub(super) fn from_global(permit: DownloadPermit) -> Self {
        let (global, priority, global_bytes, global_acquired_at) = permit.into_parts();
        Self {
            global,
            priority,
            global_bytes,
            global_acquired_at,
            replica: None,
        }
    }

    fn paired(
        global: Arc<DownloadAdmission>,
        priority: Priority,
        global_bytes: u64,
        replica: Arc<DownloadAdmission>,
        replica_bytes: u64,
    ) -> Self {
        let acquired_at = Instant::now();
        Self {
            global,
            priority,
            global_bytes,
            global_acquired_at: acquired_at,
            replica: Some((replica, replica_bytes, acquired_at)),
        }
    }

    pub(super) fn swap_replica(&mut self, new_replica: Option<DownloadPermit>) {
        let old = self.replica.take();
        self.replica = new_replica.map(|permit| {
            let (admission, _, bytes, acquired_at) = permit.into_parts();
            (admission, bytes, acquired_at)
        });
        if let Some((old_replica, old_bytes, old_acquired_at)) = old {
            old_replica.release(
                Priority::High,
                old_bytes,
                GrantSource::ActiveRelease(old_acquired_at),
            );
        }
    }
}

impl Drop for CopyPermit {
    fn drop(&mut self) {
        if let Some((replica, replica_bytes, replica_acquired_at)) = self.replica.take() {
            release_paired(
                &self.global,
                self.priority,
                self.global_bytes,
                GrantSource::ActiveRelease(self.global_acquired_at),
                &replica,
                replica_bytes,
                GrantSource::ActiveRelease(replica_acquired_at),
            );
        } else {
            self.global.release(
                self.priority,
                self.global_bytes,
                GrantSource::ActiveRelease(self.global_acquired_at),
            );
        }
    }
}

pub(super) fn try_acquire_copy(
    global: &Arc<DownloadAdmission>,
    priority: Priority,
    replica_admission: Option<&ReplicaAdmission>,
    replica: &ReplicaName,
    body_bytes: u64,
) -> TryAcquireCopy {
    let Some(replica_admission) = replica_admission else {
        return match global.try_acquire(priority, body_bytes) {
            Some(permit) => TryAcquireCopy::Acquired(CopyPermit::from_global(permit)),
            None => TryAcquireCopy::GlobalFull,
        };
    };
    if body_bytes > global.caps.limit_bytes(priority) {
        return TryAcquireCopy::GlobalFull;
    }
    let charge = replica_admission.charge(body_bytes);
    if charge > replica_admission.caps.max_bytes {
        return TryAcquireCopy::ReplicaFull;
    }
    let replica_budget = replica_admission.budget(replica);
    let mut g = global.state.lock();
    if !g.has_headroom(priority, body_bytes, global.caps) {
        return TryAcquireCopy::GlobalFull;
    }
    let mut r = replica_budget.state.lock();
    if !r.has_headroom(Priority::High, charge, replica_budget.caps) {
        return TryAcquireCopy::ReplicaFull;
    }
    g.reserve(priority, body_bytes);
    r.reserve(Priority::High, charge);
    drop((r, g));
    TryAcquireCopy::Acquired(CopyPermit::paired(
        Arc::clone(global),
        priority,
        body_bytes,
        replica_budget,
        charge,
    ))
}

enum AcquireStep {
    Acquired(CopyPermit),
    WaitGlobal(u64, oneshot::Receiver<WaitGrant>, Instant),
    WaitReplica(u64, oneshot::Receiver<WaitGrant>, Instant),
}

fn replica_wait_deadline(
    queued_at: Instant,
    latest_start: Instant,
    replica_patience: Duration,
) -> Instant {
    queued_at
        .checked_add(replica_patience)
        .map_or(latest_start, |cap| latest_start.min(cap))
}

#[expect(
    clippy::too_many_arguments,
    reason = "single lock-order step helper for acquire_copy"
)]
fn step_acquire_copy(
    global: &Arc<DownloadAdmission>,
    priority: Priority,
    replica_budget: &Arc<DownloadAdmission>,
    body_bytes: u64,
    charge: u64,
    latest_start: Instant,
    allowance: Duration,
    replica_patience: Duration,
    queued_global: Option<(DownloadPermit, Option<GrantSample>)>,
) -> Result<AcquireStep, AcquireError> {
    let map_replica_err = |error| match error {
        DownloadError::AdmissionTimeout => AcquireError::ReplicaTimeout { queued: false },
        other => AcquireError::Download(other),
    };
    let mut g = global.state.lock();
    let mut r = replica_budget.state.lock();
    if let Some((global_permit, global_sample)) = queued_global {
        if r.try_reserve(Priority::High, charge, replica_budget.caps) {
            let (global, priority, global_bytes, _) = global_permit.into_parts();
            g.queues[priority.index()].record_grant(global_sample);
            return Ok(AcquireStep::Acquired(CopyPermit::paired(
                global,
                priority,
                global_bytes,
                Arc::clone(replica_budget),
                charge,
            )));
        }
        let queued_at = Instant::now();
        let replica_latest_start = replica_wait_deadline(queued_at, latest_start, replica_patience);
        let enqueued = r.try_enqueue_waiter(
            Priority::High,
            charge,
            replica_latest_start,
            None,
            Some((priority, body_bytes)),
        );
        let (_, g_prio, g_bytes, _) = global_permit.into_parts();
        g.release(g_prio, g_bytes);
        drop(r);
        if g.has_waiters() {
            g.grant_waiters(global.caps, GrantSource::Transfer(g_prio, global_sample));
        }
        drop(g);
        let (id, rx, deadline) = enqueued.map_err(map_replica_err)?;
        return Ok(AcquireStep::WaitReplica(id, rx, deadline));
    }
    if g.has_headroom(priority, body_bytes, global.caps) {
        if r.has_headroom(Priority::High, charge, replica_budget.caps) {
            g.reserve(priority, body_bytes);
            r.reserve(Priority::High, charge);
            return Ok(AcquireStep::Acquired(CopyPermit::paired(
                Arc::clone(global),
                priority,
                body_bytes,
                Arc::clone(replica_budget),
                charge,
            )));
        }
        let queued_at = Instant::now();
        let replica_latest_start = replica_wait_deadline(queued_at, latest_start, replica_patience);
        let (id, rx, deadline) = r
            .try_enqueue_waiter(
                Priority::High,
                charge,
                replica_latest_start,
                None,
                Some((priority, body_bytes)),
            )
            .map_err(map_replica_err)?;
        return Ok(AcquireStep::WaitReplica(id, rx, deadline));
    }
    drop(r);
    let (id, rx, deadline) = g
        .try_enqueue_waiter(priority, body_bytes, latest_start, Some(allowance), None)
        .map_err(AcquireError::Download)?;
    Ok(AcquireStep::WaitGlobal(id, rx, deadline))
}

/// Acquires global and optional per-replica permits without holding either while queued on the
/// other and without livelocking when both queues drain simultaneously.
#[expect(
    clippy::too_many_arguments,
    reason = "internal admission helper keeping coordinated lock-order queueing in one module"
)]
pub(super) async fn acquire_copy(
    global: &Arc<DownloadAdmission>,
    priority: Priority,
    replica_admission: Option<&ReplicaAdmission>,
    replica: &ReplicaName,
    body_bytes: u64,
    latest_start: Instant,
    allowance: Duration,
    has_escape_peers: bool,
) -> Result<CopyPermit, AcquireError> {
    global
        .check_fits(priority, body_bytes)
        .map_err(AcquireError::Download)?;
    let Some(replica_admission) = replica_admission else {
        let permit = global
            .acquire(priority, body_bytes, latest_start, Some(allowance))
            .await
            .map_err(AcquireError::Download)?;
        return Ok(CopyPermit::from_global(permit));
    };
    replica_admission
        .check_fits(body_bytes)
        .map_err(AcquireError::Download)?;
    let replica_budget = replica_admission.budget(replica);
    let charge = replica_admission.charge(body_bytes);
    let mut replica_patience = if has_escape_peers {
        allowance.max(MIN_WAIT)
    } else {
        allowance.max(FINAL_REPLICA_WAIT_CAP)
    };
    let mut queued_global: Option<(DownloadPermit, Option<GrantSample>)> = None;
    let mut queued = false;

    loop {
        let step = match step_acquire_copy(
            global,
            priority,
            &replica_budget,
            body_bytes,
            charge,
            latest_start,
            allowance,
            replica_patience,
            queued_global.take(),
        ) {
            Err(AcquireError::ReplicaTimeout { .. }) => {
                return Err(AcquireError::ReplicaTimeout { queued });
            }
            step => step?,
        };

        match step {
            AcquireStep::Acquired(permit) => return Ok(permit),
            AcquireStep::WaitGlobal(id, rx, deadline) => {
                let grant = WaitGuard::new(global, priority, id, body_bytes, rx, None)
                    .wait(deadline)
                    .await
                    .map_err(AcquireError::Download)?;
                let WaitGrant::Single(sample) = grant else {
                    unreachable!("global waiter expects single grant");
                };
                queued_global = Some((global.new_permit(priority, body_bytes), sample));
            }
            AcquireStep::WaitReplica(id, rx, deadline) => {
                queued = true;
                let queued_at = Instant::now();
                let grant = WaitGuard::new(
                    &replica_budget,
                    Priority::High,
                    id,
                    charge,
                    rx,
                    Some((priority, body_bytes)),
                )
                .wait(deadline)
                .await
                .map_err(|error| match error {
                    DownloadError::AdmissionTimeout => AcquireError::ReplicaTimeout { queued },
                    other => AcquireError::Download(other),
                })?;
                match grant {
                    WaitGrant::Both(sample) => {
                        if sample.is_some() {
                            replica_budget.state.lock().queues[Priority::High.index()]
                                .record_grant(sample);
                        }
                        return Ok(CopyPermit::paired(
                            Arc::clone(global),
                            priority,
                            body_bytes,
                            replica_budget,
                            charge,
                        ));
                    }
                    WaitGrant::RetryGlobal => {
                        replica_patience = replica_patience.saturating_sub(queued_at.elapsed());
                    }
                    WaitGrant::Single(_) => unreachable!("paired waiter expects paired grant"),
                }
            }
        }
    }
}

pub(super) enum TryAcquireCopy {
    Acquired(CopyPermit),
    ReplicaFull,
    GlobalFull,
}

impl TryAcquireCopy {
    pub(super) fn into_permit(self) -> Option<CopyPermit> {
        match self {
            Self::Acquired(permit) => Some(permit),
            Self::ReplicaFull | Self::GlobalFull => None,
        }
    }
}

#[derive(Debug)]
pub(super) enum AcquireError {
    /// Per-replica admission timed out; caller may fall back to another replica. `queued` is false
    /// if the predicted wait ruled out joining the queue.
    ReplicaTimeout { queued: bool },
    /// Global admission timed out or the request exceeds an admission byte limit.
    Download(DownloadError),
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rstest::rstest;
    use tokio::time::{Instant, sleep};

    use super::{BURST_WINDOW, DownloadAdmission, MIN_WAIT, ReplicaAdmission};
    use crate::{
        object_store::{DownloadError, DownloadLimits, ReplicaLimits},
        types::{Priority, ReplicaName},
    };

    /// An expected latency too long to limit any wait.
    const UNHURRIED: Option<Duration> = Some(Duration::from_secs(60));

    /// Copies hold the only slot for 100 ms, so queued copies depart 100 ms apart.
    #[tokio::test(start_paused = true)]
    async fn copies_that_would_wait_too_long_fail_without_queueing() {
        let admission = &DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let hold = |held, latest_start| async move {
            let permit = admission
                .acquire(Priority::Normal, 4, latest_start, UNHURRIED)
                .await?;
            sleep(Duration::from_millis(held)).await;
            drop(permit);
            Ok::<_, DownloadError>(())
        };
        let start = Instant::now();
        let late = start + Duration::from_secs(1);
        let (first, second, third, fourth, (refused, refused_after, fifth)) = tokio::join!(
            hold(100, late),
            hold(100, late),
            hold(100, late),
            hold(100, late),
            async {
                sleep(Duration::from_millis(250)).await;
                let arrived = Instant::now();
                // Behind one waiting copy, the slot frees at 400 ms.
                let refused = admission
                    .acquire(
                        Priority::Normal,
                        4,
                        start + Duration::from_millis(360),
                        UNHURRIED,
                    )
                    .await;
                let refused_after = arrived.elapsed();
                let fifth = hold(100, start + Duration::from_millis(420)).await;
                (refused, refused_after, fifth)
            }
        );
        assert!(matches!(refused, Err(DownloadError::AdmissionTimeout)));
        assert_eq!(refused_after, Duration::ZERO);
        for held in [first, second, third, fourth, fifth] {
            held.unwrap();
        }

        // Once the queue empties, its grants no longer predict waits.
        let start = Instant::now();
        let late = start + Duration::from_secs(1);
        let (first, second, third) = tokio::join!(
            hold(10, late),
            hold(10, late),
            hold(10, start + Duration::from_millis(50)),
        );
        for held in [first, second, third] {
            held.unwrap();
        }
    }

    /// Copies joining a queue that is absorbing a burst wait as long as their deadline
    /// allows; once the queue has stood for the burst window, a copy joining it waits only
    /// as long as it is expected to take.
    #[tokio::test(start_paused = true)]
    async fn only_a_standing_queue_limits_waits_to_the_expected_latency() {
        let admission = &DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let held = admission.try_acquire(Priority::Normal, 4).unwrap();
        let late = Instant::now() + Duration::from_secs(1);
        let expected = Some(Duration::from_millis(10));
        let burst = |joins_after| async move {
            sleep(joins_after).await;
            admission
                .acquire(Priority::Normal, 4, late, expected)
                .await
                .map(drop)
        };
        let (first, second, (standing, waited), ()) = tokio::join!(
            burst(Duration::ZERO),
            burst(BURST_WINDOW / 2),
            async {
                sleep(BURST_WINDOW).await;
                let joined = Instant::now();
                let result = admission.acquire(Priority::Normal, 4, late, expected).await;
                (result, joined.elapsed())
            },
            async {
                sleep(Duration::from_millis(300)).await;
                drop(held);
            }
        );
        first.unwrap();
        second.unwrap();
        assert!(matches!(standing, Err(DownloadError::AdmissionTimeout)));
        assert_eq!(waited, MIN_WAIT);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_and_cancellation_release_request_and_byte_capacity() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 8,
            max_inflight_requests: 2,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let first = admission
            .acquire(
                Priority::Normal,
                8,
                Instant::now() + Duration::from_secs(1),
                UNHURRIED,
            )
            .await
            .unwrap();
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());
        assert!(matches!(
            admission
                .acquire(
                    Priority::Normal,
                    4,
                    Instant::now() + Duration::from_millis(10),
                    UNHURRIED
                )
                .await,
            Err(DownloadError::AdmissionTimeout)
        ));
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);
        drop(first);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
        let first = admission.try_acquire(Priority::Normal, 4).unwrap();
        let second = admission.try_acquire(Priority::Normal, 4).unwrap();
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());
        drop((first, second));
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
        assert!(admission.try_acquire(Priority::Normal, 8).is_some());
        assert!(matches!(
            admission
                .acquire(
                    Priority::Normal,
                    9,
                    Instant::now() + Duration::from_secs(1),
                    UNHURRIED
                )
                .await,
            Err(DownloadError::AdmissionExhausted { .. })
        ));
    }

    fn reserved_admission() -> std::sync::Arc<DownloadAdmission> {
        DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            max_inflight_requests: 4,
            high_priority_reserve_percent: 25,
            ..DownloadLimits::default()
        })
    }

    #[tokio::test(start_paused = true)]
    async fn high_priority_retains_reserve_and_bursts_into_idle_normal_capacity() {
        let admission = reserved_admission();
        let (n1, n2) = (
            admission.try_acquire(Priority::Normal, 50).unwrap(),
            admission.try_acquire(Priority::Normal, 25).unwrap(),
        );
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());
        let late = Instant::now() + Duration::from_secs(1);
        assert!(matches!(
            admission
                .acquire(Priority::Normal, 76, late, UNHURRIED)
                .await,
            Err(DownloadError::AdmissionExhausted {
                requested_bytes: 76,
                limit_bytes: 75
            })
        ));
        let h1 = admission.try_acquire(Priority::High, 25).unwrap();
        assert!(admission.try_acquire(Priority::High, 1).is_none());
        drop((n1, n2, h1));

        let burst = admission.try_acquire(Priority::High, 100).unwrap();
        assert_eq!(admission.reserved_bytes(Priority::High), 100);
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());
        drop(burst);

        let normal_reqs: Vec<_> = (0..3)
            .map(|_| admission.try_acquire(Priority::Normal, 1).unwrap())
            .collect();
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());
        let h_req = admission.try_acquire(Priority::High, 1).unwrap();
        drop((normal_reqs, h_req));
    }

    #[tokio::test(start_paused = true)]
    async fn high_priority_wakes_before_normal_and_ignores_normal_standing_queue() {
        let admission = &reserved_admission();
        let (n1, n2, h1) = (
            admission.try_acquire(Priority::Normal, 50).unwrap(),
            admission.try_acquire(Priority::Normal, 25).unwrap(),
            admission.try_acquire(Priority::High, 25).unwrap(),
        );
        let late = Instant::now() + Duration::from_secs(5);
        let mut seed_first = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        let mut seed_second = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(seed_first.as_mut()).is_pending());
        assert!(futures::poll!(seed_second.as_mut()).is_pending());
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());

        // Standing Normal queue + 200 ms grant EWMA -> predicted_wait == 400 ms.
        sleep(BURST_WINDOW).await;
        drop(n2);
        let seeded = seed_first.await.expect("first normal waiter granted");
        sleep(Duration::from_millis(200)).await;
        drop(seeded);
        let n2 = seed_second.await.expect("second normal waiter granted");

        let shed_start = Instant::now();
        let shed = admission
            .acquire(
                Priority::Normal,
                25,
                Instant::now() + Duration::from_millis(250),
                UNHURRIED,
            )
            .await;
        assert!(matches!(shed, Err(DownloadError::AdmissionTimeout)));
        assert_eq!(shed_start.elapsed(), Duration::ZERO);

        // High queues past MIN_WAIT without being shed by Normal's predicted_wait or standing
        // queue.
        let mut high_waiter = Box::pin(admission.acquire(
            Priority::High,
            25,
            Instant::now() + Duration::from_millis(250),
            Some(Duration::from_millis(10)),
        ));
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());
        sleep(MIN_WAIT + Duration::from_millis(50)).await;
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());

        // Freeing only 25 B fits either waiter; High must beat the earlier-arrived Normal waiter.
        drop(n2);
        let h_woken = high_waiter.await.expect("high wakes first");
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());
        drop(n1);
        drop((h1, h_woken, normal_waiter.await.expect("normal wakes next")));
        assert_eq!(
            (
                admission.reserved_bytes(Priority::Normal),
                admission.reserved_bytes(Priority::High)
            ),
            (0, 0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_granted_waiter_transfers_capacity_to_next_waiter() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 8,
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let held = admission.try_acquire(Priority::Normal, 4).unwrap();
        let late = Instant::now() + Duration::from_secs(1);
        let mut w1 = Box::pin(admission.acquire(Priority::Normal, 4, late, UNHURRIED));
        let mut w2 = Box::pin(admission.acquire(Priority::Normal, 4, late, UNHURRIED));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());

        // `drop(held)` hands the slot directly to `w1`; dropping `w1` transfers it to `w2`.
        drop(held);
        assert!(admission.try_acquire(Priority::Normal, 4).is_none());
        drop(w1);
        let p2 = w2.await.expect("w2 receives transferred slot");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 4);
        drop(p2);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_prevents_small_reads_from_starving_large_head_waiter() {
        let admission = reserved_admission();
        let held = admission.try_acquire(Priority::Normal, 40).unwrap();
        let late = Instant::now() + Duration::from_secs(1);

        let mut large = Box::pin(admission.acquire(Priority::Normal, 50, late, UNHURRIED));
        assert!(futures::poll!(large.as_mut()).is_pending());

        // 35 B are free under Normal's 75 B cap, but small arrivals must queue behind `large`.
        assert!(admission.try_acquire(Priority::Normal, 10).is_none());
        let mut small = Box::pin(admission.acquire(Priority::Normal, 10, late, UNHURRIED));
        assert!(futures::poll!(small.as_mut()).is_pending());

        // Cancelling the blocked head waiter immediately grants `small`.
        drop(large);
        let p_small = small.await.expect("small wakes after head waiter cancels");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 50);
        drop((held, p_small));
    }

    #[tokio::test(start_paused = true)]
    async fn normal_yields_while_high_waits_and_resumes_when_high_drains_or_cancels() {
        let admission = reserved_admission();
        let late = Instant::now() + Duration::from_secs(1);

        let held = admission.try_acquire(Priority::Normal, 50).unwrap();
        let mut high_waiter = Box::pin(admission.acquire(Priority::High, 60, late, UNHURRIED));
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());
        assert!(admission.try_acquire(Priority::Normal, 25).is_none());
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());

        drop(high_waiter);
        let p_normal = normal_waiter.await.expect("normal wakes on high cancel");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 75);
        drop((held, p_normal));

        let held = admission.try_acquire(Priority::Normal, 50).unwrap();
        let mut high_waiter = Box::pin(admission.acquire(Priority::High, 60, late, UNHURRIED));
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());
        drop(held);
        let p_high = high_waiter.await.expect("high granted first");
        let p_normal = normal_waiter
            .await
            .expect("normal granted once high drains");
        assert_eq!(
            (
                admission.reserved_bytes(Priority::High),
                admission.reserved_bytes(Priority::Normal)
            ),
            (60, 25)
        );
        drop((p_high, p_normal));
    }

    #[rstest]
    #[case::zero_requests(Some(0), None, 0, false)]
    #[case::zero_bytes(None, Some(0), 0, false)]
    #[case::max_bytes(None, Some(u64::MAX), 0, false)]
    #[case::overhead_equals_cap(None, Some(64), 64, false)]
    #[case::overhead_without_byte_cap(Some(4), None, 16, false)]
    #[case::disabled(None, None, 0, true)]
    #[case::requests_only(Some(4), None, 0, true)]
    #[case::bytes_with_overhead(None, Some(128), 64, true)]
    #[case::both_caps(Some(4), Some(128), 64, true)]
    fn replica_limits_validation(
        #[case] max_inflight_requests: Option<u32>,
        #[case] max_inflight_bytes: Option<u64>,
        #[case] per_request_overhead_bytes: u64,
        #[case] expected_ok: bool,
    ) {
        let limits = ReplicaLimits {
            max_inflight_requests,
            max_inflight_bytes,
            per_request_overhead_bytes,
        };
        assert_eq!(limits.validate().is_ok(), expected_ok, "{limits:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn replica_admission_enforces_slots_bytes_overhead_fifo_and_sustained_bursts() {
        let admission = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(2),
                max_inflight_bytes: Some(100),
                per_request_overhead_bytes: 20,
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let r1 = ReplicaName::new("r1").unwrap();

        // 81 + 20 = 101 > 100 -> AdmissionExhausted immediately.
        assert!(matches!(
            admission.check_fits(81),
            Err(DownloadError::AdmissionExhausted {
                requested_bytes: 101,
                limit_bytes: 100
            })
        ));
        assert!(admission.try_acquire(&r0, 81).is_none());

        // r0 reserves 40 + 20 = 60 bytes (40 remaining); r1 remains completely independent.
        let p0 = admission.try_acquire(&r0, 40).unwrap();
        assert!(admission.headroom(&r1, 40).has_headroom);
        assert!(admission.headroom(&r0, 20).has_headroom);
        assert!(!admission.headroom(&r0, 21).has_headroom);

        // Large waiter (50 + 20 = 70) blocks and prevents smaller arrivals (10 + 20 = 30) from
        // cutting in line; cancelling the large waiter immediately wakes the small waiter.
        let late = Instant::now() + Duration::from_secs(2);
        let mut large = Box::pin(admission.acquire(&r0, 50, late));
        assert!(futures::poll!(large.as_mut()).is_pending());
        assert!(!admission.headroom(&r0, 10).has_headroom);
        assert_eq!(admission.headroom(&r0, 10).waiting, 1);
        assert!(admission.try_acquire(&r0, 10).is_none());
        let mut small = Box::pin(admission.acquire(&r0, 10, late));
        assert!(futures::poll!(small.as_mut()).is_pending());

        drop(large);
        let p_small = small.await.expect("small wakes after head waiter drops");
        drop((p0, p_small));

        // Sustained bursts beyond BURST_WINDOW (100 ms) still queue up to `latest_start` rather
        // than truncating at MIN_WAIT.
        let hold_a = admission.try_acquire(&r0, 10).unwrap();
        let hold_b = admission.try_acquire(&r0, 10).unwrap();
        let mut waiter =
            Box::pin(admission.acquire(&r0, 10, Instant::now() + Duration::from_millis(400)));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        sleep(Duration::from_millis(250)).await;
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(hold_a);
        let granted = waiter
            .await
            .expect("sustained burst waiter succeeds within latest_start");
        drop((hold_b, granted));
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_granted_replica_waiter_transfers_capacity_to_next_waiter() {
        let admission = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                max_inflight_bytes: Some(16),
                per_request_overhead_bytes: 0,
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let held = admission.try_acquire(&r0, 8).unwrap();
        let late = Instant::now() + Duration::from_secs(1);
        let mut w1 = Box::pin(admission.acquire(&r0, 8, late));
        let mut w2 = Box::pin(admission.acquire(&r0, 8, late));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());

        // Dropping `held` hands capacity to `w1`; dropping `w1` before polling transfers it to
        // `w2`.
        drop(held);
        assert!(admission.try_acquire(&r0, 8).is_none());
        drop(w1);
        let p2 = w2.await.expect("w2 receives transferred replica slot");
        drop(p2);
        assert!(admission.headroom(&r0, 8).has_headroom);
    }

    #[tokio::test(start_paused = true)]
    async fn observed_predicted_wait_stays_nonzero_on_jitter_and_grows_on_stall() {
        let admission = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                max_inflight_bytes: None,
                per_request_overhead_bytes: 0,
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);

        let p0 = admission.try_acquire(&r0, 1).unwrap();
        let mut w1 = Box::pin(admission.acquire(&r0, 1, late));
        let mut w2 = Box::pin(admission.acquire(&r0, 1, late));
        let mut w3 = Box::pin(admission.acquire(&r0, 1, late));
        let mut w4 = Box::pin(admission.acquire(&r0, 1, late));
        for waiter in [&mut w1, &mut w2, &mut w3, &mut w4] {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }

        // First grant sets `last_grant`; second grant 10 ms later sets `interval = 10ms`
        // with `waiting == 2` (`w3` and `w4` still queued).
        drop(p0);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(10)).await;
        drop(p1);
        let p2 = w2.await.unwrap();

        let headroom = admission.headroom(&r0, 1);
        assert!(!headroom.has_headroom);
        assert_eq!(headroom.waiting, 2);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(30)));

        sleep(Duration::from_millis(5)).await;
        assert_eq!(
            admission.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(25))
        );

        sleep(Duration::from_millis(5)).await;
        assert_eq!(
            admission.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(20))
        );

        // Minor jitter past one interval keeps the wait at `interval * waiting` (20 ms).
        sleep(Duration::from_millis(5)).await;
        assert_eq!(
            admission.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(20))
        );

        // Stalling past `interval * waiting` monotonically tracks stall duration instead of 0.
        sleep(Duration::from_millis(35)).await;
        assert_eq!(
            admission.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(50))
        );

        drop((p2, w3, w4));
    }

    #[tokio::test(start_paused = true)]
    async fn paired_global_and_replica_queues_do_not_livelock_and_preserve_fifo() {
        use super::{acquire_copy, try_acquire_copy};

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 2,
            max_inflight_bytes: 1024,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let rep_r = ReplicaName::new("r").unwrap();
        let rep_s = ReplicaName::new("s").unwrap();
        let late = Instant::now() + Duration::from_secs(5);
        let allowance = Duration::from_millis(100);

        // Hold one slot on R (1/2 global, 1/1 R), then queue A & B behind R while global is free.
        let hold_r = try_acquire_copy(&global, Priority::Normal, Some(&ra), &rep_r, 64)
            .into_permit()
            .unwrap();
        let mut w_a = Box::pin(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &rep_r,
            64,
            late,
            allowance,
            false,
        ));
        let mut w_b = Box::pin(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &rep_r,
            64,
            late,
            allowance,
            false,
        ));
        assert!(futures::poll!(w_a.as_mut()).is_pending());
        assert!(futures::poll!(w_b.as_mut()).is_pending());

        // Fill the second global slot on S, then queue C & D behind global for R.
        let hold_s = try_acquire_copy(&global, Priority::Normal, Some(&ra), &rep_s, 64)
            .into_permit()
            .unwrap();
        let mut w_c = Box::pin(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &rep_r,
            64,
            late,
            allowance,
            false,
        ));
        let mut w_d = Box::pin(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &rep_r,
            64,
            late,
            allowance,
            false,
        ));
        assert!(futures::poll!(w_c.as_mut()).is_pending());
        assert!(futures::poll!(w_d.as_mut()).is_pending());

        // Releasing hold_r atomically hands (global, R) to A, then B, then C, then D in strict
        // FIFO order with zero livelock or timeouts.
        drop(hold_r);
        let pa = w_a.await.expect("A acquires paired permits immediately");
        assert!(futures::poll!(w_b.as_mut()).is_pending());
        drop(pa);
        let pb = w_b.await.expect("B acquires paired permits immediately");
        drop(pb);
        let pc = w_c.await.expect("C acquires paired permits after B");
        drop(pc);
        let pd = w_d.await.expect("D acquires paired permits after C");
        drop((pd, hold_s));
    }

    async fn pin_pending<F: Future>(fut: F) -> std::pin::Pin<Box<F>> {
        let mut pinned = Box::pin(fut);
        assert!(futures::poll!(pinned.as_mut()).is_pending());
        pinned
    }

    async fn pin_pending_n<F: Future>(
        count: usize,
        mut make: impl FnMut(usize) -> F,
    ) -> Vec<std::pin::Pin<Box<F>>> {
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            out.push(pin_pending(make(i)).await);
        }
        out
    }

    #[tokio::test(start_paused = true)]
    async fn clustered_timeouts_and_cancellations_do_not_collapse_predicted_wait() {
        use super::{AcquireError, acquire_copy};

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 64,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);

        let p0 = ra.try_acquire(&r0, 1).unwrap();
        let w1 = pin_pending(ra.acquire(&r0, 1, late)).await;
        let w2 = pin_pending(ra.acquire(&r0, 1, late)).await;

        drop(p0);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        let cluster_deadline = Instant::now() + Duration::from_millis(50);
        let timeouts = pin_pending_n(30, |_| ra.acquire(&r0, 1, cluster_deadline)).await;
        let cancels = pin_pending_n(10, |_| ra.acquire(&r0, 1, late)).await;
        let keep = pin_pending_n(2, |_| ra.acquire(&r0, 1, late)).await;
        drop(p1);
        let p2 = w2.await.unwrap();

        sleep(Duration::from_millis(50)).await;
        for w in timeouts {
            assert!(matches!(w.await, Err(DownloadError::AdmissionTimeout)));
        }
        drop(cancels);

        // 100 ms pace with 2 waiters left and 50 ms elapsed -> 100 ms * 3 - 50 ms = 250 ms.
        let headroom = ra.headroom(&r0, 1);
        assert_eq!(headroom.waiting, 2);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(250)));

        let shed_at = Instant::now();
        let err = acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            1,
            Instant::now() + Duration::from_millis(200),
            Duration::from_millis(200),
            true,
        )
        .await
        .err()
        .expect("tight deadline should shed immediately");
        assert!(matches!(
            err,
            AcquireError::ReplicaTimeout { queued: false }
        ));
        assert_eq!(shed_at.elapsed(), Duration::ZERO);

        drop(keep);
        assert_eq!(ra.headroom(&r0, 1).predicted_wait, None);
        drop(p2);
    }

    #[rstest]
    #[case::single(false)]
    #[case::paired_both(true)]
    #[tokio::test(start_paused = true)]
    async fn dropping_unconsumed_grant_does_not_poison_first_sample(#[case] paired: bool) {
        use super::{acquire_copy, try_acquire_copy};

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: if paired { 8 } else { 1 },
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = paired.then(|| {
            ReplicaAdmission::new(
                ReplicaLimits {
                    max_inflight_requests: Some(1),
                    ..ReplicaLimits::default()
                },
                Some(std::sync::Arc::clone(&global)),
            )
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let allowance = Duration::from_secs(5);
        let acquire = || {
            acquire_copy(
                &global,
                Priority::Normal,
                ra.as_deref(),
                &r0,
                1,
                late,
                allowance,
                false,
            )
        };
        let predicted = || match &ra {
            Some(ra) => ra.headroom(&r0, 1).predicted_wait,
            None => global.headroom(Priority::Normal, 1).predicted_wait,
        };

        let p0 = try_acquire_copy(&global, Priority::Normal, ra.as_deref(), &r0, 1)
            .into_permit()
            .unwrap();
        let w1 = pin_pending(acquire()).await;
        let w2 = pin_pending(acquire()).await;
        let w3 = pin_pending(acquire()).await;
        let w4 = pin_pending(acquire()).await;

        let first_grant = Instant::now();
        drop(p0);
        tokio::time::advance(Duration::from_micros(10)).await;
        // Dropping `w1` before polling transfers `WaitGrant::Single` / `WaitGrant::Both` to `w2`
        // without sampling a microsecond interval.
        drop(w1);
        assert_eq!(predicted(), None);

        let p2 = w2.await.unwrap();
        tokio::time::advance(Duration::from_millis(100).saturating_sub(first_grant.elapsed()))
            .await;
        drop(p2);
        let p3 = w3.await.unwrap();
        assert_eq!(predicted(), Some(Duration::from_millis(200)));
        drop((p3, w4));
    }

    #[tokio::test(start_paused = true)]
    async fn observed_and_shed_predicted_wait_grow_on_stall_despite_ongoing_timeouts() {
        use super::{AcquireError, acquire_copy};

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 64,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);

        let p0 = ra.try_acquire(&r0, 1).unwrap();
        let w1 = pin_pending(ra.acquire(&r0, 1, late)).await;
        let w2 = pin_pending(ra.acquire(&r0, 1, late)).await;

        drop(p0);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(10)).await;
        let base = Instant::now();
        let periodic = pin_pending_n(5, |i| {
            ra.acquire(&r0, 1, base + Duration::from_millis((i as u64 + 1) * 30))
        })
        .await;
        let keep = pin_pending_n(2, |_| ra.acquire(&r0, 1, late)).await;
        drop(p1);
        let p2 = w2.await.unwrap();

        for (waiter, expected_ms) in periodic.into_iter().zip([60, 60, 90, 120, 150]) {
            sleep(Duration::from_millis(30)).await;
            assert!(matches!(waiter.await, Err(DownloadError::AdmissionTimeout)));
            assert_eq!(
                ra.headroom(&r0, 1).predicted_wait,
                Some(Duration::from_millis(expected_ms))
            );
        }

        // At a 150 ms stall, a copy with 100 ms patience sheds immediately instead of queueing.
        let shed_at = Instant::now();
        let err = acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            1,
            Instant::now() + Duration::from_secs(5),
            Duration::from_millis(100),
            true,
        )
        .await
        .err()
        .expect("stalled queue should shed tight patience immediately");
        assert!(matches!(
            err,
            AcquireError::ReplicaTimeout { queued: false }
        ));
        assert_eq!(shed_at.elapsed(), Duration::ZERO);

        drop((p2, keep));
    }

    #[tokio::test(start_paused = true)]
    async fn batch_grants_and_closed_receivers_preserve_wait_pace() {
        use super::{BudgetState, DownloadCaps, GrantSource, WaitGrant};

        // 4 waiters granted after 100 ms -> 25 ms per-grant pace, 100 ms wave cadence; 5 left
        // takes 6 * 25 ms = 150 ms (> 100 ms cadence), while 1 left waits one full 100 ms cadence.
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            max_inflight_requests: 10,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let late = Instant::now() + Duration::from_secs(10);
        let p_small = admission.try_acquire(Priority::Normal, 20).unwrap();
        let p_large = admission.try_acquire(Priority::Normal, 80).unwrap();
        let mut waiters = pin_pending_n(10, |_| {
            admission.acquire(Priority::Normal, 20, late, UNHURRIED)
        })
        .await;
        drop(p_small);
        let w1 = waiters.remove(0).await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(p_large);
        let granted: Vec<_> = futures::future::join_all(waiters.drain(..4))
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            admission.headroom(Priority::Normal, 20).predicted_wait,
            Some(Duration::from_millis(150))
        );
        drop(waiters.drain(..4));
        assert_eq!(
            admission.headroom(Priority::Normal, 20).predicted_wait,
            Some(Duration::from_millis(100))
        );
        drop((w1, granted, waiters));

        // Closed receivers skipped inside `grant_waiters` do not sample zero intervals.
        let caps = DownloadCaps {
            max_bytes: 100,
            normal_max_bytes: 100,
            max_requests: 10,
            normal_max_requests: 10,
        };
        let t0 = Instant::now();
        let mut state = BudgetState::default();
        assert!(state.try_reserve(Priority::Normal, 20, caps));
        assert!(state.try_reserve(Priority::Normal, 80, caps));
        let mut rxs: Vec<_> = (0..7)
            .map(|_| {
                state.queues[Priority::Normal.index()]
                    .enqueue(20, t0, false, None)
                    .1
            })
            .collect();
        let consume = |state: &mut BudgetState,
                       rx: &mut tokio::sync::oneshot::Receiver<WaitGrant>| {
            let WaitGrant::Single(sample) = rx.try_recv().expect("waiter granted") else {
                panic!("expected single grant");
            };
            state.queues[Priority::Normal.index()].record_grant(sample);
        };
        state.release(Priority::Normal, 20);
        state.grant_waiters(caps, GrantSource::ActiveRelease(t0));
        consume(&mut state, &mut rxs.remove(0));
        let t1 = Instant::now();
        sleep(Duration::from_millis(100)).await;
        state.release(Priority::Normal, 20);
        state.grant_waiters(caps, GrantSource::ActiveRelease(t1));
        consume(&mut state, &mut rxs.remove(0));
        drop(rxs.drain(..3).collect::<Vec<_>>());
        let t2 = Instant::now();
        sleep(Duration::from_millis(100)).await;
        state.release(Priority::Normal, 20);
        state.grant_waiters(caps, GrantSource::ActiveRelease(t2));
        consume(&mut state, &mut rxs.remove(0));
        assert_eq!(
            state.queues[Priority::Normal.index()]
                .queue
                .predicted_wait(Instant::now()),
            Some(Duration::from_millis(200))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn mixed_batches_and_synchronized_waves_stay_accurate() {
        use super::Queue;

        let t0 = Instant::now();
        let ms100 = Duration::from_millis(100);
        let ms250 = Duration::from_millis(250);

        // Steady-state alternating 1-grant and 9-grant batches every 100 ms (true pace: 20 ms).
        let mut alt = Queue {
            waiting: 1_000,
            ..Queue::default()
        };
        let mut now = t0;
        alt.record_grant(now, ms100);
        for _ in 0..20 {
            now += ms100;
            alt.record_grant(now, ms100);
            now += ms100;
            for _ in 0..9 {
                alt.record_grant(now, ms100);
            }
        }
        let alt_interval = alt.interval().expect("steady-state interval");
        assert!(
            (Duration::from_millis(18)..=Duration::from_millis(22)).contains(&alt_interval),
            "expected ~20 ms per grant across alternating 1/9 batches, got {alt_interval:?}"
        );

        // Equivalent single batch vs 64 individual grants at 100 ms produce identical ~100 ms wait.
        let mut indiv = Queue {
            waiting: 127,
            ..Queue::default()
        };
        indiv.record_grant(t0, ms100);
        for _ in 0..64 {
            indiv.leave();
            indiv.record_grant(t0 + ms100, ms100);
        }
        assert_eq!(indiv.predicted_wait(t0 + ms100), Some(ms100));

        // 64-slot 250 ms waves across both sides of 1 ms width (1 us = 63 us, 16 us = 1.008 ms).
        for spacing_us in [1u64, 16u64] {
            let mut queue = Queue {
                waiting: 1_000,
                ..Queue::default()
            };
            let mut now = t0;
            for wave in 0..8u64 {
                let wave_start = t0 + Duration::from_millis(wave * 250);
                for slot in 0..64u64 {
                    now = wave_start + Duration::from_micros(slot * spacing_us);
                    queue.leave();
                    queue.record_grant(now, ms250);
                }
                if wave == 0 {
                    // Before Wave 2 arrives, a 175 ms gap within the 250 ms permit hold time does
                    // not infer a false stall, while 360 ms (110 ms past hold time) does.
                    assert_eq!(queue.predicted_wait(now + Duration::from_millis(175)), None);
                    let first_wave_stall = queue
                        .predicted_wait(now + Duration::from_millis(360))
                        .expect("overdue past permit hold time");
                    assert!(
                        (Duration::from_millis(110)..=Duration::from_millis(115))
                            .contains(&first_wave_stall),
                        "spacing={spacing_us}us: expected ~110 ms stall, got {first_wave_stall:?}"
                    );
                }
            }
            // 127 waiting immediately after wave -> ~500 ms (2 waves).
            queue.waiting = 127;
            let two_waves = queue.predicted_wait(now).expect("pace established");
            assert!(
                (Duration::from_millis(470)..=Duration::from_millis(510)).contains(&two_waves),
                "spacing={spacing_us}us: expected ~500 ms, got {two_waves:?}"
            );
            // 1 waiting 5 ms after wave -> ~245 ms until next wave.
            queue.waiting = 1;
            let early = queue
                .predicted_wait(now + Duration::from_millis(5))
                .expect("pace established");
            assert!(
                (Duration::from_millis(235)..=Duration::from_millis(250)).contains(&early),
                "spacing={spacing_us}us: expected ~245 ms, got {early:?}"
            );
            // 1 or 63 waiting 240 ms after wave -> ~10 ms until next wave (no false stall).
            for waiting in [1, 63] {
                queue.waiting = waiting;
                let near_wave = queue
                    .predicted_wait(now + Duration::from_millis(240))
                    .expect("pace established");
                assert!(
                    near_wave <= Duration::from_millis(20),
                    "spacing={spacing_us}us waiting={waiting}: expected ~10 ms, got {near_wave:?}"
                );
            }
            // 110 ms overdue past the 250 ms wave cadence -> ~114 ms stall wait.
            queue.waiting = 1;
            let stalled = queue
                .predicted_wait(now + Duration::from_millis(360))
                .expect("pace established");
            assert!(
                (Duration::from_millis(110)..=Duration::from_millis(125)).contains(&stalled),
                "spacing={spacing_us}us: expected ~114 ms stall, got {stalled:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn first_synchronized_wave_does_not_falsely_shed_before_second_wave() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 64,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let late = Instant::now() + Duration::from_secs(10);
        let wave1: Vec<_> = (0..64)
            .map(|_| admission.try_acquire(Priority::Normal, 1).unwrap())
            .collect();
        let wave2_waiters = pin_pending_n(64, |_| {
            admission.acquire(Priority::Normal, 1, late, UNHURRIED)
        })
        .await;
        let keeper = pin_pending(admission.acquire(Priority::Normal, 1, late, UNHURRIED)).await;

        // Wave 1 completes after 250 ms spread over 63 us while the queue stays nonempty.
        tokio::time::advance(Duration::from_millis(250)).await;
        for (i, permit) in wave1.into_iter().enumerate() {
            if i > 0 {
                tokio::time::advance(Duration::from_micros(1)).await;
            }
            drop(permit);
        }
        let wave2: Vec<_> = futures::future::join_all(wave2_waiters)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();

        // 175 ms into the normal 250 ms cycle (75 ms before Wave 2), an arrival with 100 ms slack
        // must queue and succeed rather than shedding on a 1 us burst cadence.
        tokio::time::advance(Duration::from_millis(175)).await;
        let arrival = pin_pending(admission.acquire(
            Priority::Normal,
            1,
            Instant::now() + Duration::from_millis(100),
            Some(Duration::from_millis(100)),
        ))
        .await;

        tokio::time::advance(Duration::from_millis(75)).await;
        drop(wave2);
        let p_keeper = keeper.await.expect("keeper admitted on wave 2");
        let p_arrival = arrival
            .await
            .expect("arrival admitted on wave 2 within 100 ms slack");
        drop((p_keeper, p_arrival));
    }

    #[tokio::test(start_paused = true)]
    async fn sub_millisecond_pace_handles_reordering_and_stalls() {
        use super::Queue;

        let t0 = Instant::now();
        let us50 = Duration::from_micros(50);

        // Fast sub-millisecond pace (11 grants 50 us apart, in forward or reversed consumption
        // order) establishes pace immediately and detects a subsequent 500 ms stall.
        for reversed in [false, true] {
            let mut fast = Queue {
                waiting: 20,
                ..Queue::default()
            };
            let order: Vec<u64> = if reversed {
                (0..11).rev().collect()
            } else {
                (0..11).collect()
            };
            for i in order {
                fast.leave();
                fast.record_grant(t0 + Duration::from_micros(i * 50), us50);
            }
            assert_eq!(fast.interval(), Some(us50));
            assert_eq!(
                fast.predicted_wait(t0 + Duration::from_micros(500) + Duration::from_millis(500)),
                Some(Duration::from_millis(500))
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_global_bounces_preserve_replica_wait_pace() {
        use super::{acquire_copy, try_acquire_copy};

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            max_inflight_bytes: 400,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(10),
                max_inflight_bytes: Some(100),
                per_request_overhead_bytes: 0,
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let rep_r = ReplicaName::new("r").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let allowance = Duration::from_secs(5);
        let make = |bytes| {
            acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &rep_r,
                bytes,
                late,
                allowance,
                false,
            )
        };

        let p_unpaired = ra.try_acquire(&rep_r, 50).unwrap();
        let p_paired = try_acquire_copy(&global, Priority::Normal, Some(&ra), &rep_r, 50)
            .into_permit()
            .unwrap();
        let w1 = pin_pending(make(50)).await;
        let w2 = pin_pending(make(50)).await;
        let smalls = pin_pending_n(4, |_| make(10)).await;
        let big = pin_pending(make(60)).await;

        drop(p_paired);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(p1);
        let p2 = w2.await.unwrap();

        // Saturate global so freeing 50 B on `rep_r` bounces all 4 small waiters via
        // `RetryGlobal` while `big` (60 B) stays queued.
        let global_fills: Vec<_> = (0..3)
            .map(|_| global.try_acquire(Priority::Normal, 10).unwrap())
            .collect();
        sleep(Duration::from_millis(20)).await;
        drop(p_unpaired);
        let headroom = ra.headroom(&rep_r, 60);
        assert_eq!(headroom.waiting, 1);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(180)));
        drop((p2, global_fills, smalls, big));
    }

    #[tokio::test(start_paused = true)]
    async fn queued_global_bounce_on_full_replica_preserves_global_wait_pace() {
        use super::acquire_copy;

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            max_inflight_bytes: 100,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let rep_r = ReplicaName::new("r").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let hold_g = global.try_acquire(Priority::Normal, 10).unwrap();
        let hold_r = ra.try_acquire(&rep_r, 10).unwrap();
        let g1 = pin_pending(global.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        let g2 = pin_pending(global.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        let mut bouncer = pin_pending(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &rep_r,
            10,
            late,
            Duration::from_secs(5),
            false,
        ))
        .await;
        let g_tail1 = pin_pending(global.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        let g_tail2 = pin_pending(global.acquire(Priority::Normal, 10, late, UNHURRIED)).await;

        drop(hold_g);
        let pg1 = g1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(pg1);
        let pg2 = g2.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(pg2);

        // `bouncer` wakes with the global permit, finds `rep_r` full, and bounces it to `g_tail1`.
        tokio::time::advance(Duration::from_micros(10)).await;
        assert!(futures::poll!(bouncer.as_mut()).is_pending());
        let pt1 = g_tail1.await.unwrap();
        assert_eq!(
            global.headroom(Priority::Normal, 10).predicted_wait,
            Some(Duration::from_millis(200).saturating_sub(Duration::from_micros(10)))
        );
        drop((pt1, hold_r, bouncer, g_tail2));
    }

    #[rstest]
    #[case::global_only(None)]
    #[case::paired(Some(8))]
    #[tokio::test(start_paused = true)]
    async fn finished_copies_pace_the_global_queue(#[case] replica_cap: Option<u32>) {
        use super::acquire_copy;

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = replica_cap.map(|cap| {
            ReplicaAdmission::new(
                ReplicaLimits {
                    max_inflight_requests: Some(cap),
                    ..ReplicaLimits::default()
                },
                Some(std::sync::Arc::clone(&global)),
            )
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let allowance = Duration::from_secs(5);
        let copy = || {
            acquire_copy(
                &global,
                Priority::Normal,
                ra.as_deref(),
                &r0,
                1,
                late,
                allowance,
                false,
            )
        };
        let held = copy().await.unwrap();
        let w1 = pin_pending(copy()).await;
        let w2 = pin_pending(copy()).await;
        let w3 = pin_pending(copy()).await;
        drop(held);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(p1);
        let p2 = w2.await.unwrap();
        assert_eq!(
            global.headroom(Priority::Normal, 1).predicted_wait,
            Some(Duration::from_millis(200))
        );
        drop((p2, w3));
    }

    #[rstest]
    #[case::global_only(false)]
    #[case::paired(true)]
    #[tokio::test(start_paused = true)]
    async fn abandoned_head_unblocking_small_waiters_preserves_wait_pace(#[case] paired: bool) {
        use super::acquire_copy;

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: if paired { 1024 } else { 100 },
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = paired.then(|| {
            ReplicaAdmission::new(
                ReplicaLimits {
                    max_inflight_bytes: Some(100),
                    ..ReplicaLimits::default()
                },
                Some(std::sync::Arc::clone(&global)),
            )
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let allowance = Duration::from_secs(5);
        let copy = |bytes| {
            acquire_copy(
                &global,
                Priority::Normal,
                ra.as_deref(),
                &r0,
                bytes,
                late,
                allowance,
                false,
            )
        };
        let released = copy(40).await.unwrap();
        let held = copy(40).await.unwrap();
        let w1 = pin_pending(copy(40)).await;
        let w2 = pin_pending(copy(40)).await;
        let large = pin_pending(copy(40)).await;
        let small = pin_pending_n(10, |_| copy(2)).await;
        let tail = pin_pending_n(2, |_| copy(40)).await;
        drop(released);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(p1);
        let p2 = w2.await.unwrap();
        sleep(Duration::from_millis(50)).await;
        drop(large);
        let unblocked: Vec<_> = futures::future::join_all(small)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        let headroom = match &ra {
            Some(ra) => ra.headroom(&r0, 40),
            None => global.headroom(Priority::Normal, 40),
        };
        assert_eq!(headroom.waiting, 2);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(250)));
        drop((p2, held, unblocked, tail));
    }

    #[rstest]
    #[case::global_only(false)]
    #[case::paired(true)]
    #[tokio::test(start_paused = true)]
    async fn unconsumed_small_grant_batch_does_not_collapse_wait_pace(#[case] paired: bool) {
        use super::acquire_copy;

        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: if paired { 1024 } else { 100 },
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = paired.then(|| {
            ReplicaAdmission::new(
                ReplicaLimits {
                    max_inflight_bytes: Some(100),
                    ..ReplicaLimits::default()
                },
                Some(std::sync::Arc::clone(&global)),
            )
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let allowance = Duration::from_secs(5);
        let copy = |bytes| {
            acquire_copy(
                &global,
                Priority::Normal,
                ra.as_deref(),
                &r0,
                bytes,
                late,
                allowance,
                false,
            )
        };
        let p0 = copy(100).await.unwrap();
        let w1 = pin_pending(copy(100)).await;
        let w2 = pin_pending(copy(100)).await;
        let small = pin_pending_n(100, |_| copy(1)).await;
        let big1 = pin_pending(copy(100)).await;
        let big2 = pin_pending(copy(100)).await;

        drop(p0);
        let p1 = w1.await.unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(p1);
        let p2 = w2.await.unwrap();
        sleep(Duration::from_millis(100)).await;

        // Releasing `p2` sends grants to all 100 small waiters; cancelling them before polling
        // transfers the 100 B to `big1` without recording 100 fake grants.
        drop(p2);
        drop(small);
        let p_big1 = big1.await.unwrap();
        let headroom = match &ra {
            Some(ra) => ra.headroom(&r0, 100),
            None => global.headroom(Priority::Normal, 100),
        };
        assert_eq!(headroom.waiting, 1);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(200)));
        drop((p_big1, big2));
    }
}
