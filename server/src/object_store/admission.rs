use std::{collections::VecDeque, sync::Arc, time::Duration};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{DownloadError, DownloadLimits, ReplicaLimits};
use crate::types::{Priority, ReplicaName};

/// Budget turnovers over which the share-weighted average hold time adapts.
const HOLD_TURNOVERS: f64 = 2.0;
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

    const fn limit_requests(self, priority: Priority) -> u32 {
        match priority {
            Priority::Normal => self.normal_max_requests,
            Priority::High => self.max_requests,
        }
    }

    fn request_share(self, priority: Priority, requests: u32) -> f64 {
        let limit = self.limit_requests(priority);
        if limit > 0 {
            f64::from(requests) / f64::from(limit)
        } else {
            0.0
        }
    }

    fn byte_share(self, priority: Priority, bytes: u64) -> f64 {
        let limit = self.limit_bytes(priority);
        if limit > 0 {
            bytes as f64 / limit as f64
        } else {
            0.0
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct PermitRelease {
    acquired_at: Instant,
    allowance: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitGrant {
    Single,
    Both,
    RetryGlobal,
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

/// Share-weighted hold duration and released-share drain rate for one budget resource (requests or
/// bytes).
#[derive(Debug, Default)]
struct ResourcePace {
    held_sum: f64,
    held_weight: f64,
    drain_secs: f64,
    drain_share: f64,
}

impl ResourcePace {
    fn record(&mut self, held_secs: f64, dt_secs: Option<f64>, share: f64) {
        if held_secs <= 0.0 || share <= 0.0 {
            return;
        }
        let x = -share / HOLD_TURNOVERS;
        let decay = x.exp();
        let weight = -x.exp_m1();
        self.held_sum = self.held_sum * decay + held_secs * weight;
        self.held_weight = self.held_weight * decay + weight;
        if let Some(dt) = dt_secs
            && (dt > 0.0 || self.drain_secs > 0.0)
        {
            let tau = (HOLD_TURNOVERS * self.held_sum / self.held_weight).max(1e-6);
            let time_decay = (-dt / tau).exp();
            self.drain_secs = self.drain_secs * time_decay + dt;
            self.drain_share = self.drain_share * time_decay + share;
        }
    }

    fn secs_per_share(
        &self,
        active_share: f64,
        active_reqs: u32,
        is_replica: bool,
    ) -> Option<(f64, f64)> {
        if self.held_weight <= 0.0 || active_share <= 0.0 {
            return None;
        }
        let held = self.held_sum / self.held_weight;
        let hold_per_share = held / active_share;
        let min_drain_share = active_share / f64::from(active_reqs);
        let ready = if is_replica {
            self.drain_secs > 0.0
        } else {
            self.drain_secs >= held
        };
        let drain_per_share = if ready && self.drain_share >= min_drain_share {
            self.drain_secs / self.drain_share
        } else {
            0.0
        };
        Some((held, hold_per_share.max(drain_per_share)))
    }

    fn predicted_wait(
        &self,
        needed_share: f64,
        min_share: f64,
        active_share: f64,
        active_reqs: u32,
        idle: Duration,
        is_replica: bool,
    ) -> Option<Duration> {
        if needed_share <= 0.0 {
            return None;
        }
        let (held, secs_per_share) = self.secs_per_share(active_share, active_reqs, is_replica)?;
        let total =
            Duration::try_from_secs_f64(secs_per_share * needed_share.max(min_share)).ok()?;
        let held_dur = Duration::try_from_secs_f64(held).ok()?;
        let slot_interval =
            Duration::try_from_secs_f64(held / f64::from(active_reqs)).unwrap_or_default();
        let wait = if idle <= held_dur {
            let remaining = total.saturating_sub(idle);
            if is_replica && idle >= slot_interval.saturating_mul(2) {
                remaining.max(held_dur.saturating_sub(idle)).max(idle)
            } else {
                remaining
            }
        } else {
            let behind_active = total.saturating_sub(held_dur);
            if is_replica {
                behind_active.max(idle)
            } else {
                behind_active
            }
        };
        Some(wait)
    }
}

/// Copies waiting for admission, whose wait is predicted from the share-weighted hold duration and
/// drain rate of active permits released while this queue has stood.
#[derive(Debug, Default)]
struct Queue {
    waiting: u32,
    bytes: u64,
    /// When the queue last became non-empty (when burst tracking is enabled).
    formed_at: Option<Instant>,
    requests_pace: ResourcePace,
    bytes_pace: ResourcePace,
    last_release: Option<Instant>,
}

impl Queue {
    fn record_release(
        &mut self,
        now: Instant,
        held_secs: f64,
        allowance: Option<Duration>,
        req_share: f64,
        byte_share: f64,
    ) {
        if held_secs <= 0.0 || (req_share <= 0.0 && byte_share <= 0.0) {
            return;
        }
        let dt_secs = self.last_release.map(|last| {
            let raw_dt = now.saturating_duration_since(last);
            allowance
                .map_or(raw_dt, |cap| raw_dt.min(cap))
                .as_secs_f64()
        });
        self.requests_pace.record(held_secs, dt_secs, req_share);
        self.bytes_pace.record(held_secs, dt_secs, byte_share);
        self.last_release = Some(now);
    }
}

/// FIFO waiter queue.
#[derive(Debug, Default)]
struct WaiterQueue {
    next_waiter_id: u64,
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
        self.leave(waiter.bytes);
        Some(waiter)
    }

    fn leave(&mut self, bytes: u64) {
        self.queue.waiting -= 1;
        self.queue.bytes -= bytes;
        if self.queue.waiting == 0 {
            self.queue = Queue::default();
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
        self.queue.bytes += bytes;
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
        let position = self.waiters.iter().position(|entry| entry.id == id);
        let Some(waiter) = position.and_then(|position| self.waiters.remove(position)) else {
            return false;
        };
        self.leave(waiter.bytes);
        true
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
            Ok(WaitGrant::Single) => {
                self.admission.release(self.priority, self.bytes, None);
            }
            Ok(WaitGrant::Both) => {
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
                    None,
                    self.admission,
                    self.bytes,
                    None,
                );
            }
            Ok(WaitGrant::RetryGlobal) => {}
            Err(_) => {
                if let Some(global) = &self.admission.paired_global {
                    let mut g = global.state.lock();
                    let mut r = self.admission.state.lock();
                    if r.queues[self.priority.index()].remove(self.id) && r.has_waiters() {
                        grant_replica_waiters(&mut g, global.caps, &mut r, self.admission.caps);
                    }
                } else {
                    let mut state = self.admission.state.lock();
                    if state.queues[self.priority.index()].remove(self.id) && state.has_waiters() {
                        state.grant_waiters(self.admission.caps);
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

    /// Whether `Normal`'s own cap blocks its next waiter, so only `Normal` releases can admit it.
    fn normal_capped(&self, caps: DownloadCaps) -> bool {
        let idx = Priority::Normal.index();
        self.reserved_requests[idx] >= caps.normal_max_requests
            || self.queues[idx].front().is_some_and(|waiter| {
                waiter.bytes
                    > caps
                        .normal_max_bytes
                        .saturating_sub(self.reserved_bytes[idx])
            })
    }

    fn active_for(&self, priority: Priority, caps: DownloadCaps) -> (u32, u64) {
        if priority == Priority::Normal && self.normal_capped(caps) {
            let idx = Priority::Normal.index();
            (self.reserved_requests[idx], self.reserved_bytes[idx])
        } else {
            (self.total_reserved_requests(), self.total_reserved_bytes())
        }
    }

    fn ahead_for(&self, priority: Priority, bytes: u64) -> (u32, u64) {
        let high = &self.queues[Priority::High.index()].queue;
        match priority {
            Priority::High => (high.waiting + 1, high.bytes + bytes),
            Priority::Normal => {
                let normal = &self.queues[Priority::Normal.index()].queue;
                (
                    normal.waiting + high.waiting + 1,
                    normal.bytes + high.bytes + bytes,
                )
            }
        }
    }

    /// Predicts wait from queued budget share relative to active capacity, taking the slower of
    /// request-limited and byte-limited turnover (and observed share drain rate when active slots
    /// are stuck). Unknown until an active permit has finished while this queue has stood.
    fn predicted_wait(
        &self,
        priority: Priority,
        bytes: u64,
        caps: DownloadCaps,
        now: Instant,
        is_replica: bool,
    ) -> Option<Duration> {
        let queue = &self.queues[priority.index()].queue;
        let idle = now.saturating_duration_since(queue.last_release?);
        let (active_reqs, active_bytes) = self.active_for(priority, caps);
        if active_reqs == 0 {
            return None;
        }
        let (ahead_reqs, ahead_bytes) = self.ahead_for(priority, bytes);
        let needed_reqs = ahead_reqs.saturating_sub(self.free_requests(priority, caps));
        let needed_bytes = if ahead_bytes > caps.limit_bytes(priority) {
            ahead_bytes
        } else {
            ahead_bytes.saturating_sub(self.free_bytes(priority, caps))
        };
        let active_req_share = caps.request_share(priority, active_reqs);
        let req_wait = queue.requests_pace.predicted_wait(
            caps.request_share(priority, needed_reqs),
            active_req_share / f64::from(active_reqs),
            active_req_share,
            active_reqs,
            idle,
            is_replica,
        );
        let active_byte_share = caps.byte_share(priority, active_bytes);
        let head_bytes = self.queues[Priority::High.index()]
            .front()
            .or_else(|| {
                (priority == Priority::Normal)
                    .then(|| self.queues[Priority::Normal.index()].front())
                    .flatten()
            })
            .map_or(0, |waiter| waiter.bytes);
        let min_byte_share = (active_byte_share / f64::from(active_reqs)).max(
            caps.byte_share(priority, head_bytes.max(bytes))
                .min(active_byte_share),
        );
        let byte_wait = queue.bytes_pace.predicted_wait(
            caps.byte_share(priority, needed_bytes),
            min_byte_share,
            active_byte_share,
            active_reqs,
            idle,
            is_replica,
        );
        req_wait.max(byte_wait)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal enqueue helper keeping lock-held burst and shedding checks together"
    )]
    fn try_enqueue_waiter(
        &mut self,
        caps: DownloadCaps,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
        paired_global: Option<(Priority, u64)>,
        is_replica: bool,
    ) -> Result<(u64, oneshot::Receiver<WaitGrant>, Instant), DownloadError> {
        let now = Instant::now();
        let predicted_wait = self
            .predicted_wait(priority, bytes, caps, now, is_replica)
            .unwrap_or_default();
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
            .checked_add(predicted_wait)
            .is_none_or(|eta| eta >= latest_start)
        {
            return Err(DownloadError::AdmissionTimeout);
        }
        let (id, rx) = waiters.enqueue(bytes, now, expected.is_some(), paired_global);
        Ok((id, rx, latest_start))
    }

    /// `release` is `None` for capacity returned without running a copy (unconsumed grants and
    /// bounces).
    fn release(
        &mut self,
        priority: Priority,
        bytes: u64,
        caps: DownloadCaps,
        release: Option<PermitRelease>,
    ) {
        let idx = priority.index();
        self.reserved_bytes[idx] -= bytes;
        self.reserved_requests[idx] -= 1;
        let update_high = !self.queues[Priority::High.index()].is_empty();
        let update_normal = !self.queues[Priority::Normal.index()].is_empty()
            && (priority == Priority::Normal || !self.normal_capped(caps));
        if let Some(release) = release
            && (update_high || update_normal)
        {
            let now = Instant::now();
            let raw_held = now.saturating_duration_since(release.acquired_at);
            let held = release
                .allowance
                .map_or(raw_held, |cap| raw_held.min(cap))
                .as_secs_f64();
            if update_high {
                self.queues[Priority::High.index()].queue.record_release(
                    now,
                    held,
                    release.allowance,
                    caps.request_share(Priority::High, 1),
                    caps.byte_share(Priority::High, bytes),
                );
            }
            if update_normal {
                self.queues[Priority::Normal.index()].queue.record_release(
                    now,
                    held,
                    release.allowance,
                    caps.request_share(Priority::Normal, 1),
                    caps.byte_share(Priority::Normal, bytes),
                );
            }
        }
    }

    /// Directly hands freed capacity to waiters in strict FIFO order per priority (`High` ahead of
    /// `Normal`), so smaller arrivals and `try_acquire` callers cannot starve a large head waiter.
    fn grant_waiters(&mut self, caps: DownloadCaps) {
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
                if waiter.tx.send(WaitGrant::Single).is_ok() {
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
) {
    let r_idx = Priority::High.index();
    while let Some(front) = replica.queues[r_idx].front() {
        if replica.free_requests(Priority::High, replica_caps) == 0
            || front.bytes > replica.free_bytes(Priority::High, replica_caps)
        {
            break;
        }
        let Some(waiter) = replica.queues[r_idx].pop_front() else {
            break;
        };
        match waiter.paired_global {
            None => {
                if waiter.tx.send(WaitGrant::Single).is_ok() {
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
                    if waiter.tx.send(WaitGrant::Both).is_ok() {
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
    global_release: Option<PermitRelease>,
    replica: &DownloadAdmission,
    replica_bytes: u64,
    replica_release: Option<PermitRelease>,
) {
    let mut g = global.state.lock();
    g.release(priority, global_bytes, global.caps, global_release);
    {
        let mut r = replica.state.lock();
        r.release(Priority::High, replica_bytes, replica.caps, replica_release);
        if r.has_waiters() {
            grant_replica_waiters(&mut g, global.caps, &mut r, replica.caps);
        }
    }
    if g.has_waiters() {
        g.grant_waiters(global.caps);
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
                Some(PermitRelease {
                    acquired_at: self.acquired_at,
                    allowance: None,
                }),
            );
        }
    }
}

#[derive(Debug)]
pub(super) struct DownloadAdmission {
    caps: DownloadCaps,
    paired_global: Option<Arc<DownloadAdmission>>,
    is_replica: bool,
    state: Mutex<BudgetState>,
}

impl DownloadAdmission {
    fn from_caps(
        caps: DownloadCaps,
        paired_global: Option<Arc<DownloadAdmission>>,
        is_replica: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            caps,
            paired_global,
            is_replica,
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
            false,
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
                state.predicted_wait(priority, bytes, self.caps, Instant::now(), self.is_replica)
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

    fn release(&self, priority: Priority, bytes: u64, release: Option<PermitRelease>) {
        if let Some(global) = &self.paired_global {
            let mut g = global.state.lock();
            let mut r = self.state.lock();
            r.release(priority, bytes, self.caps, release);
            if r.has_waiters() {
                grant_replica_waiters(&mut g, global.caps, &mut r, self.caps);
            }
        } else {
            let mut state = self.state.lock();
            state.release(priority, bytes, self.caps, release);
            if state.has_waiters() {
                state.grant_waiters(self.caps);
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
            state.try_enqueue_waiter(
                self.caps,
                priority,
                bytes,
                latest_start,
                expected,
                None,
                self.is_replica,
            )?
        };

        let grant = WaitGuard::new(self, priority, waiter_id, bytes, rx, None)
            .wait(latest_start)
            .await?;
        debug_assert_eq!(grant, WaitGrant::Single);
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
        Arc::clone(&self.by_replica.entry(replica.clone()).or_insert_with(|| {
            DownloadAdmission::from_caps(self.caps, self.paired_global.clone(), true)
        }))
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
    /// Caps the recorded hold and drain intervals so transient stalled copies do not poison
    /// wait predictions during recovery.
    allowance: Option<Duration>,
}

impl CopyPermit {
    pub(super) fn set_allowance(&mut self, allowance: Duration) {
        self.allowance = Some(allowance);
    }

    pub(super) fn from_global(permit: DownloadPermit) -> Self {
        let (global, priority, global_bytes, global_acquired_at) = permit.into_parts();
        Self {
            global,
            priority,
            global_bytes,
            global_acquired_at,
            replica: None,
            allowance: None,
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
            allowance: None,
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
                Some(PermitRelease {
                    acquired_at: old_acquired_at,
                    allowance: self.allowance,
                }),
            );
        }
    }
}

impl Drop for CopyPermit {
    fn drop(&mut self) {
        let global_release = Some(PermitRelease {
            acquired_at: self.global_acquired_at,
            allowance: self.allowance,
        });
        if let Some((replica, replica_bytes, replica_acquired_at)) = self.replica.take() {
            release_paired(
                &self.global,
                self.priority,
                self.global_bytes,
                global_release,
                &replica,
                replica_bytes,
                Some(PermitRelease {
                    acquired_at: replica_acquired_at,
                    allowance: self.allowance,
                }),
            );
        } else {
            self.global
                .release(self.priority, self.global_bytes, global_release);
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
    queued_global: Option<DownloadPermit>,
) -> Result<AcquireStep, AcquireError> {
    let map_replica_err = |error| match error {
        DownloadError::AdmissionTimeout => AcquireError::ReplicaTimeout { queued: false },
        other => AcquireError::Download(other),
    };
    let mut g = global.state.lock();
    let mut r = replica_budget.state.lock();
    if let Some(global_permit) = queued_global {
        if r.try_reserve(Priority::High, charge, replica_budget.caps) {
            let (global, priority, global_bytes, _) = global_permit.into_parts();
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
            replica_budget.caps,
            Priority::High,
            charge,
            replica_latest_start,
            None,
            Some((priority, body_bytes)),
            true,
        );
        let (_, g_prio, g_bytes, _) = global_permit.into_parts();
        g.release(g_prio, g_bytes, global.caps, None);
        drop(r);
        if g.has_waiters() {
            g.grant_waiters(global.caps);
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
                replica_budget.caps,
                Priority::High,
                charge,
                replica_latest_start,
                None,
                Some((priority, body_bytes)),
                true,
            )
            .map_err(map_replica_err)?;
        return Ok(AcquireStep::WaitReplica(id, rx, deadline));
    }
    drop(r);
    let (id, rx, deadline) = g
        .try_enqueue_waiter(
            global.caps,
            priority,
            body_bytes,
            latest_start,
            Some(allowance),
            None,
            false,
        )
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
    let mut queued_global: Option<DownloadPermit> = None;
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
                debug_assert_eq!(grant, WaitGrant::Single);
                queued_global = Some(global.new_permit(priority, body_bytes));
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
                    WaitGrant::Both => {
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
                    WaitGrant::Single => unreachable!("paired waiter expects paired grant"),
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
        let mut seed = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(seed.as_mut()).is_pending());
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());

        // Standing Normal queue + 400 ms hold time -> 50/75 share takes ~267 ms (> 250 ms).
        sleep(Duration::from_millis(400)).await;
        drop(n2);
        let n2 = seed.await.expect("seeded normal waiter granted");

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

        // Dropping `p1` after 10 ms establishes a 10 ms hold time with `waiting == 2` (`w3` and
        // `w4` still queued).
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

        // Minor jitter past one hold time keeps the wait at `held * waiting` (20 ms).
        sleep(Duration::from_millis(5)).await;
        assert_eq!(
            admission.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(20))
        );

        // Stalling past `held * waiting` monotonically tracks stall duration instead of 0.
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

        drop(p0);
        tokio::time::advance(Duration::from_micros(10)).await;
        // Dropping `w1` before polling transfers `WaitGrant::Single` / `WaitGrant::Both` to `w2`
        // without recording an unconsumed microsecond hold.
        drop(w1);
        assert_eq!(predicted(), None);

        let p2 = w2.await.unwrap();
        tokio::time::advance(Duration::from_millis(100)).await;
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
        use super::{BudgetState, DownloadCaps, PermitRelease, WaitGrant};

        // Releasing `p_large` (80 B held 100 ms) grants 4 × 20 B waiters at once; 5 × 20 B left +
        // 20 B arrival is 1.2× the 100 B active budget (120 ms), and 1 × 20 B left + 20 B is 0.4×
        // (40 ms).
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
            Some(Duration::from_millis(120))
        );
        drop(waiters.drain(..4));
        assert_eq!(
            admission.headroom(Priority::Normal, 20).predicted_wait,
            Some(Duration::from_millis(40))
        );
        drop((w1, granted, waiters));

        // Closed receivers skipped inside `grant_waiters` do not corrupt hold-time estimates.
        let caps = DownloadCaps {
            max_bytes: 20,
            normal_max_bytes: 20,
            max_requests: 1,
            normal_max_requests: 1,
        };
        let t0 = Instant::now();
        let mut state = BudgetState::default();
        assert!(state.try_reserve(Priority::Normal, 20, caps));
        let mut rxs: Vec<_> = (0..6)
            .map(|_| {
                state.queues[Priority::Normal.index()]
                    .enqueue(20, t0, false, None)
                    .1
            })
            .collect();
        sleep(Duration::from_millis(100)).await;
        state.release(
            Priority::Normal,
            20,
            caps,
            Some(PermitRelease {
                acquired_at: t0,
                allowance: None,
            }),
        );
        state.grant_waiters(caps);
        assert_eq!(rxs.remove(0).try_recv(), Ok(WaitGrant::Single));
        drop(rxs.drain(..3).collect::<Vec<_>>());
        let t1 = Instant::now();
        sleep(Duration::from_millis(100)).await;
        state.release(
            Priority::Normal,
            20,
            caps,
            Some(PermitRelease {
                acquired_at: t1,
                allowance: None,
            }),
        );
        state.grant_waiters(caps);
        assert_eq!(rxs.remove(0).try_recv(), Ok(WaitGrant::Single));
        assert_eq!(
            state.predicted_wait(Priority::Normal, 20, caps, Instant::now(), true),
            Some(Duration::from_millis(200))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn mixed_size_batches_and_tiny_arrivals_preserve_byte_share_predictions() {
        // Alternating 1 × 90 B and 9 × 10 B batches every 100 ms in a standing queue: a 90 B
        // arrival behind 9 × 10 B waiters sees 180/90 = 2.0 turns -> 200 ms (not ~556 ms).
        let alt = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 90,
            max_inflight_requests: 16,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let late = Instant::now() + Duration::from_secs(30);
        let mut active = vec![alt.try_acquire(Priority::Normal, 90).unwrap()];
        let mut queued_smalls =
            pin_pending_n(9, |_| alt.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        for _ in 0..4 {
            let next_large = pin_pending(alt.acquire(Priority::Normal, 90, late, UNHURRIED)).await;
            sleep(Duration::from_millis(100)).await;
            drop(active);
            let small_permits: Vec<_> = futures::future::join_all(queued_smalls)
                .await
                .into_iter()
                .map(Result::unwrap)
                .collect();
            queued_smalls =
                pin_pending_n(9, |_| alt.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
            sleep(Duration::from_millis(100)).await;
            drop(small_permits);
            active = vec![next_large.await.unwrap()];
        }
        assert_eq!(
            alt.headroom(Priority::Normal, 90).predicted_wait,
            Some(Duration::from_millis(200))
        );
        drop((active, queued_smalls));

        // Tiny cold-start read (1 KiB, 20 ms) followed by 16 MiB (200 ms) is dominated by the
        // 16 MiB budget share, and a 1 KiB arrival behind a full active budget waits for at least
        // one active permit to finish.
        let byte_cap = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 128 * 1024 * 1024,
            max_inflight_requests: 1024,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let mut active: Vec<_> = (0..8)
            .map(|_| {
                byte_cap
                    .try_acquire(Priority::Normal, 16 * 1024 * 1024)
                    .unwrap()
            })
            .collect();
        let tiny_w = pin_pending(byte_cap.acquire(Priority::Normal, 1024, late, UNHURRIED)).await;
        let fill_w =
            pin_pending(byte_cap.acquire(Priority::Normal, 16 * 1024 * 1024, late, UNHURRIED))
                .await;
        let blocker = pin_pending(byte_cap.acquire(Priority::Normal, 1024, late, UNHURRIED)).await;
        sleep(Duration::from_millis(200)).await;
        drop(active.pop().unwrap());
        let tiny = tiny_w.await.unwrap();
        sleep(Duration::from_millis(20)).await;
        drop(tiny);
        active.push(fill_w.await.unwrap());
        let tiny_wait = byte_cap
            .headroom(Priority::Normal, 1024)
            .predicted_wait
            .expect("pace established");
        assert!(
            (Duration::from_millis(22)..=Duration::from_millis(27)).contains(&tiny_wait),
            "expected ~25 ms (1/8 of ~200 ms active wave), got {tiny_wait:?}"
        );
        drop((active, blocker));
    }

    #[tokio::test(start_paused = true)]
    async fn transient_slow_copies_recover_and_shed_stalls_promptly() {
        let late = Instant::now() + Duration::from_secs(30);

        // One 500 ms stall inside a 10 ms pace recovers quickly once 10 ms copies resume.
        let rec = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let mut active = rec.try_acquire(Priority::Normal, 1).unwrap();
        let mut waiters =
            pin_pending_n(22, |_| rec.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        sleep(Duration::from_millis(500)).await;
        drop(active);
        active = waiters.remove(0).await.unwrap();
        for _ in 0..19 {
            sleep(Duration::from_millis(10)).await;
            drop(active);
            active = waiters.remove(0).await.unwrap();
        }
        let recovered = rec
            .headroom(Priority::Normal, 1)
            .predicted_wait
            .expect("pace measured");
        assert!(
            recovered <= Duration::from_millis(32),
            "expected ~30 ms after recovery from 500 ms stall, got {recovered:?}"
        );
        drop((active, waiters));

        // Slow 1 s first copy followed by three 20 ms copies still sheds on a 150 ms stall.
        let slow_first = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let mut active = slow_first.try_acquire(Priority::Normal, 1).unwrap();
        let mut waiters = pin_pending_n(5, |_| {
            slow_first.acquire(Priority::Normal, 1, late, UNHURRIED)
        })
        .await;
        for hold_ms in [1_000, 20, 20, 20] {
            sleep(Duration::from_millis(hold_ms)).await;
            drop(active);
            active = waiters.remove(0).await.unwrap();
        }
        sleep(Duration::from_millis(150)).await;
        let err = slow_first
            .acquire(
                Priority::Normal,
                1,
                Instant::now() + Duration::from_millis(100),
                UNHURRIED,
            )
            .await
            .err()
            .expect("150 ms stall should shed 100 ms slack");
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        drop((active, waiters));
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
    async fn sub_millisecond_stalls_and_replica_wave_stalls_grow_monotonically() {
        // Fast sub-millisecond replica (50 us hold) detects a 500 ms stall.
        let fast = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let late = Instant::now() + Duration::from_secs(10);
        let p0 = fast.try_acquire(&r0, 1).unwrap();
        let w0 = pin_pending(fast.acquire(&r0, 1, late)).await;
        let w1 = pin_pending(fast.acquire(&r0, 1, late)).await;
        tokio::time::advance(Duration::from_micros(50)).await;
        drop(p0);
        let p1 = w0.await.unwrap();
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(
            fast.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(500))
        );
        drop((p1, w1));

        // 64-slot 250 ms replica with 15 waiters grows monotonically across the 250 ms mark
        // instead of dropping from a fallback penalty to ~1 ms.
        let wave = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(64),
                ..ReplicaLimits::default()
            },
            None,
        );
        let active: Vec<_> = (0..64).map(|_| wave.try_acquire(&r0, 1).unwrap()).collect();
        let wave2_waiters = pin_pending_n(64, |_| wave.acquire(&r0, 1, late)).await;
        let waiters = pin_pending_n(15, |_| wave.acquire(&r0, 1, late)).await;
        tokio::time::advance(Duration::from_millis(250)).await;
        drop(active);
        let active2: Vec<_> = futures::future::join_all(wave2_waiters)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        tokio::time::advance(Duration::from_millis(249)).await;
        let at_249 = wave.headroom(&r0, 1).predicted_wait.expect("measured wait");
        tokio::time::advance(Duration::from_millis(2)).await;
        let at_251 = wave.headroom(&r0, 1).predicted_wait.expect("measured wait");
        tokio::time::advance(Duration::from_millis(109)).await;
        let at_360 = wave.headroom(&r0, 1).predicted_wait.expect("measured wait");
        assert!(
            at_249 <= at_251,
            "249 ms ({at_249:?}) > 251 ms ({at_251:?})"
        );
        assert!(
            (Duration::from_millis(355)..=Duration::from_millis(365)).contains(&at_360),
            "expected ~360 ms stall at 360 ms, got {at_360:?}"
        );
        drop((active2, waiters));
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
        drop(p_unpaired);
        // 50 B active (`p2`), 120 B ahead (`big` + arrival); fragmented 50 B free space cannot fit
        // either 60 B copy -> 120 B / 50 B * 100 ms = 240 ms.
        let headroom = ra.headroom(&rep_r, 60);
        assert_eq!(headroom.waiting, 1);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(240)));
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
        // 100 B active (`p2` 40 B + `held` 40 B + 10 × 2 B), 120 B ahead (2 × 40 B + 40 B),
        // 100 ms hold, 50 ms idle -> 100 ms * 1.2 - 50 ms = 70 ms.
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(70)));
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

    #[tokio::test(start_paused = true)]
    async fn consumed_small_first_batch_does_not_collapse_wait_for_large_reads() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let late = Instant::now() + Duration::from_secs(60);
        let sizes = std::iter::once(100)
            .chain(std::iter::repeat_n(2, 50))
            .chain(std::iter::repeat_n(100, 5));
        for bytes in sizes {
            let admission = std::sync::Arc::clone(&admission);
            tokio::spawn(async move {
                let permit = admission
                    .acquire(Priority::Normal, bytes, late, UNHURRIED)
                    .await
                    .unwrap();
                sleep(Duration::from_millis(100)).await;
                drop(permit);
            });
            tokio::task::yield_now().await;
        }
        // The first large read was just admitted; four more are ahead, 100 ms each.
        sleep(Duration::from_millis(201)).await;
        let predicted = admission.headroom(Priority::Normal, 100).predicted_wait;
        assert!(
            predicted >= Some(Duration::from_millis(400)),
            "true wait is 499 ms, predicted {predicted:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn swap_replica_and_priority_reserve_preserve_wait_predictions() {
        use super::try_acquire_copy;

        // Swapping a replica permit records the old replica's hold time.
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 8,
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
        let (r0, r1) = (
            ReplicaName::new("r0").unwrap(),
            ReplicaName::new("r1").unwrap(),
        );
        let late = Instant::now() + Duration::from_secs(10);
        let mut copy = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 1)
            .into_permit()
            .unwrap();
        let w1 = pin_pending(ra.acquire(&r0, 1, late)).await;
        let w2 = pin_pending(ra.acquire(&r0, 1, late)).await;
        sleep(Duration::from_millis(100)).await;
        copy.swap_replica(ra.try_acquire(&r1, 1));
        let p_r0 = w1.await.unwrap();
        assert_eq!(
            ra.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(200))
        );
        drop((copy, p_r0, w2));

        // Fast High traffic inside High's exclusive reserve does not pollute Normal's hold time
        // when Normal is at its own cap.
        let reserved = reserved_admission();
        let n1 = reserved.try_acquire(Priority::Normal, 50).unwrap();
        let n2 = reserved.try_acquire(Priority::Normal, 25).unwrap();
        let n_wait = pin_pending(reserved.acquire(Priority::Normal, 25, late, UNHURRIED)).await;
        let n_tail = pin_pending(reserved.acquire(Priority::Normal, 75, late, UNHURRIED)).await;
        sleep(Duration::from_millis(200)).await;
        drop(n2);
        let n2 = n_wait.await.unwrap();
        for _ in 0..10 {
            let h = reserved.try_acquire(Priority::High, 25).unwrap();
            sleep(Duration::from_millis(5)).await;
            drop(h);
        }
        // Normal held 200 ms with 50 ms idle and 150/75 = 2.0 turns ahead -> 350 ms, unaffected by
        // the ten 5 ms High completions in High's exclusive 25 B reserve.
        assert_eq!(
            reserved.headroom(Priority::Normal, 75).predicted_wait,
            Some(Duration::from_millis(350))
        );
        drop((n1, n2, n_tail));
    }

    #[tokio::test(start_paused = true)]
    async fn high_releases_do_not_skew_normal_blocked_just_below_its_cap() {
        let late = Instant::now() + Duration::from_secs(10);
        let reserved = reserved_admission();
        let n1 = reserved.try_acquire(Priority::Normal, 45).unwrap();
        let n2 = reserved.try_acquire(Priority::Normal, 25).unwrap();
        let n_wait = pin_pending(reserved.acquire(Priority::Normal, 25, late, UNHURRIED)).await;
        let n_tail = pin_pending(reserved.acquire(Priority::Normal, 75, late, UNHURRIED)).await;
        sleep(Duration::from_millis(200)).await;
        drop(n2);
        let n2 = n_wait.await.unwrap();
        for _ in 0..10 {
            let h = reserved.try_acquire(Priority::High, 25).unwrap();
            sleep(Duration::from_millis(5)).await;
            drop(h);
        }
        // 70 B Normal active, 150 B ahead -> 150/70 * 200 ms - 50 ms idle ≈ 378 ms, unaffected by
        // High releases.
        let predicted = reserved.headroom(Priority::Normal, 75).predicted_wait;
        assert!(
            predicted >= Some(Duration::from_millis(350)),
            "High releases cannot admit a 75 B Normal waiter, got {predicted:?}"
        );
        drop((n1, n2, n_tail));
    }

    #[tokio::test(start_paused = true)]
    async fn byte_blocked_mixed_sizes_and_small_reads_preserve_byte_wait() {
        let late = Instant::now() + Duration::from_secs(10);

        // 40 B active + 60 B free behind a 70 B head waiter: a 10 B arrival fits in the remaining
        // 30 B once the 40 B copy finishes (100 ms), rather than charging two turnovers (200 ms).
        let free_cap = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            max_inflight_requests: 10,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let p0 = free_cap.try_acquire(Priority::Normal, 40).unwrap();
        let p1 = free_cap.try_acquire(Priority::Normal, 40).unwrap();
        let w_big = pin_pending(free_cap.acquire(Priority::Normal, 70, late, UNHURRIED)).await;
        sleep(Duration::from_millis(100)).await;
        drop(p0);
        assert_eq!(
            free_cap.headroom(Priority::Normal, 10).predicted_wait,
            Some(Duration::from_millis(100))
        );
        drop((p1, w_big));

        // On a 24 MiB byte-capped replica with 1 × 16 MiB + 10 × 64 KiB active, a 16 MiB head
        // waiter requires a 16 MiB release (~100 ms), not the average 1.5 MiB permit size.
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_bytes: Some(24 * 1024 * 1024),
                ..ReplicaLimits::default()
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let seed_page = ra.try_acquire(&r0, 16 * 1024 * 1024).unwrap();
        let smalls: Vec<_> = (0..10)
            .map(|_| ra.try_acquire(&r0, 64 * 1024).unwrap())
            .collect();
        let w_page1 = pin_pending(ra.acquire(&r0, 16 * 1024 * 1024, late)).await;
        let w_page2 = pin_pending(ra.acquire(&r0, 16 * 1024 * 1024, late)).await;
        sleep(Duration::from_millis(100)).await;
        drop(seed_page);
        let p_page1 = w_page1.await.unwrap();
        // A 64 KiB arrival behind the 16 MiB head waiter must still wait for the active 16 MiB
        // page (~96 ms), not `active_bytes / 11`.
        let small_behind_page = ra
            .headroom(&r0, 64 * 1024)
            .predicted_wait
            .expect("byte pace established");
        assert!(
            small_behind_page >= Duration::from_millis(90),
            "64 KiB behind 16 MiB head waiter under-predicted as {small_behind_page:?}"
        );
        drop((p_page1, smalls, w_page2));

        // Sustained 4 KiB (20 ms) traffic in a 128 MiB byte-capped queue does not dilute the
        // 200 ms byte-weighted hold time of 16 MiB pages via request share.
        let mixed = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 128 * 1024 * 1024,
            max_inflight_requests: 1024,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let mut pages: Vec<_> = (0..8)
            .map(|_| {
                mixed
                    .try_acquire(Priority::Normal, 16 * 1024 * 1024)
                    .unwrap()
            })
            .collect();
        let next_smalls = pin_pending_n(100, |_| {
            mixed.acquire(Priority::Normal, 4 * 1024, late, UNHURRIED)
        })
        .await;
        let queued_page1 =
            pin_pending(mixed.acquire(Priority::Normal, 16 * 1024 * 1024, late, UNHURRIED)).await;
        let queued_page2 =
            pin_pending(mixed.acquire(Priority::Normal, 16 * 1024 * 1024, late, UNHURRIED)).await;
        let p_freed = pages.pop().unwrap();
        sleep(Duration::from_millis(200)).await;
        drop(p_freed);
        let small_permits: Vec<_> = futures::future::join_all(next_smalls)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        sleep(Duration::from_millis(20)).await;
        drop(small_permits);
        pages.push(queued_page1.await.unwrap());
        let wait = mixed
            .headroom(Priority::Normal, 16 * 1024 * 1024)
            .predicted_wait
            .expect("pace established");
        assert!(
            wait >= Duration::from_millis(45),
            "100 small reads diluted byte-capped hold prediction to {wait:?}"
        );
        drop((pages, queued_page2));
    }

    #[tokio::test(start_paused = true)]
    async fn drain_rate_readiness_and_decay_track_stuck_slots() {
        let late = Instant::now() + Duration::from_secs(60);

        // Global queue requires `drain_secs >= held` before engaging drain-rate inflation, whereas
        // per-replica queues engage on the first positive drain interval.
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(4),
                ..ReplicaLimits::default()
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let g_stuck: Vec<_> = (0..3)
            .map(|_| global.try_acquire(Priority::Normal, 1).unwrap())
            .collect();
        let mut g_fast = global.try_acquire(Priority::Normal, 1).unwrap();
        let mut g_waiters =
            pin_pending_n(5, |_| global.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        let r_stuck: Vec<_> = (0..3).map(|_| ra.try_acquire(&r0, 1).unwrap()).collect();
        let mut r_fast = ra.try_acquire(&r0, 1).unwrap();
        let mut r_waiters = pin_pending_n(5, |_| ra.acquire(&r0, 1, late)).await;

        // First release at 100 ms establishes `held = 100 ms` with no `dt` yet.
        sleep(Duration::from_millis(100)).await;
        drop((g_fast, r_fast));
        g_fast = g_waiters.remove(0).await.unwrap();
        r_fast = r_waiters.remove(0).await.unwrap();

        // Second release 50 ms later (`dt = 50 ms < held`): replica engages drain rate (~100 ms
        // hold -> 200 ms/share), while global stays on hold-based turnover (~88 ms/share).
        sleep(Duration::from_millis(50)).await;
        drop((g_fast, r_fast));
        g_fast = g_waiters.remove(0).await.unwrap();
        r_fast = r_waiters.remove(0).await.unwrap();
        let g_early = global.headroom(Priority::Normal, 1).predicted_wait.unwrap();
        let r_early = ra.headroom(&r0, 1).predicted_wait.unwrap();
        assert!(
            r_early >= Duration::from_millis(180) && g_early <= Duration::from_millis(110),
            "expected replica drain ready ({r_early:?}) before global ({g_early:?})"
        );

        // Two more 100 ms cycles cross `drain_secs >= held` on global so stuck slots inflate wait.
        for _ in 0..2 {
            sleep(Duration::from_millis(100)).await;
            drop(g_fast);
            g_fast = g_waiters.remove(0).await.unwrap();
        }
        let g_stuck_wait = global.headroom(Priority::Normal, 1).predicted_wait.unwrap();
        assert!(
            g_stuck_wait >= Duration::from_millis(150),
            "sustained global stuck slots should engage drain rate, got {g_stuck_wait:?}"
        );

        // Once the 3 stuck slots recover and full 4-slot turnovers resume, drain-rate time decay
        // brings predictions back down toward the normal ~100 ms hold pace.
        let mut g_active = g_stuck;
        g_active.push(g_fast);
        for _ in 0..5 {
            g_waiters.extend(
                pin_pending_n(4, |_| global.acquire(Priority::Normal, 1, late, UNHURRIED)).await,
            );
            sleep(Duration::from_millis(100)).await;
            drop(g_active);
            g_active = futures::future::join_all(g_waiters.drain(..4))
                .await
                .into_iter()
                .map(Result::unwrap)
                .collect();
        }
        let g_recovered = global.headroom(Priority::Normal, 1).predicted_wait.unwrap();
        assert!(
            g_recovered <= Duration::from_millis(115),
            "drain rate should decay back to ~100 ms after stuck slots recover, got {g_recovered:?}"
        );
        drop((g_active, g_waiters, r_stuck, r_fast, r_waiters));
    }

    #[tokio::test(start_paused = true)]
    async fn allowance_dt_cap_scarcer_resource_and_replica_only_idle_floor() {
        use super::CopyPermit;

        let late = Instant::now() + Duration::from_secs(60);
        let r0 = ReplicaName::new("r0").unwrap();

        // Mid-wave / idle floor applies only to per-replica queues, never to global shedding.
        let g_wave = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let r_wave = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(4),
                ..ReplicaLimits::default()
            },
            None,
        );
        let gw1: Vec<_> = (0..4)
            .map(|_| g_wave.try_acquire(Priority::Normal, 1).unwrap())
            .collect();
        let rw1: Vec<_> = (0..4)
            .map(|_| r_wave.try_acquire(&r0, 1).unwrap())
            .collect();
        let gw2_waiters =
            pin_pending_n(4, |_| g_wave.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        let rw2_waiters = pin_pending_n(4, |_| r_wave.acquire(&r0, 1, late)).await;
        let g_keep = pin_pending(g_wave.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        let r_keep = pin_pending(r_wave.acquire(&r0, 1, late)).await;
        sleep(Duration::from_millis(100)).await;
        drop((gw1, rw1));
        let gw2: Vec<_> = futures::future::join_all(gw2_waiters)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        let rw2: Vec<_> = futures::future::join_all(rw2_waiters)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        sleep(Duration::from_millis(60)).await;
        assert_eq!(
            g_wave.headroom(Priority::Normal, 1).predicted_wait,
            Some(Duration::ZERO)
        );
        assert_eq!(
            r_wave.headroom(&r0, 1).predicted_wait,
            Some(Duration::from_millis(60))
        );
        drop((gw2, rw2, g_keep, r_keep));

        // Allowance caps `dt` as well as `held`, preventing a 1 s stalled release from inflating
        // `drain_secs` past the copy's cap.
        let capped = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 2,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let p_a = CopyPermit::from_global(capped.try_acquire(Priority::Normal, 1).unwrap());
        let mut p_b = CopyPermit::from_global(capped.try_acquire(Priority::Normal, 1).unwrap());
        p_b.set_allowance(Duration::from_millis(100));
        let w1 = pin_pending(capped.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        let w2 = pin_pending(capped.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        let w3 = pin_pending(capped.acquire(Priority::Normal, 1, late, UNHURRIED)).await;
        sleep(Duration::from_millis(100)).await;
        drop(p_a);
        let p_next = w1.await.unwrap();
        sleep(Duration::from_millis(1_000)).await;
        drop(p_b);
        let p_next2 = w2.await.unwrap();
        let capped_wait = capped.headroom(Priority::Normal, 1).predicted_wait.unwrap();
        assert!(
            capped_wait <= Duration::from_millis(220),
            "1 s stalled dt should be capped by 100 ms allowance, got {capped_wait:?}"
        );
        drop((p_next, p_next2, w3));

        // When both request and byte caps are tight, `predicted_wait` takes the scarcer resource.
        let dual = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            max_inflight_bytes: 100,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let p_big = dual.try_acquire(Priority::Normal, 70).unwrap();
        let p_s1 = dual.try_acquire(Priority::Normal, 10).unwrap();
        let p_s2 = dual.try_acquire(Priority::Normal, 10).unwrap();
        let p_s3 = dual.try_acquire(Priority::Normal, 10).unwrap();
        let w_hold = pin_pending(dual.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        let w_tail = pin_pending(dual.acquire(Priority::Normal, 10, late, UNHURRIED)).await;
        sleep(Duration::from_millis(100)).await;
        drop(p_s1);
        let p_s1 = w_hold.await.unwrap();
        // 4/4 reqs active (0 free), 100/100 B active. A 1 B arrival needs 2/4 req slots (50 ms)
        // vs 11/100 B (min_share 25 ms) -> request pace wins (50 ms); a 90 B arrival needs 100/100
        // B (100 ms) vs 2/4 req slots (50 ms) -> byte pace wins (100 ms).
        assert_eq!(
            dual.headroom(Priority::Normal, 1).predicted_wait,
            Some(Duration::from_millis(50))
        );
        assert_eq!(
            dual.headroom(Priority::Normal, 90).predicted_wait,
            Some(Duration::from_millis(100))
        );
        drop((p_big, p_s1, p_s2, p_s3, w_tail));
    }
}
