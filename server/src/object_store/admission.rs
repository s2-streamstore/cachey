use std::{collections::VecDeque, sync::Arc, time::Duration};

use dashmap::DashMap;
use parking_lot::Mutex;
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{DownloadError, DownloadLimits, ReplicaLimits};
use crate::types::{Priority, ReplicaName};

const INTERVAL_ALPHA: f64 = 0.1;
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

/// Copies waiting for admission, which depart when admitted, expired, or cancelled.
#[derive(Debug, Default)]
struct Queue {
    waiting: u32,
    /// When the queue last became non-empty.
    formed_at: Option<Instant>,
    /// Moving average of the time between departures since the queue last emptied.
    interval: Duration,
    last_departure: Option<Instant>,
}

impl Queue {
    /// Each copy ahead, and then this one, takes an interval to depart, counting from the
    /// last departure.
    fn predicted_wait(&self, now: Instant) -> Duration {
        self.last_departure.map_or(Duration::ZERO, |last| {
            self.interval
                .saturating_mul(self.waiting + 1)
                .saturating_sub(now.saturating_duration_since(last))
        })
    }

    fn observed_predicted_wait(&self, now: Instant) -> Option<Duration> {
        let last = self.last_departure?;
        if self.interval.is_zero() {
            return None;
        }
        let elapsed = now.saturating_duration_since(last);
        let wait = if elapsed <= self.interval {
            self.interval
                .saturating_mul(self.waiting + 1)
                .saturating_sub(elapsed)
        } else {
            self.interval.saturating_mul(self.waiting).max(elapsed)
        };
        Some(wait)
    }

    fn depart(&mut self, now: Instant) {
        self.waiting -= 1;
        if self.waiting == 0 {
            *self = Self::default();
        } else if let Some(last) = self.last_departure.replace(now) {
            let interval = now.saturating_duration_since(last);
            self.interval = if self.interval.is_zero() {
                interval
            } else {
                self.interval.mul_f64(1.0 - INTERVAL_ALPHA) + interval.mul_f64(INTERVAL_ALPHA)
            };
        }
    }
}

/// FIFO waiter queue paired with departure-interval wait prediction.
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

    fn pop_front(&mut self, now: Instant) -> Option<WaiterEntry> {
        let waiter = self.waiters.pop_front()?;
        self.queue.depart(now);
        Some(waiter)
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

    fn remove(&mut self, id: u64, now: Instant) -> bool {
        if let Some(position) = self.waiters.iter().position(|entry| entry.id == id) {
            self.waiters.remove(position);
            self.queue.depart(now);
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
            Ok(WaitGrant::Single) => self.admission.release(self.priority, self.bytes),
            Ok(WaitGrant::Both) => {
                let global = self
                    .admission
                    .paired_global
                    .as_ref()
                    .expect("paired grant requires paired global admission");
                let (g_prio, g_bytes) = self
                    .paired_global
                    .expect("paired grant requires paired global reservation");
                release_paired(global, g_prio, g_bytes, self.admission, self.bytes);
            }
            Ok(WaitGrant::RetryGlobal) => {}
            Err(_) => {
                let now = Instant::now();
                if let Some(global) = &self.admission.paired_global {
                    let mut g = global.state.lock();
                    let mut r = self.admission.state.lock();
                    if r.queues[self.priority.index()].remove(self.id, now) && r.has_waiters() {
                        grant_replica_waiters(
                            &mut g,
                            global.caps,
                            &mut r,
                            self.admission.caps,
                            now,
                        );
                    }
                } else {
                    let mut state = self.admission.state.lock();
                    if state.queues[self.priority.index()].remove(self.id, now)
                        && state.has_waiters()
                    {
                        state.grant_waiters(self.admission.caps, now);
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
            .checked_add(waiters.queue.predicted_wait(now))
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
    fn grant_waiters(&mut self, caps: DownloadCaps, now: Instant) {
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
                let Some(waiter) = self.queues[idx].pop_front(now) else {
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
    now: Instant,
) {
    let r_idx = Priority::High.index();
    while let Some(front) = replica.queues[r_idx].front() {
        if replica.free_requests(Priority::High, replica_caps) == 0
            || front.bytes > replica.free_bytes(Priority::High, replica_caps)
        {
            break;
        }
        let Some(waiter) = replica.queues[r_idx].pop_front(now) else {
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
    replica: &DownloadAdmission,
    replica_bytes: u64,
) {
    let now = Instant::now();
    let mut g = global.state.lock();
    g.release(priority, global_bytes);
    {
        let mut r = replica.state.lock();
        r.release(Priority::High, replica_bytes);
        if r.has_waiters() {
            grant_replica_waiters(&mut g, global.caps, &mut r, replica.caps, now);
        }
    }
    if g.has_waiters() {
        g.grant_waiters(global.caps, now);
    }
}

pub(super) struct DownloadPermit {
    admission: Option<Arc<DownloadAdmission>>,
    priority: Priority,
    bytes: u64,
}

impl DownloadPermit {
    fn into_parts(mut self) -> (Arc<DownloadAdmission>, Priority, u64) {
        let admission = self.admission.take().expect("permit already consumed");
        (admission, self.priority, self.bytes)
    }
}

impl Drop for DownloadPermit {
    fn drop(&mut self) {
        if let Some(admission) = self.admission.take() {
            admission.release(self.priority, self.bytes);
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
                queue.queue.observed_predicted_wait(Instant::now())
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
        }
    }

    fn release(&self, priority: Priority, bytes: u64) {
        let now = Instant::now();
        if let Some(global) = &self.paired_global {
            let mut g = global.state.lock();
            let mut r = self.state.lock();
            r.release(priority, bytes);
            if r.has_waiters() {
                grant_replica_waiters(&mut g, global.caps, &mut r, self.caps, now);
            }
        } else {
            let mut state = self.state.lock();
            state.release(priority, bytes);
            if state.has_waiters() {
                state.grant_waiters(self.caps, now);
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
    replica: Option<(Arc<DownloadAdmission>, u64)>,
}

impl CopyPermit {
    pub(super) fn from_global(permit: DownloadPermit) -> Self {
        let (global, priority, global_bytes) = permit.into_parts();
        Self {
            global,
            priority,
            global_bytes,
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
        Self {
            global,
            priority,
            global_bytes,
            replica: Some((replica, replica_bytes)),
        }
    }

    pub(super) fn swap_replica(&mut self, new_replica: Option<DownloadPermit>) {
        let old = self.replica.take();
        self.replica = new_replica.map(|permit| {
            let (admission, _, bytes) = permit.into_parts();
            (admission, bytes)
        });
        if let Some((old_replica, old_bytes)) = old {
            old_replica.release(Priority::High, old_bytes);
        }
    }
}

impl Drop for CopyPermit {
    fn drop(&mut self) {
        if let Some((replica, replica_bytes)) = self.replica.take() {
            release_paired(
                &self.global,
                self.priority,
                self.global_bytes,
                &replica,
                replica_bytes,
            );
        } else {
            self.global.release(self.priority, self.global_bytes);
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
            let (global, priority, global_bytes) = global_permit.into_parts();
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
        let (_, g_prio, g_bytes) = global_permit.into_parts();
        g.release(g_prio, g_bytes);
        drop(r);
        if g.has_waiters() {
            g.grant_waiters(global.caps, queued_at);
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

        // Once the queue empties, its departures no longer predict waits.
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
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());

        // Standing Normal queue + 200 ms departure EWMA -> predicted_wait >= 400 ms.
        let (r1, r2) = tokio::join!(
            admission.acquire(
                Priority::Normal,
                25,
                Instant::now() + Duration::from_millis(100),
                UNHURRIED
            ),
            admission.acquire(
                Priority::Normal,
                25,
                Instant::now() + Duration::from_millis(300),
                UNHURRIED
            ),
        );
        assert!(matches!(r1, Err(DownloadError::AdmissionTimeout)));
        assert!(matches!(r2, Err(DownloadError::AdmissionTimeout)));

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

        // First departure sets `last_departure`; second departure 10 ms later sets `interval =
        // 10ms` with `waiting == 2` (`w3` and `w4` still queued).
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
}
