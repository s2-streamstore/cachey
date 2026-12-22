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

#[derive(Debug)]
struct WaiterEntry {
    id: u64,
    bytes: u64,
    tx: oneshot::Sender<()>,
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
    ) -> (u64, oneshot::Receiver<()>) {
        if track_burst {
            self.queue.formed_at.get_or_insert(now);
        }
        self.queue.waiting += 1;
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        let (tx, rx) = oneshot::channel();
        self.waiters.push_back(WaiterEntry { id, bytes, tx });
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
    rx: oneshot::Receiver<()>,
    active: bool,
}

impl<'a> WaitGuard<'a> {
    fn new(
        admission: &'a DownloadAdmission,
        priority: Priority,
        id: u64,
        bytes: u64,
        rx: oneshot::Receiver<()>,
    ) -> Self {
        Self {
            admission,
            priority,
            id,
            bytes,
            rx,
            active: true,
        }
    }

    async fn wait(mut self, latest_start: Instant) -> Result<(), DownloadError> {
        timeout_at(latest_start, &mut self.rx)
            .await
            .map_err(|_| DownloadError::AdmissionTimeout)?
            .map_err(|_| DownloadError::AdmissionTimeout)?;
        self.active = false;
        Ok(())
    }
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.rx.close();
        if self.rx.try_recv().is_ok() {
            self.admission.release(self.priority, self.bytes);
        } else {
            let mut state = self.admission.state.lock();
            let now = Instant::now();
            if state.queues[self.priority.index()].remove(self.id, now) && state.has_waiters() {
                state.grant_waiters(self.admission.caps, now);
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

    fn try_reserve(&mut self, priority: Priority, bytes: u64, caps: DownloadCaps) -> bool {
        if !self.has_headroom(priority, bytes, caps) {
            return false;
        }
        let idx = priority.index();
        self.reserved_bytes[idx] += bytes;
        self.reserved_requests[idx] += 1;
        true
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
                if waiter.tx.send(()).is_ok() {
                    self.reserved_bytes[idx] += waiter.bytes;
                    self.reserved_requests[idx] += 1;
                }
            }
        }
    }
}

pub(super) struct DownloadPermit {
    admission: Arc<DownloadAdmission>,
    priority: Priority,
    bytes: u64,
}

impl Drop for DownloadPermit {
    fn drop(&mut self) {
        self.admission.release(self.priority, self.bytes);
    }
}

#[derive(Debug)]
pub(super) struct DownloadAdmission {
    caps: DownloadCaps,
    state: Mutex<BudgetState>,
}

impl DownloadAdmission {
    fn from_caps(caps: DownloadCaps) -> Arc<Self> {
        Arc::new(Self {
            caps,
            state: Mutex::new(BudgetState::default()),
        })
    }

    pub(super) fn new(limits: DownloadLimits) -> Arc<Self> {
        Self::from_caps(DownloadCaps {
            max_bytes: limits.max_inflight_bytes,
            normal_max_bytes: limits.normal_max_bytes(),
            max_requests: limits.max_inflight_requests,
            normal_max_requests: limits.normal_max_requests(),
        })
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
        ReplicaHeadroom {
            has_headroom: bytes <= self.caps.limit_bytes(priority)
                && state.has_headroom(priority, bytes, self.caps),
            waiting: state.queues[priority.index()].waiting(),
        }
    }

    #[cfg(test)]
    fn reserved_bytes(&self, priority: Priority) -> u64 {
        self.state.lock().reserved_bytes[priority.index()]
    }

    fn new_permit(self: &Arc<Self>, priority: Priority, bytes: u64) -> DownloadPermit {
        DownloadPermit {
            admission: Arc::clone(self),
            priority,
            bytes,
        }
    }

    fn release(&self, priority: Priority, bytes: u64) {
        let mut state = self.state.lock();
        state.release(priority, bytes);
        if state.has_waiters() {
            state.grant_waiters(self.caps, Instant::now());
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
            let idx = priority.index();
            let now = Instant::now();
            let waiters = &mut state.queues[idx];
            let latest_start = if let Some(expected) = expected {
                let standing = waiters.queue.formed_at.is_some_and(|formed_at| {
                    now.saturating_duration_since(formed_at) >= BURST_WINDOW
                });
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
            let (id, rx) = waiters.enqueue(bytes, now, expected.is_some());
            (id, rx, latest_start)
        };

        WaitGuard::new(self, priority, waiter_id, bytes, rx)
            .wait(latest_start)
            .await?;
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
    pub waiting: u32,
}

impl Default for ReplicaHeadroom {
    fn default() -> Self {
        Self {
            has_headroom: true,
            waiting: 0,
        }
    }
}

/// Per-replica concurrency and byte admission for a single registered backend.
#[derive(Debug)]
pub(super) struct ReplicaAdmission {
    limits: ReplicaLimits,
    caps: DownloadCaps,
    by_replica: DashMap<ReplicaName, Arc<DownloadAdmission>>,
}

impl ReplicaAdmission {
    pub(super) fn new(limits: ReplicaLimits) -> Arc<Self> {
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
            by_replica: DashMap::new(),
        })
    }

    fn budget(&self, replica: &ReplicaName) -> Arc<DownloadAdmission> {
        if let Some(budget) = self.by_replica.get(replica) {
            return Arc::clone(&budget);
        }
        Arc::clone(
            &self
                .by_replica
                .entry(replica.clone())
                .or_insert_with(|| DownloadAdmission::from_caps(self.caps)),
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
                waiting: 0,
            };
        }
        self.by_replica
            .get(replica)
            .map_or_else(ReplicaHeadroom::default, |budget| {
                budget.headroom(Priority::High, charge)
            })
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
pub(super) struct CopyPermit {
    _global: DownloadPermit,
    replica: Option<DownloadPermit>,
}

impl CopyPermit {
    pub(super) fn new(global: DownloadPermit, replica: Option<DownloadPermit>) -> Self {
        Self {
            _global: global,
            replica,
        }
    }

    pub(super) fn swap_replica(&mut self, replica: Option<DownloadPermit>) {
        self.replica = replica;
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
    /// Per-replica admission timed out; caller may fall back to an untried replica.
    ReplicaTimeout,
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
        let admission = ReplicaAdmission::new(ReplicaLimits {
            max_inflight_requests: Some(2),
            max_inflight_bytes: Some(100),
            per_request_overhead_bytes: 20,
        });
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
        let admission = ReplicaAdmission::new(ReplicaLimits {
            max_inflight_requests: Some(1),
            max_inflight_bytes: Some(16),
            per_request_overhead_bytes: 0,
        });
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
}
