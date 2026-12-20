use std::{
    collections::VecDeque,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout_at},
};

use super::{PAGE_SIZE, ServiceError};
use crate::types::{DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT, Priority, normal_priority_cap};

const MAX_WAITING_REQUESTS: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub struct ResponseLimits {
    /// Body bytes reserved by active HTTP responses, separate from the cache.
    pub max_inflight_bytes: u64,
    /// Maximum time a request waits for response memory before failing with HTTP 503.
    pub admission_timeout: Duration,
    /// Percentage of response memory reserved for [`Priority::High`] backends when both
    /// priority classes are registered (0–99).
    pub high_priority_reserve_percent: u8,
}

impl Default for ResponseLimits {
    fn default() -> Self {
        Self {
            max_inflight_bytes: 1024 * 1024 * 1024,
            admission_timeout: Duration::from_secs(1),
            high_priority_reserve_percent: DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT,
        }
    }
}

impl ResponseLimits {
    pub(crate) fn normal_max_bytes(self) -> u64 {
        normal_priority_cap(self.max_inflight_bytes, self.high_priority_reserve_percent)
    }

    pub(crate) fn validate(self) -> eyre::Result<()> {
        eyre::ensure!(
            self.max_inflight_bytes >= PAGE_SIZE,
            "response memory must hold at least one cache page ({PAGE_SIZE} bytes)"
        );
        eyre::ensure!(
            !self.admission_timeout.is_zero(),
            "response admission timeout must be positive"
        );
        eyre::ensure!(
            std::time::Instant::now()
                .checked_add(self.admission_timeout)
                .is_some(),
            "response admission timeout exceeds the clock's supported range"
        );
        eyre::ensure!(
            self.high_priority_reserve_percent < 100,
            "high_priority_reserve_percent must be between 0 and 99"
        );
        Ok(())
    }

    pub(crate) fn validate_effective(self) -> eyre::Result<()> {
        let normal_max = self.normal_max_bytes();
        eyre::ensure!(
            normal_max >= PAGE_SIZE,
            "normal-priority response memory ({normal_max} bytes, after {}% high-priority reserve) must hold at least one cache page ({PAGE_SIZE} bytes)",
            self.high_priority_reserve_percent,
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub(crate) struct ResponseMemoryUtilization {
    pub normal: f64,
    pub high: f64,
}

#[derive(Debug)]
struct WaiterEntry {
    id: u64,
    bytes: u64,
    notify: Arc<Notify>,
}

#[derive(Debug, Default)]
struct BudgetState {
    reserved_bytes: [u64; Priority::COUNT],
    waiting_bytes: [u64; Priority::COUNT],
    next_waiter_id: u64,
    waiters: [VecDeque<WaiterEntry>; Priority::COUNT],
}

impl BudgetState {
    fn total_reserved(&self) -> u64 {
        self.reserved_bytes[Priority::Normal.index()] + self.reserved_bytes[Priority::High.index()]
    }

    fn free_bytes(&self, priority: Priority, max_bytes: u64, normal_max_bytes: u64) -> u64 {
        let total_free = max_bytes.saturating_sub(self.total_reserved());
        match priority {
            Priority::High => total_free,
            Priority::Normal => normal_max_bytes
                .saturating_sub(self.reserved_bytes[Priority::Normal.index()])
                .min(total_free),
        }
    }

    fn try_reserve(
        &mut self,
        priority: Priority,
        bytes: u64,
        max_bytes: u64,
        normal_max_bytes: u64,
    ) -> bool {
        if priority == Priority::Normal && !self.waiters[Priority::High.index()].is_empty() {
            return false;
        }
        if bytes > self.free_bytes(priority, max_bytes, normal_max_bytes) {
            return false;
        }
        self.reserved_bytes[priority.index()] += bytes;
        true
    }

    fn remove_waiter(&mut self, priority: Priority, id: u64, bytes: u64) {
        let idx = priority.index();
        if let Some(position) = self.waiters[idx].iter().position(|entry| entry.id == id) {
            self.waiters[idx].remove(position);
            self.waiting_bytes[idx] = self.waiting_bytes[idx].saturating_sub(bytes);
        }
    }

    fn collect_wakeups(
        &self,
        max_bytes: u64,
        normal_max_bytes: u64,
        exclude: Option<(Priority, u64)>,
    ) -> Vec<Arc<Notify>> {
        let high_waiters = &self.waiters[Priority::High.index()];
        let normal_waiters = &self.waiters[Priority::Normal.index()];
        if high_waiters.is_empty() && normal_waiters.is_empty() {
            return Vec::new();
        }
        let mut total_free = max_bytes.saturating_sub(self.total_reserved());
        if total_free == 0 {
            return Vec::new();
        }
        let mut wakeups = Vec::new();
        if !high_waiters.is_empty() {
            for waiter in high_waiters {
                if exclude == Some((Priority::High, waiter.id)) {
                    continue;
                }
                if waiter.bytes <= total_free {
                    total_free -= waiter.bytes;
                    wakeups.push(Arc::clone(&waiter.notify));
                    if total_free == 0 {
                        break;
                    }
                }
            }
            return wakeups;
        }
        let mut normal_free = normal_max_bytes
            .saturating_sub(self.reserved_bytes[Priority::Normal.index()])
            .min(total_free);
        if normal_free > 0 {
            for waiter in normal_waiters {
                if exclude == Some((Priority::Normal, waiter.id)) {
                    continue;
                }
                if waiter.bytes <= normal_free {
                    normal_free -= waiter.bytes;
                    wakeups.push(Arc::clone(&waiter.notify));
                    if normal_free == 0 {
                        break;
                    }
                }
            }
        }
        wakeups
    }
}

fn wake_all(wakeups: Vec<Arc<Notify>>) {
    for notify in wakeups {
        notify.notify_one();
    }
}

struct BudgetWaitGuard<'a> {
    id: u64,
    priority: Priority,
    bytes: u64,
    admission: &'a ResponseAdmission,
    active: bool,
}

impl Drop for BudgetWaitGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let wakeups = {
            let mut state = self.admission.state.lock();
            state.remove_waiter(self.priority, self.id, self.bytes);
            let idx = self.priority.index();
            self.admission.waiting_count[idx].store(state.waiters[idx].len(), Ordering::Release);
            state.collect_wakeups(
                self.admission.max_bytes,
                self.admission.normal_max_bytes,
                None,
            )
        };
        wake_all(wakeups);
    }
}

#[derive(Debug)]
pub(crate) struct ResponseAdmission {
    max_bytes: u64,
    normal_max_bytes: u64,
    admission_timeout: Duration,
    reserved_bytes: [AtomicU64; Priority::COUNT],
    waiting_count: [AtomicUsize; Priority::COUNT],
    state: Mutex<BudgetState>,
}

impl ResponseAdmission {
    pub(crate) fn new(limits: ResponseLimits) -> Arc<Self> {
        Arc::new(Self {
            max_bytes: limits.max_inflight_bytes,
            normal_max_bytes: limits.normal_max_bytes(),
            admission_timeout: limits.admission_timeout,
            reserved_bytes: [AtomicU64::new(0), AtomicU64::new(0)],
            waiting_count: [AtomicUsize::new(0), AtomicUsize::new(0)],
            state: Mutex::new(BudgetState::default()),
        })
    }

    pub(crate) fn limit_bytes(&self, priority: Priority) -> u64 {
        match priority {
            Priority::Normal => self.normal_max_bytes,
            Priority::High => self.max_bytes,
        }
    }

    pub(crate) fn reserved_bytes(&self, priority: Priority) -> u64 {
        self.reserved_bytes[priority.index()].load(Ordering::Relaxed)
    }

    pub(crate) fn waiting(&self, priority: Priority) -> usize {
        self.waiting_count[priority.index()].load(Ordering::Acquire)
    }

    pub(crate) fn memory_stats(&self) -> [(Priority, u64, u64, usize); Priority::COUNT] {
        Priority::ALL.map(|priority| {
            (
                priority,
                self.reserved_bytes(priority),
                self.limit_bytes(priority),
                self.waiting(priority),
            )
        })
    }

    pub(crate) fn utilization(&self) -> ResponseMemoryUtilization {
        let (normal_reserved, high_reserved, high_waiting) = {
            let state = self.state.lock();
            (
                state.reserved_bytes[Priority::Normal.index()],
                state.reserved_bytes[Priority::High.index()],
                !state.waiters[Priority::High.index()].is_empty(),
            )
        };
        let total_reserved = normal_reserved + high_reserved;
        let total_available = self.max_bytes.saturating_sub(total_reserved);
        let normal_available = self
            .normal_max_bytes
            .saturating_sub(normal_reserved)
            .min(total_available);
        let normal = if high_waiting || self.normal_max_bytes == 0 {
            1.0
        } else {
            (self.normal_max_bytes.saturating_sub(normal_available) as f64
                / self.normal_max_bytes as f64)
                .clamp(0.0, 1.0)
        };
        let high = if self.max_bytes == 0 {
            1.0
        } else {
            (total_reserved as f64 / self.max_bytes as f64).clamp(0.0, 1.0)
        };
        ResponseMemoryUtilization { normal, high }
    }

    pub(crate) fn is_saturated(&self, priority: Priority, bytes: u64) -> bool {
        if priority == Priority::Normal && self.waiting(Priority::High) > 0 {
            return true;
        }
        let normal = self.reserved_bytes[Priority::Normal.index()].load(Ordering::Acquire);
        let high = self.reserved_bytes[Priority::High.index()].load(Ordering::Acquire);
        let total_free = self.max_bytes.saturating_sub(normal.saturating_add(high));
        let available = match priority {
            Priority::High => total_free,
            Priority::Normal => self.normal_max_bytes.saturating_sub(normal).min(total_free),
        };
        available < bytes
    }

    fn new_permit(self: &Arc<Self>, priority: Priority, bytes: u64) -> ResponsePermit {
        ResponsePermit {
            admission: Arc::clone(self),
            priority,
            bytes,
        }
    }

    fn release_bytes(&self, priority: Priority, bytes: u64) {
        let wakeups = {
            let mut state = self.state.lock();
            let idx = priority.index();
            state.reserved_bytes[idx] -= bytes;
            self.reserved_bytes[idx].store(state.reserved_bytes[idx], Ordering::Release);
            state.collect_wakeups(self.max_bytes, self.normal_max_bytes, None)
        };
        wake_all(wakeups);
    }

    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
    ) -> Option<ResponsePermit> {
        if bytes > self.limit_bytes(priority) {
            return None;
        }
        let mut state = self.state.lock();
        if !state.try_reserve(priority, bytes, self.max_bytes, self.normal_max_bytes) {
            return None;
        }
        let idx = priority.index();
        self.reserved_bytes[idx].store(state.reserved_bytes[idx], Ordering::Release);
        drop(state);
        Some(self.new_permit(priority, bytes))
    }

    pub(crate) fn deadline(&self) -> Result<Instant, ServiceError> {
        Instant::now()
            .checked_add(self.admission_timeout)
            .ok_or(ServiceError::ResponseOverloaded)
    }

    pub(crate) async fn acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
    ) -> Result<ResponsePermit, ServiceError> {
        self.acquire_until(priority, bytes, self.deadline()?).await
    }

    pub(crate) async fn acquire_until(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        deadline: Instant,
    ) -> Result<ResponsePermit, ServiceError> {
        let limit_bytes = self.limit_bytes(priority);
        if bytes > limit_bytes {
            return Err(ServiceError::ResponseOverloaded);
        }
        let idx = priority.index();
        let (waiter_id, notify) = {
            let mut state = self.state.lock();
            if state.try_reserve(priority, bytes, self.max_bytes, self.normal_max_bytes) {
                self.reserved_bytes[idx].store(state.reserved_bytes[idx], Ordering::Release);
                return Ok(self.new_permit(priority, bytes));
            }
            if Instant::now() >= deadline
                || state.waiters[idx].len() >= MAX_WAITING_REQUESTS
                || state.waiting_bytes[idx].saturating_add(bytes) > limit_bytes
            {
                return Err(ServiceError::ResponseOverloaded);
            }
            let id = state.next_waiter_id;
            state.next_waiter_id += 1;
            let notify = Arc::new(Notify::new());
            state.waiting_bytes[idx] = state.waiting_bytes[idx].saturating_add(bytes);
            state.waiters[idx].push_back(WaiterEntry {
                id,
                bytes,
                notify: Arc::clone(&notify),
            });
            self.waiting_count[idx].store(state.waiters[idx].len(), Ordering::Release);
            (id, notify)
        };
        super::metrics::response_memory_wait(priority);

        let mut guard = BudgetWaitGuard {
            id: waiter_id,
            priority,
            bytes,
            admission: self,
            active: true,
        };

        loop {
            timeout_at(deadline, notify.notified())
                .await
                .map_err(|_| ServiceError::ResponseOverloaded)?;

            let wakeups = {
                let mut state = self.state.lock();
                if state.try_reserve(priority, bytes, self.max_bytes, self.normal_max_bytes) {
                    state.remove_waiter(priority, waiter_id, bytes);
                    self.reserved_bytes[idx].store(state.reserved_bytes[idx], Ordering::Release);
                    self.waiting_count[idx].store(state.waiters[idx].len(), Ordering::Release);
                    guard.active = false;
                    let wakeups = if priority == Priority::High
                        && state.waiters[Priority::High.index()].is_empty()
                    {
                        state.collect_wakeups(self.max_bytes, self.normal_max_bytes, None)
                    } else {
                        Vec::new()
                    };
                    drop(state);
                    wake_all(wakeups);
                    return Ok(self.new_permit(priority, bytes));
                }
                state.collect_wakeups(
                    self.max_bytes,
                    self.normal_max_bytes,
                    Some((priority, waiter_id)),
                )
            };
            wake_all(wakeups);
        }
    }

    pub(crate) async fn acquire_stream_budget(
        self: &Arc<Self>,
        priority: Priority,
        page_bytes: u64,
    ) -> Result<Arc<StreamBudget>, ServiceError> {
        let permit = self.acquire(priority, page_bytes).await?;
        Ok(Arc::new(StreamBudget {
            admission: Arc::clone(self),
            priority,
            _global_permit: permit,
            local_slot: Arc::new(Semaphore::new(1)),
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ResponsePermit {
    admission: Arc<ResponseAdmission>,
    priority: Priority,
    bytes: u64,
}

impl ResponsePermit {
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.bytes
    }

    fn take_excess(&mut self, target_bytes: u64) -> u64 {
        if target_bytes >= self.bytes {
            return 0;
        }
        let released = self.bytes - target_bytes;
        self.bytes = target_bytes;
        released
    }

    pub(crate) fn shrink_to(&mut self, target_bytes: u64) {
        let released = self.take_excess(target_bytes);
        if released > 0 {
            self.admission.release_bytes(self.priority, released);
        }
    }

    pub(crate) fn wrap_bytes<D>(self, data: D) -> Bytes
    where
        D: AsRef<[u8]> + Send + 'static,
    {
        wrap_guarded(data, self)
    }
}

impl Drop for ResponsePermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.admission.release_bytes(self.priority, self.bytes);
        }
    }
}

pub(crate) type ResponseLease = Arc<ResponsePermit>;

pub(crate) fn wrap_shared_bytes(lease: ResponseLease, data: Bytes) -> Bytes {
    wrap_guarded(data, lease)
}

#[derive(Debug)]
pub(crate) struct StreamSlotGuard {
    // Dropped before `_budget` so the next page wakes before the global reservation releases.
    _slot: OwnedSemaphorePermit,
    _budget: Arc<StreamBudget>,
}

#[derive(Debug)]
pub(crate) enum StreamChunkPermit {
    /// Covered by this multi-page stream's dedicated page-sized reservation.
    StreamSlot(StreamSlotGuard),
    /// Extra global reservation acquired non-blockingly for cross-page pipelining.
    Global(ResponsePermit),
}

#[derive(Debug)]
pub(crate) struct StreamBudget {
    admission: Arc<ResponseAdmission>,
    priority: Priority,
    _global_permit: ResponsePermit,
    local_slot: Arc<Semaphore>,
}

impl StreamBudget {
    pub(crate) async fn acquire_chunk(self: &Arc<Self>, prefetch_bytes: u64) -> StreamChunkPermit {
        if let Ok(slot) = Arc::clone(&self.local_slot).try_acquire_owned() {
            return StreamChunkPermit::StreamSlot(StreamSlotGuard {
                _slot: slot,
                _budget: Arc::clone(self),
            });
        }
        if self.admission.waiting(self.priority) == 0
            && let Some(permit) = self.admission.try_acquire(self.priority, prefetch_bytes)
        {
            return StreamChunkPermit::Global(permit);
        }
        let slot = Arc::clone(&self.local_slot)
            .acquire_owned()
            .await
            .expect("stream slot semaphore is never closed");
        StreamChunkPermit::StreamSlot(StreamSlotGuard {
            _slot: slot,
            _budget: Arc::clone(self),
        })
    }
}

struct GuardedBytes<D, G> {
    data: D,
    _guard: G,
}

impl<D: AsRef<[u8]>, G> AsRef<[u8]> for GuardedBytes<D, G> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

pub(crate) fn wrap_guarded<D, G>(data: D, guard: G) -> Bytes
where
    D: AsRef<[u8]> + Send + 'static,
    G: Send + 'static,
{
    if data.as_ref().is_empty() {
        return Bytes::new();
    }
    Bytes::from_owner(GuardedBytes {
        data,
        _guard: guard,
    })
}

#[derive(Debug, Default)]
struct SharedLeaseState {
    lease: Weak<ResponsePermit>,
    waiters: Option<Arc<Notify>>,
}

#[derive(Debug, Default)]
pub(crate) struct SharedLeaseSlot(Mutex<SharedLeaseState>);

impl SharedLeaseSlot {
    pub(crate) fn existing(&self) -> Option<ResponseLease> {
        self.0.lock().lease.upgrade()
    }

    pub(crate) fn waiter_notify(&self) -> Arc<Notify> {
        let mut state = self.0.lock();
        Arc::clone(state.waiters.get_or_insert_with(|| Arc::new(Notify::new())))
    }

    /// Returns an existing lease or atomically acquires and attaches a new one under the slot lock.
    pub(crate) fn get_or_try_acquire(
        &self,
        admission: &Arc<ResponseAdmission>,
        priority: Priority,
        backing_bytes: usize,
    ) -> Option<ResponseLease> {
        let mut state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            return Some(existing);
        }
        let permit = admission.try_acquire(priority, backing_bytes as u64)?;
        let lease = Arc::new(permit);
        state.lease = Arc::downgrade(&lease);
        let waiters = state.waiters.clone();
        drop(state);
        if let Some(waiters) = waiters {
            waiters.notify_waiters();
        }
        Some(lease)
    }

    /// Deduplicates response memory across concurrent readers sharing the same backing entry.
    pub(crate) fn attach(&self, mut permit: ResponsePermit, backing_bytes: usize) -> ResponseLease {
        debug_assert!(
            permit.reserved_bytes() >= backing_bytes as u64,
            "response permit ({}) smaller than backing entry ({backing_bytes})",
            permit.reserved_bytes()
        );
        let mut state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            drop(state);
            drop(permit);
            return existing;
        }
        let admission = Arc::clone(&permit.admission);
        let priority = permit.priority;
        let released = permit.take_excess(backing_bytes as u64);
        let lease = Arc::new(permit);
        state.lease = Arc::downgrade(&lease);
        let waiters = state.waiters.clone();
        drop(state);
        if released > 0 {
            admission.release_bytes(priority, released);
        }
        if let Some(waiters) = waiters {
            waiters.notify_waiters();
        }
        lease
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use tokio::time::{Instant, sleep};

    use super::{
        ResponseAdmission, ResponseLimits, SharedLeaseSlot, StreamChunkPermit, wrap_guarded,
        wrap_shared_bytes,
    };
    use crate::{service::ServiceError, types::Priority};

    fn admission(max_inflight_bytes: u64, admission_timeout: Duration) -> Arc<ResponseAdmission> {
        ResponseAdmission::new(ResponseLimits {
            max_inflight_bytes,
            admission_timeout,
            high_priority_reserve_percent: 0,
        })
    }

    fn reserved_admission(
        max_inflight_bytes: u64,
        reserve_percent: u8,
        admission_timeout: Duration,
    ) -> Arc<ResponseAdmission> {
        ResponseAdmission::new(ResponseLimits {
            max_inflight_bytes,
            admission_timeout,
            high_priority_reserve_percent: reserve_percent,
        })
    }

    #[tokio::test]
    async fn response_admission_bounds_bytes_and_releases_on_shrink_and_drop() {
        let admission = admission(16, Duration::from_secs(1));
        assert!(!admission.is_saturated(Priority::Normal, 16));
        let mut first = admission
            .try_acquire(Priority::Normal, 16)
            .expect("full budget available");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);
        assert!(admission.is_saturated(Priority::Normal, 1));
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());

        first.shrink_to(6);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 6);
        assert!(!admission.is_saturated(Priority::Normal, 10));
        assert!(admission.is_saturated(Priority::Normal, 11));

        let second = admission
            .try_acquire(Priority::Normal, 10)
            .expect("freed space available");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());

        drop(first);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 10);
        drop(second);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_times_out_when_budget_is_exhausted() {
        let admission = admission(8, Duration::from_millis(100));
        let held = admission
            .try_acquire(Priority::Normal, 8)
            .expect("initial permit");

        let started = Instant::now();
        let result = admission.acquire(Priority::Normal, 4).await;
        assert!(matches!(result, Err(ServiceError::ResponseOverloaded)));
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(admission.waiting(Priority::Normal), 0);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);

        drop(held);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_sheds_immediately_when_waiting_bytes_exceed_budget() {
        let admission = &admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(Priority::Normal, 16).expect("held");

        let mut w1 = Box::pin(admission.acquire(Priority::Normal, 8));
        let mut w2 = Box::pin(admission.acquire(Priority::Normal, 8));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());
        assert_eq!(admission.waiting(Priority::Normal), 2);
        assert!(admission.is_saturated(Priority::Normal, 1));

        let started = Instant::now();
        let rejected = admission.acquire(Priority::Normal, 1).await;
        assert!(matches!(rejected, Err(ServiceError::ResponseOverloaded)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(admission.waiting(Priority::Normal), 2);

        drop(w2);
        assert_eq!(admission.waiting(Priority::Normal), 1);
        let (r1, r3, ()) = tokio::join!(w1, admission.acquire(Priority::Normal, 8), async move {
            sleep(Duration::from_millis(50)).await;
            drop(held);
        });
        drop(r1.expect("first waiter admitted"));
        drop(r3.expect("replacement waiter admitted"));
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
        assert_eq!(admission.waiting(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stream_budget_reuses_local_slot_without_global_wait() {
        let admission = &admission(16, Duration::from_millis(50));
        let budget = admission
            .acquire_stream_budget(Priority::Normal, 16)
            .await
            .expect("stream budget");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);

        let chunk0 = match budget.acquire_chunk(16).await {
            StreamChunkPermit::StreamSlot(slot) => {
                wrap_guarded(Bytes::from_static(b"chunk0"), slot)
            }
            StreamChunkPermit::Global(_) => panic!("expected local slot for first chunk"),
        };

        let (chunk1, ()) = tokio::join!(budget.acquire_chunk(16), async move {
            sleep(Duration::from_millis(200)).await;
            assert_eq!(admission.waiting(Priority::Normal), 0);
            drop(chunk0);
        });
        assert!(matches!(chunk1, StreamChunkPermit::StreamSlot(_)));
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);

        drop(chunk1);
        drop(budget);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test]
    async fn guarded_bytes_and_shared_slot_track_clones_and_slices() {
        let admission = admission(16, Duration::from_secs(1));
        let slot = SharedLeaseSlot::default();
        let data = Bytes::from(vec![7u8; 8]);

        let lease1 = slot
            .get_or_try_acquire(&admission, Priority::Normal, data.len())
            .expect("initial lease");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);

        let lease2 = slot
            .get_or_try_acquire(&admission, Priority::Normal, data.len())
            .expect("shared lease");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);

        let p3 = admission.try_acquire(Priority::Normal, 8).expect("p3");
        let lease3 = slot.attach(p3, data.len());
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);

        let wrapped1 = wrap_shared_bytes(lease1, data.clone());
        let wrapped2 = wrap_shared_bytes(lease2, data.slice(0..4));
        let wrapped3 = wrap_shared_bytes(lease3, data.slice(4..8));
        let slice = wrapped1.slice(2..6);

        drop(wrapped1);
        drop(wrapped2);
        drop(wrapped3);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);
        assert!(slot.existing().is_some());

        drop(slice);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
        assert!(slot.existing().is_none());

        let private = admission.try_acquire(Priority::Normal, 4).expect("private");
        let owned = private.wrap_bytes(vec![1u8; 4]);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 4);
        drop(owned);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_cancelling_waiter_frees_queue_slot() {
        let admission = admission(8, Duration::from_secs(1));
        let held = admission
            .try_acquire(Priority::Normal, 8)
            .expect("initial permit");

        let mut waiter = Box::pin(admission.acquire(Priority::Normal, 8));
        assert!(
            futures::poll!(waiter.as_mut()).is_pending(),
            "waiter should block while budget is full"
        );
        assert_eq!(admission.waiting(Priority::Normal), 1);
        assert!(admission.is_saturated(Priority::Normal, 1));

        drop(waiter);
        assert_eq!(admission.waiting(Priority::Normal), 0);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 8);

        drop(held);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn small_reads_bypass_queued_large_waiter_when_bytes_fit() {
        let admission = admission(16, Duration::from_millis(200));
        let held = admission
            .try_acquire(Priority::Normal, 10)
            .expect("initial permit");

        let mut large_waiter = Box::pin(admission.acquire(Priority::Normal, 16));
        assert!(futures::poll!(large_waiter.as_mut()).is_pending());
        assert_eq!(admission.waiting(Priority::Normal), 1);
        assert!(admission.is_saturated(Priority::Normal, 16));
        assert!(!admission.is_saturated(Priority::Normal, 6));

        let small = admission
            .try_acquire(Priority::Normal, 4)
            .expect("small read fits");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 14);
        assert!(!admission.is_saturated(Priority::Normal, 2));
        assert!(admission.is_saturated(Priority::Normal, 3));

        drop(small);
        drop(held);
        let large_permit = large_waiter.await.expect("large waiter admitted");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);
        assert_eq!(admission.waiting(Priority::Normal), 0);

        drop(large_permit);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_woken_waiter_or_partial_steal_wakes_next_fitting_waiter() {
        let admission = admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(Priority::Normal, 16).expect("held");

        let mut w1 = Box::pin(admission.acquire(Priority::Normal, 8));
        let mut w2 = Box::pin(admission.acquire(Priority::Normal, 8));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());
        let mut held = held;
        held.shrink_to(8);
        drop(w1);
        let p2 = w2.await.expect("second waiter promoted on cancellation");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 16);
        drop(p2);
        drop(held);

        let mut full = admission.try_acquire(Priority::Normal, 16).expect("full");
        let mut w_large = Box::pin(admission.acquire(Priority::Normal, 8));
        let mut w_small = Box::pin(admission.acquire(Priority::Normal, 4));
        assert!(futures::poll!(w_large.as_mut()).is_pending());
        assert!(futures::poll!(w_small.as_mut()).is_pending());
        full.shrink_to(8);
        let stolen = admission
            .try_acquire(Priority::Normal, 2)
            .expect("steal 2 B");
        assert!(futures::poll!(w_large.as_mut()).is_pending());
        let p_small = w_small
            .await
            .expect("small waiter woken after partial steal");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 14);

        drop(p_small);
        drop(stolen);
        drop(full);
        let p_large = w_large.await.expect("large waiter admitted once full");
        drop(p_large);
        assert_eq!(admission.reserved_bytes(Priority::Normal), 0);
        assert_eq!(admission.waiting(Priority::Normal), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn high_priority_headroom_burst_wake_order_and_independent_wait_caps() {
        let admission = reserved_admission(1024, 25, Duration::from_millis(200));
        assert_eq!(
            (
                admission.limit_bytes(Priority::Normal),
                admission.limit_bytes(Priority::High)
            ),
            (768, 1024)
        );

        let mut n_cap = admission.try_acquire(Priority::Normal, 768).unwrap();
        assert!(admission.is_saturated(Priority::Normal, 1));
        assert!(!admission.is_saturated(Priority::High, 256));
        assert!(admission.try_acquire(Priority::Normal, 1).is_none());

        let mut n_wait1 = Box::pin(admission.acquire(Priority::Normal, 512));
        let mut n_wait2 = Box::pin(admission.acquire(Priority::Normal, 256));
        assert!(futures::poll!(n_wait1.as_mut()).is_pending());
        assert!(futures::poll!(n_wait2.as_mut()).is_pending());
        let started = Instant::now();
        assert!(matches!(
            admission.acquire(Priority::Normal, 1).await,
            Err(ServiceError::ResponseOverloaded)
        ));
        assert_eq!(started.elapsed(), Duration::ZERO);

        let h_floor = admission.try_acquire(Priority::High, 256).unwrap();
        assert!(admission.is_saturated(Priority::High, 1));
        // Queue 512 B on High while Normal already queues 768 B (768 + 512 > 1024) to verify
        // per-priority wait caps are independent.
        let mut h_wait1 = Box::pin(admission.acquire(Priority::High, 256));
        let mut h_wait2 = Box::pin(admission.acquire(Priority::High, 256));
        assert!(futures::poll!(h_wait1.as_mut()).is_pending());
        assert!(futures::poll!(h_wait2.as_mut()).is_pending());

        // Freeing 256 B fits both earlier n_wait2 and h_wait1; High must win.
        n_cap.shrink_to(512);
        let h_woken = h_wait1.await.expect("high wakes first");
        assert!(futures::poll!(n_wait1.as_mut()).is_pending());
        assert!(futures::poll!(n_wait2.as_mut()).is_pending());

        drop((n_cap, n_wait1, n_wait2, h_floor, h_woken, h_wait2));
        let h_burst = admission.try_acquire(Priority::High, 1024).unwrap();
        assert!(admission.is_saturated(Priority::Normal, 1));
        drop(h_burst);
    }

    #[tokio::test(start_paused = true)]
    async fn stream_budget_prefetch_respects_priority_queues() {
        let admission = reserved_admission(1024, 25, Duration::from_millis(200));
        let budget = admission
            .acquire_stream_budget(Priority::Normal, 256)
            .await
            .unwrap();
        let mut h_hold = admission.try_acquire(Priority::High, 768).unwrap();
        let mut h_wait = Box::pin(admission.acquire(Priority::High, 128));
        assert!(futures::poll!(h_wait.as_mut()).is_pending());

        let first = budget.acquire_chunk(256).await;
        assert!(matches!(first, StreamChunkPermit::StreamSlot(_)));
        h_hold.shrink_to(512);
        let mut second = Box::pin(budget.acquire_chunk(256));
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop((first, h_wait.await.unwrap(), h_hold));
        assert!(matches!(second.await, StreamChunkPermit::StreamSlot(_)));
        drop(budget);

        // High stream prefetches while Normal waits, but yields when another High request waits.
        let n_cap = admission.try_acquire(Priority::Normal, 768).unwrap();
        let mut n_wait = Box::pin(admission.acquire(Priority::Normal, 128));
        assert!(futures::poll!(n_wait.as_mut()).is_pending());
        let h_budget = admission
            .acquire_stream_budget(Priority::High, 128)
            .await
            .unwrap();
        let h_first = h_budget.acquire_chunk(128).await;
        assert!(matches!(h_first, StreamChunkPermit::StreamSlot(_)));
        let h_prefetch = h_budget.acquire_chunk(128).await;
        assert!(matches!(h_prefetch, StreamChunkPermit::Global(_)));

        let mut h_wait2 = Box::pin(admission.acquire(Priority::High, 256));
        assert!(futures::poll!(h_wait2.as_mut()).is_pending());
        drop(h_prefetch);
        let mut h_blocked = Box::pin(h_budget.acquire_chunk(128));
        assert!(futures::poll!(h_blocked.as_mut()).is_pending());
        drop((h_first, h_wait2));
        assert!(matches!(h_blocked.await, StreamChunkPermit::StreamSlot(_)));
        drop((h_budget, n_wait, n_cap));
    }

    #[tokio::test(start_paused = true)]
    async fn utilization_ratios_reflect_headroom_and_unreserved_modes() {
        let check = |adm: &Arc<ResponseAdmission>, n: u64, h: u64, exp_n: f64, exp_h: f64| {
            let _pn = (n > 0).then(|| adm.try_acquire(Priority::Normal, n).unwrap());
            let _ph = (h > 0).then(|| adm.try_acquire(Priority::High, h).unwrap());
            let util = adm.utilization();
            assert!((util.normal - exp_n).abs() < 1e-9, "({n},{h}): {util:?}");
            assert!((util.high - exp_h).abs() < 1e-9, "({n},{h}): {util:?}");
        };
        let reserved = reserved_admission(1024, 25, Duration::from_secs(1));
        for (n, h, exp_n, exp_h) in [
            (0, 0, 0.0, 0.0),
            (768, 0, 1.0, 0.75),
            (768, 128, 1.0, 0.875),
            (768, 256, 1.0, 1.0),
            (0, 256, 0.0, 0.25),
            (0, 512, 256.0 / 768.0, 0.5),
            (0, 768, 512.0 / 768.0, 0.75),
            (600, 400, 744.0 / 768.0, 1000.0 / 1024.0),
            (0, 1024, 1.0, 1.0),
        ] {
            check(&reserved, n, h, exp_n, exp_h);
        }
        check(&admission(1024, Duration::from_secs(1)), 512, 0, 0.5, 0.5);

        // A queued High waiter forces Normal utilization to 1.0 to match is_saturated(Normal).
        let held = reserved.try_acquire(Priority::Normal, 512).unwrap();
        let mut high_wait = Box::pin(reserved.acquire(Priority::High, 600));
        assert!(futures::poll!(high_wait.as_mut()).is_pending());
        let util = reserved.utilization();
        assert!((util.normal - 1.0).abs() < 1e-9);
        assert!((util.high - 0.5).abs() < 1e-9);
        drop((high_wait, held));
    }

    #[tokio::test(start_paused = true)]
    async fn normal_yields_while_high_waits_and_wakes_once_high_drains_or_cancels() {
        let admission = reserved_admission(1024, 25, Duration::from_millis(200));

        let held = admission.try_acquire(Priority::Normal, 512).unwrap();
        let mut high_wait = Box::pin(admission.acquire(Priority::High, 600));
        assert!(futures::poll!(high_wait.as_mut()).is_pending());
        assert!(admission.is_saturated(Priority::Normal, 1));
        assert!(admission.try_acquire(Priority::Normal, 128).is_none());
        let mut normal_wait = Box::pin(admission.acquire(Priority::Normal, 256));
        assert!(futures::poll!(normal_wait.as_mut()).is_pending());

        drop(held);
        let p_high = high_wait.await.expect("high acquires first");
        let p_normal = normal_wait.await.expect("normal wakes once high drains");
        assert_eq!(
            (
                admission.reserved_bytes(Priority::High),
                admission.reserved_bytes(Priority::Normal)
            ),
            (600, 256)
        );
        drop((p_high, p_normal));

        let held = admission.try_acquire(Priority::Normal, 512).unwrap();
        let mut high_wait = Box::pin(admission.acquire(Priority::High, 600));
        let mut normal_wait = Box::pin(admission.acquire(Priority::Normal, 256));
        assert!(futures::poll!(high_wait.as_mut()).is_pending());
        assert!(futures::poll!(normal_wait.as_mut()).is_pending());
        drop(high_wait);
        let p_normal = normal_wait.await.expect("normal wakes on high cancel");
        assert_eq!(admission.reserved_bytes(Priority::Normal), 768);
        drop((held, p_normal));
    }
}
