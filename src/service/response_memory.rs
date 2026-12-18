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

const MAX_WAITING_REQUESTS: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub struct ResponseLimits {
    /// Body bytes reserved by active HTTP responses, separate from the cache.
    pub max_inflight_bytes: u64,
    /// Maximum time a request waits for response memory before failing with HTTP 503.
    pub admission_timeout: Duration,
}

impl Default for ResponseLimits {
    fn default() -> Self {
        Self {
            max_inflight_bytes: 1024 * 1024 * 1024,
            admission_timeout: Duration::from_secs(5),
        }
    }
}

impl ResponseLimits {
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
        Ok(())
    }
}

#[derive(Debug)]
struct WaiterEntry {
    id: u64,
    bytes: u64,
    notify: Arc<Notify>,
}

#[derive(Debug, Default)]
struct BudgetState {
    reserved_bytes: u64,
    waiting_bytes: u64,
    follower_waiters: usize,
    next_waiter_id: u64,
    waiters: VecDeque<WaiterEntry>,
}

impl BudgetState {
    fn total_waiting(&self) -> usize {
        self.waiters.len() + self.follower_waiters
    }

    fn free_bytes(&self, max_bytes: u64) -> u64 {
        max_bytes.saturating_sub(self.reserved_bytes)
    }

    fn try_reserve(&mut self, bytes: u64, max_bytes: u64) -> bool {
        if bytes > self.free_bytes(max_bytes) {
            return false;
        }
        self.reserved_bytes += bytes;
        true
    }

    fn remove_waiter(&mut self, id: u64, bytes: u64) {
        if let Some(position) = self.waiters.iter().position(|entry| entry.id == id) {
            self.waiters.remove(position);
            self.waiting_bytes = self.waiting_bytes.saturating_sub(bytes);
        }
    }

    fn collect_wakeups(&self, max_bytes: u64, exclude_id: Option<u64>) -> Vec<Arc<Notify>> {
        if self.waiters.is_empty() {
            return Vec::new();
        }
        let mut remaining = self.free_bytes(max_bytes);
        let mut wakeups = Vec::new();
        for waiter in &self.waiters {
            if Some(waiter.id) == exclude_id {
                continue;
            }
            if waiter.bytes <= remaining {
                remaining -= waiter.bytes;
                wakeups.push(Arc::clone(&waiter.notify));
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
            state.remove_waiter(self.id, self.bytes);
            self.admission
                .waiting_count
                .store(state.total_waiting(), Ordering::Release);
            state.collect_wakeups(self.admission.max_bytes, None)
        };
        wake_all(wakeups);
    }
}

pub(crate) struct FollowerWaitGuard<'a> {
    admission: &'a ResponseAdmission,
}

impl Drop for FollowerWaitGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock();
        state.follower_waiters -= 1;
        self.admission
            .waiting_count
            .store(state.total_waiting(), Ordering::Release);
    }
}

#[derive(Debug)]
pub(crate) struct ResponseAdmission {
    max_bytes: u64,
    admission_timeout: Duration,
    reserved_bytes: AtomicU64,
    waiting_count: AtomicUsize,
    state: Mutex<BudgetState>,
}

impl ResponseAdmission {
    pub(crate) fn new(limits: ResponseLimits) -> Arc<Self> {
        Arc::new(Self {
            max_bytes: limits.max_inflight_bytes,
            admission_timeout: limits.admission_timeout,
            reserved_bytes: AtomicU64::new(0),
            waiting_count: AtomicUsize::new(0),
            state: Mutex::new(BudgetState::default()),
        })
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub(crate) fn waiting(&self) -> usize {
        self.waiting_count.load(Ordering::Acquire)
    }

    pub(crate) fn is_saturated(&self, bytes: u64) -> bool {
        self.max_bytes
            .saturating_sub(self.reserved_bytes.load(Ordering::Acquire))
            < bytes
    }

    fn new_permit(self: &Arc<Self>, bytes: u64) -> ResponsePermit {
        ResponsePermit {
            admission: Arc::clone(self),
            bytes,
        }
    }

    fn release_bytes(&self, bytes: u64) {
        let wakeups = {
            let mut state = self.state.lock();
            state.reserved_bytes -= bytes;
            self.reserved_bytes
                .store(state.reserved_bytes, Ordering::Release);
            state.collect_wakeups(self.max_bytes, None)
        };
        wake_all(wakeups);
    }

    pub(crate) fn try_acquire(self: &Arc<Self>, bytes: u64) -> Option<ResponsePermit> {
        if bytes > self.max_bytes {
            return None;
        }
        let mut state = self.state.lock();
        if !state.try_reserve(bytes, self.max_bytes) {
            return None;
        }
        self.reserved_bytes
            .store(state.reserved_bytes, Ordering::Release);
        drop(state);
        Some(self.new_permit(bytes))
    }

    pub(crate) fn enter_follower_wait(&self) -> Result<FollowerWaitGuard<'_>, ServiceError> {
        let mut state = self.state.lock();
        if state.total_waiting() >= MAX_WAITING_REQUESTS {
            return Err(ServiceError::ResponseOverloaded);
        }
        state.follower_waiters += 1;
        self.waiting_count
            .store(state.total_waiting(), Ordering::Release);
        drop(state);
        super::metrics::response_memory_wait();
        Ok(FollowerWaitGuard { admission: self })
    }

    pub(crate) fn deadline(&self) -> Result<Instant, ServiceError> {
        Instant::now()
            .checked_add(self.admission_timeout)
            .ok_or(ServiceError::ResponseOverloaded)
    }

    pub(crate) async fn acquire(
        self: &Arc<Self>,
        bytes: u64,
    ) -> Result<ResponsePermit, ServiceError> {
        self.acquire_until(bytes, self.deadline()?).await
    }

    pub(crate) async fn acquire_until(
        self: &Arc<Self>,
        bytes: u64,
        deadline: Instant,
    ) -> Result<ResponsePermit, ServiceError> {
        if bytes > self.max_bytes {
            return Err(ServiceError::ResponseOverloaded);
        }
        let (waiter_id, notify) = {
            let mut state = self.state.lock();
            if state.try_reserve(bytes, self.max_bytes) {
                self.reserved_bytes
                    .store(state.reserved_bytes, Ordering::Release);
                return Ok(self.new_permit(bytes));
            }
            if Instant::now() >= deadline
                || state.total_waiting() >= MAX_WAITING_REQUESTS
                || state.waiting_bytes.saturating_add(bytes) > self.max_bytes
            {
                return Err(ServiceError::ResponseOverloaded);
            }
            let id = state.next_waiter_id;
            state.next_waiter_id += 1;
            let notify = Arc::new(Notify::new());
            state.waiting_bytes = state.waiting_bytes.saturating_add(bytes);
            state.waiters.push_back(WaiterEntry {
                id,
                bytes,
                notify: Arc::clone(&notify),
            });
            self.waiting_count
                .store(state.total_waiting(), Ordering::Release);
            (id, notify)
        };
        super::metrics::response_memory_wait();

        let mut guard = BudgetWaitGuard {
            id: waiter_id,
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
                if state.try_reserve(bytes, self.max_bytes) {
                    state.remove_waiter(waiter_id, bytes);
                    self.reserved_bytes
                        .store(state.reserved_bytes, Ordering::Release);
                    self.waiting_count
                        .store(state.total_waiting(), Ordering::Release);
                    guard.active = false;
                    return Ok(self.new_permit(bytes));
                }
                state.collect_wakeups(self.max_bytes, Some(waiter_id))
            };
            wake_all(wakeups);
        }
    }

    pub(crate) async fn acquire_stream_budget(
        self: &Arc<Self>,
        page_bytes: u64,
    ) -> Result<Arc<StreamBudget>, ServiceError> {
        let permit = self.acquire(page_bytes).await?;
        Ok(Arc::new(StreamBudget {
            admission: Arc::clone(self),
            _global_permit: permit,
            local_slot: Arc::new(Semaphore::new(1)),
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ResponsePermit {
    admission: Arc<ResponseAdmission>,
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
            self.admission.release_bytes(released);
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
            self.admission.release_bytes(self.bytes);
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
        if self.admission.waiting() == 0
            && let Some(permit) = self.admission.try_acquire(prefetch_bytes)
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
    leader_waiting: bool,
}

#[derive(Debug, Default)]
pub(crate) struct SharedLeaseSlot(Mutex<SharedLeaseState>);

#[derive(Debug)]
pub(crate) struct SlotLeaderGuard {
    slot: Arc<SharedLeaseSlot>,
    notify: Arc<Notify>,
}

impl Drop for SlotLeaderGuard {
    fn drop(&mut self) {
        let mut state = self.slot.0.lock();
        state.leader_waiting = false;
        drop(state);
        self.notify.notify_waiters();
    }
}

pub(crate) enum SlotWaitRole {
    Leader {
        guard: SlotLeaderGuard,
        notify: Arc<Notify>,
    },
    Follower(Arc<Notify>),
}

pub(crate) enum FollowerCheck {
    Lease(ResponseLease),
    LeaderActive,
    LeaderGone,
}

impl SharedLeaseSlot {
    pub(crate) fn existing(&self) -> Option<ResponseLease> {
        self.0.lock().lease.upgrade()
    }

    pub(crate) fn waiter_notify(&self) -> Arc<Notify> {
        let mut state = self.0.lock();
        Arc::clone(state.waiters.get_or_insert_with(|| Arc::new(Notify::new())))
    }

    fn claim_role(self: &Arc<Self>, state: &mut SharedLeaseState) -> SlotWaitRole {
        let notify = Arc::clone(state.waiters.get_or_insert_with(|| Arc::new(Notify::new())));
        if state.leader_waiting {
            SlotWaitRole::Follower(notify)
        } else {
            state.leader_waiting = true;
            SlotWaitRole::Leader {
                guard: SlotLeaderGuard {
                    slot: Arc::clone(self),
                    notify: Arc::clone(&notify),
                },
                notify,
            }
        }
    }

    /// Elects a single waiter per entry to queue in global admission; siblings follow via `Notify`.
    pub(crate) fn claim_waiter(self: &Arc<Self>) -> Result<ResponseLease, SlotWaitRole> {
        let mut state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            return Ok(existing);
        }
        Err(self.claim_role(&mut state))
    }

    /// Elects a single waiter without reusing a lease from an already-evicted entry.
    pub(crate) fn claim_evicted_waiter(self: &Arc<Self>) -> SlotWaitRole {
        let mut state = self.0.lock();
        self.claim_role(&mut state)
    }

    pub(crate) fn is_leader_waiting(&self) -> bool {
        self.0.lock().leader_waiting
    }

    /// Checks after `notified.enable()` so a follower never sleeps past a leader's attach or drop.
    pub(crate) fn check_follower(&self) -> FollowerCheck {
        let state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            FollowerCheck::Lease(existing)
        } else if state.leader_waiting {
            FollowerCheck::LeaderActive
        } else {
            FollowerCheck::LeaderGone
        }
    }

    /// Returns an existing lease or atomically acquires and attaches a new one under the slot lock.
    pub(crate) fn get_or_try_acquire(
        &self,
        admission: &Arc<ResponseAdmission>,
        backing_bytes: usize,
    ) -> Option<ResponseLease> {
        let mut state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            return Some(existing);
        }
        let permit = admission.try_acquire(backing_bytes as u64)?;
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
        let released = permit.take_excess(backing_bytes as u64);
        let lease = Arc::new(permit);
        state.lease = Arc::downgrade(&lease);
        let waiters = state.waiters.clone();
        drop(state);
        if released > 0 {
            admission.release_bytes(released);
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
    use crate::service::ServiceError;

    fn admission(max_inflight_bytes: u64, admission_timeout: Duration) -> Arc<ResponseAdmission> {
        ResponseAdmission::new(ResponseLimits {
            max_inflight_bytes,
            admission_timeout,
        })
    }

    #[tokio::test]
    async fn response_admission_bounds_bytes_and_releases_on_shrink_and_drop() {
        let admission = admission(16, Duration::from_secs(1));
        assert!(!admission.is_saturated(16));
        let mut first = admission.try_acquire(16).expect("full budget available");
        assert_eq!(admission.reserved_bytes(), 16);
        assert!(admission.is_saturated(1));
        assert!(admission.try_acquire(1).is_none());

        first.shrink_to(6);
        assert_eq!(admission.reserved_bytes(), 6);
        assert!(!admission.is_saturated(10));
        assert!(admission.is_saturated(11));

        let second = admission.try_acquire(10).expect("freed space available");
        assert_eq!(admission.reserved_bytes(), 16);
        assert!(admission.try_acquire(1).is_none());

        drop(first);
        assert_eq!(admission.reserved_bytes(), 10);
        drop(second);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_times_out_when_budget_is_exhausted() {
        let admission = admission(8, Duration::from_millis(100));
        let held = admission.try_acquire(8).expect("initial permit");

        let started = Instant::now();
        let result = admission.acquire(4).await;
        assert!(matches!(result, Err(ServiceError::ResponseOverloaded)));
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(admission.waiting(), 0);
        assert_eq!(admission.reserved_bytes(), 8);

        drop(held);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_sheds_immediately_when_waiting_bytes_exceed_budget() {
        let admission = &admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(16).expect("held");

        // Two 8 B waiters fill the 16 B wait-queue byte cap; a third waiter for 1 B is rejected
        // immediately without waiting for the timeout.
        let mut w1 = Box::pin(admission.acquire(8));
        let mut w2 = Box::pin(admission.acquire(8));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());
        assert_eq!(admission.waiting(), 2);
        assert!(admission.is_saturated(1));

        let started = Instant::now();
        let rejected = admission.acquire(1).await;
        assert!(matches!(rejected, Err(ServiceError::ResponseOverloaded)));
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(admission.waiting(), 2);

        // Once one waiter departs, a new 8 B waiter fits up to the 16 B cap again.
        drop(w2);
        assert_eq!(admission.waiting(), 1);
        let (r1, r3, ()) = tokio::join!(w1, admission.acquire(8), async move {
            sleep(Duration::from_millis(50)).await;
            drop(held);
        });
        drop(r1.expect("first waiter admitted"));
        drop(r3.expect("replacement waiter admitted"));
        assert_eq!(admission.reserved_bytes(), 0);
        assert_eq!(admission.waiting(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn stream_budget_reuses_local_slot_without_global_wait() {
        let admission = &admission(16, Duration::from_millis(50));
        let budget = admission
            .acquire_stream_budget(16)
            .await
            .expect("stream budget");
        assert_eq!(admission.reserved_bytes(), 16);

        let chunk0 = match budget.acquire_chunk(16).await {
            StreamChunkPermit::StreamSlot(slot) => {
                wrap_guarded(Bytes::from_static(b"chunk0"), slot)
            }
            StreamChunkPermit::Global(_) => panic!("expected local slot for first chunk"),
        };

        let (chunk1, ()) = tokio::join!(budget.acquire_chunk(16), async move {
            // Even well past admission_timeout while global budget is full, chunk 1 waits only
            // on chunk 0 and never enters the global queue.
            sleep(Duration::from_millis(200)).await;
            assert_eq!(admission.waiting(), 0);
            drop(chunk0);
        });
        assert!(matches!(chunk1, StreamChunkPermit::StreamSlot(_)));
        assert_eq!(admission.reserved_bytes(), 16);

        drop(chunk1);
        drop(budget);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test]
    async fn guarded_bytes_and_shared_slot_track_clones_and_slices() {
        let admission = admission(16, Duration::from_secs(1));
        let slot = SharedLeaseSlot::default();
        let data = Bytes::from(vec![7u8; 8]);

        let lease1 = slot
            .get_or_try_acquire(&admission, data.len())
            .expect("initial lease");
        assert_eq!(admission.reserved_bytes(), 8);

        let lease2 = slot
            .get_or_try_acquire(&admission, data.len())
            .expect("shared lease");
        assert_eq!(admission.reserved_bytes(), 8);

        let p3 = admission.try_acquire(8).expect("p3");
        let lease3 = slot.attach(p3, data.len());
        assert_eq!(admission.reserved_bytes(), 8);

        let wrapped1 = wrap_shared_bytes(lease1, data.clone());
        let wrapped2 = wrap_shared_bytes(lease2, data.slice(0..4));
        let wrapped3 = wrap_shared_bytes(lease3, data.slice(4..8));
        let slice = wrapped1.slice(2..6);

        drop(wrapped1);
        drop(wrapped2);
        drop(wrapped3);
        assert_eq!(admission.reserved_bytes(), 8);
        assert!(slot.existing().is_some());

        drop(slice);
        assert_eq!(admission.reserved_bytes(), 0);
        assert!(slot.existing().is_none());

        let private = admission.try_acquire(4).expect("private");
        let owned = private.wrap_bytes(vec![1u8; 4]);
        assert_eq!(admission.reserved_bytes(), 4);
        drop(owned);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_cancelling_waiter_frees_queue_slot() {
        let admission = admission(8, Duration::from_secs(1));
        let held = admission.try_acquire(8).expect("initial permit");

        let mut waiter = Box::pin(admission.acquire(8));
        assert!(
            futures::poll!(waiter.as_mut()).is_pending(),
            "waiter should block while budget is full"
        );
        assert_eq!(admission.waiting(), 1);
        assert!(admission.is_saturated(1));

        drop(waiter);
        assert_eq!(admission.waiting(), 0);
        assert_eq!(admission.reserved_bytes(), 8);

        drop(held);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn small_reads_bypass_queued_large_waiter_when_bytes_fit() {
        let admission = admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(10).expect("initial permit");

        // Enqueue a 16 B waiter while 6 B remain free.
        let mut large_waiter = Box::pin(admission.acquire(16));
        assert!(futures::poll!(large_waiter.as_mut()).is_pending());
        assert_eq!(admission.waiting(), 1);
        assert!(admission.is_saturated(16));
        assert!(!admission.is_saturated(6));

        // Small reads that fit in the remaining 6 B fast-path immediately without HoL blocking.
        let small = admission.try_acquire(4).expect("small read fits");
        assert_eq!(admission.reserved_bytes(), 14);
        assert!(!admission.is_saturated(2));
        assert!(admission.is_saturated(3));

        // Releasing both permits wakes and admits the queued 16 B waiter.
        drop(small);
        drop(held);
        let large_permit = large_waiter.await.expect("large waiter admitted");
        assert_eq!(admission.reserved_bytes(), 16);
        assert_eq!(admission.waiting(), 0);

        drop(large_permit);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_woken_waiter_or_partial_steal_wakes_next_fitting_waiter() {
        let admission = admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(16).expect("held");

        // Case 1: two 8 B waiters; release 8 B (wakes w1), drop w1 without polling -> w2 wakes.
        let mut w1 = Box::pin(admission.acquire(8));
        let mut w2 = Box::pin(admission.acquire(8));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        assert!(futures::poll!(w2.as_mut()).is_pending());
        let mut held = held;
        held.shrink_to(8);
        drop(w1);
        let p2 = w2.await.expect("second waiter promoted on cancellation");
        assert_eq!(admission.reserved_bytes(), 16);
        drop(p2);
        drop(held);

        // Case 2: w_large(8 B) and w_small(4 B) wait; 8 B freed wakes w_large, fast-path steals
        // 2 B so w_large cannot fit (6 B free) and passes wakeup to w_small(4 B).
        let mut full = admission.try_acquire(16).expect("full");
        let mut w_large = Box::pin(admission.acquire(8));
        let mut w_small = Box::pin(admission.acquire(4));
        assert!(futures::poll!(w_large.as_mut()).is_pending());
        assert!(futures::poll!(w_small.as_mut()).is_pending());
        full.shrink_to(8);
        let stolen = admission.try_acquire(2).expect("steal 2 B");
        assert!(futures::poll!(w_large.as_mut()).is_pending());
        let p_small = w_small
            .await
            .expect("small waiter woken after partial steal");
        assert_eq!(admission.reserved_bytes(), 14);

        drop(p_small);
        drop(stolen);
        drop(full);
        let p_large = w_large.await.expect("large waiter admitted once full");
        drop(p_large);
        assert_eq!(admission.reserved_bytes(), 0);
        assert_eq!(admission.waiting(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn response_admission_follower_waiters_count_toward_request_cap_and_gauge() {
        let admission = admission(16, Duration::from_millis(200));
        let held = admission.try_acquire(16).expect("held");

        let mut leader = Box::pin(admission.acquire(16));
        assert!(futures::poll!(leader.as_mut()).is_pending());
        assert_eq!(admission.waiting(), 1);

        let mut followers = Vec::with_capacity(super::MAX_WAITING_REQUESTS - 1);
        for _ in 0..(super::MAX_WAITING_REQUESTS - 1) {
            followers.push(admission.enter_follower_wait().expect("follower slot"));
        }
        assert_eq!(admission.waiting(), super::MAX_WAITING_REQUESTS);
        assert!(matches!(
            admission.enter_follower_wait(),
            Err(ServiceError::ResponseOverloaded)
        ));

        drop(followers);
        assert_eq!(admission.waiting(), 1);
        drop(leader);
        drop(held);
        assert_eq!(admission.waiting(), 0);
        assert_eq!(admission.reserved_bytes(), 0);
    }
}
