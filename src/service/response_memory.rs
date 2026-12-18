use std::{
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
            self.max_inflight_bytes <= Semaphore::MAX_PERMITS as u64,
            "max_inflight_bytes exceeds maximum semaphore capacity"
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

#[derive(Debug, Default)]
struct WaitQueue {
    waiting: usize,
    waiting_bytes: u64,
}

impl WaitQueue {
    fn try_enter(&mut self, bytes: u64, max_bytes: u64) -> bool {
        if self.waiting >= MAX_WAITING_REQUESTS
            || self.waiting_bytes.saturating_add(bytes) > max_bytes
        {
            return false;
        }
        self.waiting += 1;
        self.waiting_bytes = self.waiting_bytes.saturating_add(bytes);
        true
    }

    fn depart(&mut self, bytes: u64) {
        self.waiting -= 1;
        self.waiting_bytes = self.waiting_bytes.saturating_sub(bytes);
    }
}

struct WaitingGuard<'a> {
    bytes: u64,
    admission: &'a ResponseAdmission,
}

impl Drop for WaitingGuard<'_> {
    fn drop(&mut self) {
        let mut queue = self.admission.queue.lock();
        queue.depart(self.bytes);
        self.admission
            .waiting_count
            .store(queue.waiting, Ordering::Release);
    }
}

#[derive(Debug)]
pub(crate) struct ResponseAdmission {
    bytes: Arc<Semaphore>,
    max_bytes: u64,
    admission_timeout: Duration,
    reserved_bytes: AtomicU64,
    waiting_count: AtomicUsize,
    queue: Mutex<WaitQueue>,
}

impl ResponseAdmission {
    pub(crate) fn new(limits: ResponseLimits) -> Arc<Self> {
        Arc::new(Self {
            bytes: Arc::new(Semaphore::new(limits.max_inflight_bytes as usize)),
            max_bytes: limits.max_inflight_bytes,
            admission_timeout: limits.admission_timeout,
            reserved_bytes: AtomicU64::new(0),
            waiting_count: AtomicUsize::new(0),
            queue: Mutex::new(WaitQueue::default()),
        })
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn waiting(&self) -> usize {
        self.waiting_count.load(Ordering::Relaxed)
    }

    pub(crate) fn is_saturated(&self, bytes: u64) -> bool {
        self.waiting_count.load(Ordering::Acquire) > 0
            || (self.bytes.available_permits() as u64) < bytes
    }

    fn byte_permits(&self, bytes: u64) -> Option<u32> {
        u32::try_from(bytes)
            .ok()
            .filter(|_| bytes <= self.max_bytes)
    }

    fn wrap_permit(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> ResponsePermit {
        let count = permit.num_permits() as u64;
        if count > 0 {
            self.reserved_bytes.fetch_add(count, Ordering::Relaxed);
        }
        ResponsePermit {
            counters: PermitCounters {
                admission: Arc::clone(self),
                count,
            },
            permit,
        }
    }

    pub(crate) fn try_acquire(self: &Arc<Self>, bytes: u64) -> Option<ResponsePermit> {
        if self.waiting_count.load(Ordering::Acquire) > 0 {
            return None;
        }
        let permits = self.byte_permits(bytes)?;
        let permit = self.bytes.clone().try_acquire_many_owned(permits).ok()?;
        Some(self.wrap_permit(permit))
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
        let permits = self
            .byte_permits(bytes)
            .ok_or(ServiceError::ResponseOverloaded)?;
        if self.waiting_count.load(Ordering::Acquire) == 0
            && let Ok(permit) = self.bytes.clone().try_acquire_many_owned(permits)
        {
            return Ok(self.wrap_permit(permit));
        }

        let _waiting = {
            let mut queue = self.queue.lock();
            if queue.waiting == 0
                && let Ok(permit) = self.bytes.clone().try_acquire_many_owned(permits)
            {
                return Ok(self.wrap_permit(permit));
            }
            if Instant::now() >= deadline || !queue.try_enter(bytes, self.max_bytes) {
                return Err(ServiceError::ResponseOverloaded);
            }
            self.waiting_count.store(queue.waiting, Ordering::Release);
            WaitingGuard {
                bytes,
                admission: self,
            }
        };

        let permit = timeout_at(deadline, self.bytes.clone().acquire_many_owned(permits))
            .await
            .map_err(|_| ServiceError::ResponseOverloaded)?
            .map_err(|_| ServiceError::ResponseOverloaded)?;
        Ok(self.wrap_permit(permit))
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
struct PermitCounters {
    admission: Arc<ResponseAdmission>,
    count: u64,
}

impl Drop for PermitCounters {
    fn drop(&mut self) {
        if self.count > 0 {
            self.admission
                .reserved_bytes
                .fetch_sub(self.count, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
pub(crate) struct ResponsePermit {
    // Dropped before `permit` so `reserved_bytes` decrements before semaphore waiters wake.
    counters: PermitCounters,
    permit: OwnedSemaphorePermit,
}

impl ResponsePermit {
    pub(crate) fn num_permits(&self) -> usize {
        self.permit.num_permits()
    }

    fn split_excess(&mut self, target_bytes: usize) -> Option<OwnedSemaphorePermit> {
        let current = self.permit.num_permits();
        if target_bytes >= current {
            return None;
        }
        let released = current - target_bytes;
        let excess = self.permit.split(released)?;
        let released = released as u64;
        self.counters.count -= released;
        self.counters
            .admission
            .reserved_bytes
            .fetch_sub(released, Ordering::Relaxed);
        Some(excess)
    }

    pub(crate) fn shrink_to(&mut self, target_bytes: usize) {
        drop(self.split_excess(target_bytes));
    }

    pub(crate) fn wrap_bytes<D>(self, data: D) -> Bytes
    where
        D: AsRef<[u8]> + Send + 'static,
    {
        wrap_guarded(data, self)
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
        if let Some(permit) = self.admission.try_acquire(prefetch_bytes) {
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
            permit.num_permits() >= backing_bytes,
            "response permit ({}) smaller than backing entry ({backing_bytes})",
            permit.num_permits()
        );
        let mut state = self.0.lock();
        if let Some(existing) = state.lease.upgrade() {
            drop(state);
            drop(permit);
            return existing;
        }
        let excess = permit.split_excess(backing_bytes);
        let lease = Arc::new(permit);
        state.lease = Arc::downgrade(&lease);
        let waiters = state.waiters.clone();
        drop(state);
        drop(excess);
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
        assert!(admission.is_saturated(0));

        drop(waiter);
        assert_eq!(admission.waiting(), 0);
        assert_eq!(admission.reserved_bytes(), 8);

        drop(held);
        assert_eq!(admission.reserved_bytes(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn try_acquire_does_not_starve_queued_large_waiter() {
        let admission = admission(16, Duration::from_millis(200));
        let mut held = admission.try_acquire(16).expect("initial permit");

        // Enqueue a large 16 B waiter while the budget is full.
        let mut large_waiter = Box::pin(admission.acquire(16));
        assert!(futures::poll!(large_waiter.as_mut()).is_pending());
        assert_eq!(admission.waiting(), 1);

        // Even after half the budget frees up (8 B available), small `try_acquire` calls must
        // refuse to cut ahead of the queued 16 B waiter.
        held.shrink_to(8);
        assert_eq!(admission.reserved_bytes(), 8);
        assert!(admission.try_acquire(4).is_none());
        assert!(admission.try_acquire(1).is_none());

        // Releasing the remaining 8 B admits the large waiter immediately.
        drop(held);
        let large_permit = large_waiter.await.expect("large waiter admitted");
        assert_eq!(admission.reserved_bytes(), 16);
        assert_eq!(admission.waiting(), 0);

        drop(large_permit);
        assert_eq!(admission.reserved_bytes(), 0);
    }
}
