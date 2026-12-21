use std::{
    collections::HashMap,
    future::Future,
    hash::Hash,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};

use parking_lot::Mutex;
use tokio::{sync::watch, task::AbortHandle};

const INFLIGHT_SHARDS: usize = 32;
const INFLIGHT_SHARD_MASK: usize = INFLIGHT_SHARDS - 1;

const SLOT_OPEN: u8 = 0;
const SLOT_PUBLISHING: u8 = 1;
const SLOT_CANCELLED: u8 = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FillOrigin {
    Disk,
    Backend,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LookupOutcome {
    Memory,
    Disk,
    Backend,
    Coalesced,
}

#[derive(Debug)]
pub(crate) enum SingleflightError<E> {
    Fill(E),
    TaskPanicked,
}

#[derive(Debug)]
pub(crate) struct Filled<V> {
    pub(crate) value: Arc<V>,
    pub(crate) origin: FillOrigin,
    pub(crate) epoch: u64,
}

type PublishedResult<V, E> = Result<(Arc<V>, FillOrigin), E>;

struct Slot<V, E> {
    state: AtomicU8,
    waiters: AtomicUsize,
    result_rx: watch::Receiver<Option<PublishedResult<V, E>>>,
    abort_handle: Mutex<Option<AbortHandle>>,
}

impl<V, E> Slot<V, E> {
    fn set_abort_handle(&self, handle: AbortHandle) {
        let mut guard = self.abort_handle.lock();
        if self.state.load(Ordering::Acquire) == SLOT_CANCELLED {
            handle.abort();
        } else {
            *guard = Some(handle);
        }
    }

    fn try_begin_publish(&self) -> bool {
        self.state
            .compare_exchange(
                SLOT_OPEN,
                SLOT_PUBLISHING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn try_cancel(&self) -> bool {
        self.state
            .compare_exchange(
                SLOT_OPEN,
                SLOT_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn abort_task(&self) {
        if let Some(handle) = self.abort_handle.lock().take() {
            handle.abort();
        }
    }
}

type SlotMap<K, V, E> = HashMap<Arc<K>, Arc<Slot<V, E>>>;

struct ShardMap<K, V, E> {
    shards: [Mutex<SlotMap<K, V, E>>; INFLIGHT_SHARDS],
}

impl<K, V, E> ShardMap<K, V, E>
where
    K: Eq + Hash,
{
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
        }
    }

    fn shard(&self, hash64: u64) -> &Mutex<SlotMap<K, V, E>> {
        let idx = ((hash64 >> 32) as usize) & INFLIGHT_SHARD_MASK;
        &self.shards[idx]
    }

    fn remove_if_same(&self, key: &K, hash64: u64, slot: &Arc<Slot<V, E>>) -> bool {
        let mut map = self.shard(hash64).lock();
        if map.get(key).is_some_and(|cur| Arc::ptr_eq(cur, slot)) {
            map.remove(key);
            true
        } else {
            false
        }
    }
}

struct WaiterGuard<'a, K, V, E>
where
    K: Eq + Hash,
{
    table: &'a ShardMap<K, V, E>,
    key: &'a K,
    hash64: u64,
    slot: Arc<Slot<V, E>>,
    active: bool,
}

impl<K, V, E> Drop for WaiterGuard<'_, K, V, E>
where
    K: Eq + Hash,
{
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if self.slot.waiters.fetch_sub(1, Ordering::AcqRel) == 1 {
            let mut map = self.table.shard(self.hash64).lock();
            if self.slot.waiters.load(Ordering::Acquire) == 0
                && map
                    .get(self.key)
                    .is_some_and(|cur| Arc::ptr_eq(cur, &self.slot))
                && self.slot.try_cancel()
            {
                map.remove(self.key);
                drop(map);
                self.slot.abort_task();
            }
        }
    }
}

struct TaskCleanup<K, V, E>
where
    K: Eq + Hash,
{
    table: Arc<ShardMap<K, V, E>>,
    key: Arc<K>,
    hash64: u64,
    slot: Arc<Slot<V, E>>,
    completed: bool,
}

impl<K, V, E> TaskCleanup<K, V, E>
where
    K: Eq + Hash,
{
    fn disarm(&mut self) {
        self.completed = true;
    }
}

impl<K, V, E> Drop for TaskCleanup<K, V, E>
where
    K: Eq + Hash,
{
    fn drop(&mut self) {
        if !self.completed {
            self.table
                .remove_if_same(self.key.as_ref(), self.hash64, &self.slot);
        }
    }
}

pub(crate) struct Singleflight<K, V, E> {
    table: Arc<ShardMap<K, V, E>>,
}

impl<K, V, E> Singleflight<K, V, E>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    V: Send + Sync + 'static,
    E: Clone + Send + Sync + 'static,
{
    pub(crate) fn new() -> Self {
        Self {
            table: Arc::new(ShardMap::new()),
        }
    }

    pub(crate) async fn get_or_fetch<M, F, Fut, OnFilled>(
        &self,
        key: &K,
        hash64: u64,
        check_memory: M,
        fill: F,
        on_filled: OnFilled,
    ) -> Result<(Arc<V>, LookupOutcome), SingleflightError<E>>
    where
        M: FnOnce() -> Option<Arc<V>>,
        F: FnOnce(Arc<K>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Filled<V>, E>> + Send + 'static,
        OnFilled: FnOnce(Arc<K>, &Filled<V>) + Send + 'static,
    {
        let (slot, mut rx, leader_state) = {
            let mut map = self.table.shard(hash64).lock();
            if let Some(hit) = check_memory() {
                return Ok((hit, LookupOutcome::Memory));
            }
            if let Some(existing) = map.get(key) {
                existing.waiters.fetch_add(1, Ordering::AcqRel);
                let rx = existing.result_rx.clone();
                (Arc::clone(existing), rx, None)
            } else {
                let (tx, rx) = watch::channel(None);
                let slot = Arc::new(Slot {
                    state: AtomicU8::new(SLOT_OPEN),
                    waiters: AtomicUsize::new(1),
                    result_rx: rx.clone(),
                    abort_handle: Mutex::new(None),
                });
                let key_arc = Arc::new(key.clone());
                map.insert(Arc::clone(&key_arc), Arc::clone(&slot));
                (slot, rx, Some((tx, key_arc)))
            }
        };

        let is_leader = leader_state.is_some();
        let mut waiter = WaiterGuard {
            table: &self.table,
            key,
            hash64,
            slot: Arc::clone(&slot),
            active: true,
        };

        if let Some((tx, key_arc)) = leader_state {
            let mut cleanup = TaskCleanup {
                table: Arc::clone(&self.table),
                key: key_arc,
                hash64,
                slot: Arc::clone(&slot),
                completed: false,
            };
            let join = tokio::spawn(async move {
                let result = fill(Arc::clone(&cleanup.key)).await;
                if cleanup.slot.try_begin_publish() {
                    let published = match result {
                        Ok(filled) => {
                            on_filled(Arc::clone(&cleanup.key), &filled);
                            Ok((filled.value, filled.origin))
                        }
                        Err(err) => Err(err),
                    };
                    cleanup.table.remove_if_same(
                        cleanup.key.as_ref(),
                        cleanup.hash64,
                        &cleanup.slot,
                    );
                    cleanup.disarm();
                    let _ = tx.send(Some(published));
                } else {
                    cleanup.disarm();
                }
            });
            slot.set_abort_handle(join.abort_handle());
        }

        let result = loop {
            if let Some(result) = rx.borrow_and_update().clone() {
                break result;
            }
            if rx.changed().await.is_err() {
                if let Some(result) = rx.borrow_and_update().clone() {
                    break result;
                }
                waiter.active = false;
                return Err(SingleflightError::TaskPanicked);
            }
        };

        waiter.active = false;
        let (value, origin) = result.map_err(SingleflightError::Fill)?;
        let outcome = match (origin, is_leader) {
            (FillOrigin::Disk, _) => LookupOutcome::Disk,
            (FillOrigin::Backend, true) => LookupOutcome::Backend,
            (FillOrigin::Backend, false) => LookupOutcome::Coalesced,
        };
        Ok((value, outcome))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use tokio::sync::Notify;

    use super::{FillOrigin, Filled, LookupOutcome, Singleflight, SingleflightError};

    fn hash(key: u64) -> u64 {
        xxhash_rust::xxh3::xxh3_64(&key.to_le_bytes())
    }

    fn filled(val: u64, origin: FillOrigin) -> Filled<u64> {
        Filled {
            value: Arc::new(val),
            origin,
            epoch: 0,
        }
    }

    #[tokio::test]
    async fn coalesces_concurrent_misses_and_shares_errors() {
        let sf: Singleflight<u64, u64, &'static str> = Singleflight::new();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));

        let leader = sf.get_or_fetch(
            &7,
            hash(7),
            || None,
            {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let calls = Arc::clone(&calls);
                move |_| async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    entered.notify_one();
                    release.notified().await;
                    Ok(filled(77, FillOrigin::Backend))
                }
            },
            |_, _| {},
        );
        let follower_joined = Arc::new(Notify::new());
        let follower = async {
            entered.notified().await;
            let mut fut = Box::pin(sf.get_or_fetch(
                &7,
                hash(7),
                || None,
                |_| async { unreachable!("follower must not run fill") },
                |_, _| {},
            ));
            assert!(futures::poll!(fut.as_mut()).is_pending());
            follower_joined.notify_one();
            fut.await
        };
        let (l, f, ()) = tokio::join!(leader, follower, async {
            follower_joined.notified().await;
            release.notify_one();
        });

        let (lv, lo) = l.unwrap();
        let (fv, fo) = f.unwrap();
        assert_eq!((*lv, lo), (77, LookupOutcome::Backend));
        assert_eq!((*fv, fo), (77, LookupOutcome::Coalesced));
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        // Errors are shared across waiters and not cached.
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let follower_joined = Arc::new(Notify::new());
        let l_err = sf.get_or_fetch(
            &8,
            hash(8),
            || None,
            {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move |_| async move {
                    entered.notify_one();
                    release.notified().await;
                    Err("boom")
                }
            },
            |_, _| {},
        );
        let f_err = async {
            entered.notified().await;
            let mut fut = Box::pin(sf.get_or_fetch(
                &8,
                hash(8),
                || None,
                |_| async { unreachable!() },
                |_, _| {},
            ));
            assert!(futures::poll!(fut.as_mut()).is_pending());
            follower_joined.notify_one();
            fut.await
        };
        let (le, fe, ()) = tokio::join!(l_err, f_err, async {
            follower_joined.notified().await;
            release.notify_one();
        });
        assert!(matches!(le, Err(SingleflightError::Fill("boom"))));
        assert!(matches!(fe, Err(SingleflightError::Fill("boom"))));
    }

    #[tokio::test]
    async fn cancelling_leader_keeps_fill_alive_for_follower() {
        let sf = Arc::new(Singleflight::<u64, u64, ()>::new());
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));

        let mut leader = Box::pin(sf.get_or_fetch(
            &1,
            hash(1),
            || None,
            {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                let calls = Arc::clone(&calls);
                move |_| async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    entered.notify_one();
                    release.notified().await;
                    Ok(filled(42, FillOrigin::Backend))
                }
            },
            |_, _| {},
        ));

        assert!(futures::poll!(leader.as_mut()).is_pending());
        entered.notified().await;

        let mut follower = Box::pin(sf.get_or_fetch(
            &1,
            hash(1),
            || None,
            |_| async { unreachable!("follower joins existing slot") },
            |_, _| {},
        ));
        assert!(futures::poll!(follower.as_mut()).is_pending());

        drop(leader);
        tokio::task::yield_now().await;
        release.notify_one();

        let (val, outcome) = follower.await.unwrap();
        assert_eq!((*val, outcome), (42, LookupOutcome::Coalesced));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn cancelling_last_waiter_aborts_fill_and_clears_slot() {
        struct DropNotify(Arc<Notify>);
        impl Drop for DropNotify {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let sf = Arc::new(Singleflight::<u64, u64, ()>::new());
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(Notify::new());

        let mut leader = Box::pin(sf.get_or_fetch(
            &9,
            hash(9),
            || None,
            {
                let entered = Arc::clone(&entered);
                let dropped = Arc::clone(&dropped);
                move |_| async move {
                    let _guard = DropNotify(dropped);
                    entered.notify_one();
                    std::future::pending::<Result<Filled<u64>, ()>>().await
                }
            },
            |_, _| {},
        ));

        assert!(futures::poll!(leader.as_mut()).is_pending());
        entered.notified().await;

        drop(leader);
        dropped.notified().await;

        let (val, outcome) = sf
            .get_or_fetch(
                &9,
                hash(9),
                || None,
                |_| async { Ok(filled(99, FillOrigin::Disk)) },
                |_, _| {},
            )
            .await
            .unwrap();
        assert_eq!((*val, outcome), (99, LookupOutcome::Disk));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_leader_finishing_final_poll_cannot_overwrite_replacement() {
        use std::sync::Barrier;

        struct DoneNotify(Arc<Notify>);
        impl Drop for DoneNotify {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }

        let sf = Arc::new(Singleflight::<u64, u64, ()>::new());
        let published = Arc::new(parking_lot::Mutex::new(None::<u64>));
        let in_final_poll = Arc::new(Barrier::new(2));
        let release_final_poll = Arc::new(Barrier::new(2));
        let leader_finished = Arc::new(Notify::new());

        let mut leader = Box::pin(sf.get_or_fetch(
            &55,
            hash(55),
            || None,
            {
                let in_final_poll = Arc::clone(&in_final_poll);
                let release_final_poll = Arc::clone(&release_final_poll);
                move |_| async move {
                    // Block synchronously inside the final poll (no subsequent .await) so
                    // abort() cannot interrupt before fill() returns Ok(1).
                    in_final_poll.wait();
                    release_final_poll.wait();
                    Ok(filled(1, FillOrigin::Backend))
                }
            },
            {
                let published = Arc::clone(&published);
                let done = DoneNotify(Arc::clone(&leader_finished));
                move |_, f| {
                    let _done = done;
                    *published.lock() = Some(*f.value);
                }
            },
        ));

        assert!(futures::poll!(leader.as_mut()).is_pending());
        in_final_poll.wait();

        // Cancel original leader while it is stuck in its final poll, then run a replacement.
        drop(leader);
        let (replacement_val, outcome) = sf
            .get_or_fetch(
                &55,
                hash(55),
                || None,
                |_| async { Ok(filled(2, FillOrigin::Backend)) },
                {
                    let published = Arc::clone(&published);
                    move |_, f| {
                        *published.lock() = Some(*f.value);
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!((*replacement_val, outcome), (2, LookupOutcome::Backend));
        assert_eq!(*published.lock(), Some(2));

        // Let the cancelled leader finish returning from fill(); it must not overwrite 2 with 1.
        release_final_poll.wait();
        leader_finished.notified().await;
        assert_eq!(*published.lock(), Some(2));
    }

    #[tokio::test]
    async fn panicking_fill_wakes_waiters_and_clears_slot() {
        let sf = Singleflight::<u64, u64, ()>::new();
        let res = sf
            .get_or_fetch(
                &3,
                hash(3),
                || None,
                |_| async { panic!("simulated panic") },
                |_, _| {},
            )
            .await;
        assert!(matches!(res, Err(SingleflightError::TaskPanicked)));

        let (val, outcome) = sf
            .get_or_fetch(
                &3,
                hash(3),
                || None,
                |_| async { Ok(filled(33, FillOrigin::Backend)) },
                |_, _| {},
            )
            .await
            .unwrap();
        assert_eq!((*val, outcome), (33, LookupOutcome::Backend));
    }
}
