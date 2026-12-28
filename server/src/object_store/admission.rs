//! Download admission control: global and optional per-replica concurrency and byte budgets.
//!
//! # Model
//!
//! - **Shared budget engine ([`BudgetState`]) + error-cost [`WaitPolicy`]:** `BudgetState` tracks
//!   budget capacity, active permits, and FIFO waiter queues without knowing whether a budget is
//!   global or per-replica. Callers choose [`WaitPolicy::Spill`] where a false positive only hops
//!   to a healthy peer (routing headroom and per-replica queueing with escape peers) or
//!   [`WaitPolicy::HardShed`] where a false positive returns `503` (global queue and final-replica
//!   queue).
//! - **Present-state wait estimation:** Active permits carry [`PermitTiming`] from `LatencyModel`
//!   (observed median and `hedge_delay`) and transition at most once from healthy to overdue via
//!   `sweep_overdue`. Pre-reserved standby permits (backups and pre-credit immediate acquires) do
//!   not age until [`CopyPermit::activate`] runs at fetch start; queued grants enter active
//!   throughput immediately at handoff and refresh their clock on `activate`. Only completed
//!   untimed copies train per-priority `baseline_hold`. Waiter cancellations and timeouts never
//!   alter active rates or baseline holds.
//! - **Stall handling:** While live healthy throughput is positive, both policies evaluate the
//!   shared cap and `Normal`'s reserve cap independently (request-slot wait from healthy rate, byte
//!   wait as the max of healthy byte rate and walking `healthy_by_finish` in completion order) and
//!   take their max, floored by `stall_sojourn` (front waiter age or the longest expired-waiter
//!   sojourn since the last grant, completion, or clearing of overdue permits) whenever any permit
//!   is overdue. When all bottleneck permits are overdue, `Spill` prices in the oldest overdue
//!   permit's age immediately, while `HardShed` predicts `max(stall_sojourn, nominal_wait)` so
//!   sub-patience blips complete and sustained outages shed once a waiter expires.
//! - **Strict FIFO per priority (`High` ahead of `Normal`):** Guarantees starvation-freedom for
//!   full pages and deadlock-free paired handoff (under same-priority byte saturation, small reads
//!   wait or shed behind queued pages).
//!
//! # Concurrency Invariants
//!
//! - Acquire `global.state` strictly before `replica.state` (`global -> replica`).
//! - Never send on `oneshot::Sender` or drop permits/waiters under any mutex or `DashMap` guard;
//!   collect wakeups in [`PendingWakes`] and deliver them after releasing locks.
//! - Evict expired front waiters (`deadline <= now`) before granting, computing `head_wait`, or
//!   rejecting immediate admission, and re-check `Instant::now() >= latest_start` after
//!   `timeout_at` so late grants are released instead of accepted.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use dashmap::DashMap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use tokio::{
    sync::oneshot,
    time::{Instant, timeout_at},
};

use super::{DownloadError, DownloadLimits, ReplicaLimits};
use crate::types::{Priority, ReplicaName};

/// A queue younger than this is absorbing a burst rather than standing.
const BURST_WINDOW: Duration = Duration::from_millis(100);
/// The shortest a copy may wait in a standing queue, so short reads are not shed.
pub(super) const MIN_WAIT: Duration = Duration::from_millis(100);
/// Maximum wait on a final per-replica queue (unless `allowance` is larger), so short bursts are
/// absorbed without building multi-second queues under sustained overload.
const FINAL_REPLICA_WAIT_CAP: Duration = Duration::from_secs(1);

const MIN_EXPECTED_HOLD: Duration = Duration::from_micros(1);
const BASELINE_ALPHA: f64 = 0.2;
const UNTIMED_OVERDUE_MULTIPLIER: u32 = 4;

/// Admission wait-prediction policy aligned to error cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WaitPolicy {
    /// Optimistic about switching to a healthy peer (false positive costs a peer hop, 200 OK).
    Spill,
    /// Conservative against false 503s (global queue and final-replica queue).
    HardShed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Caps {
    max_bytes: u64,
    normal_max_bytes: u64,
    max_requests: u32,
    normal_max_requests: u32,
}

impl Caps {
    const fn limit_bytes(self, priority: Priority) -> u64 {
        match priority {
            Priority::Normal => self.normal_max_bytes,
            Priority::High => self.max_bytes,
        }
    }
}

/// Expected service duration and stall threshold attached to an active permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PermitTiming {
    pub expected_hold: Duration,
    pub overdue_after: Duration,
}

/// Opaque handle returned when capacity is reserved, needed to release or activate in O(log N).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PermitToken {
    id: u64,
    priority: Priority,
    bytes: u64,
    acquired_at: Instant,
    overdue_at: Option<Instant>,
    from_model: bool,
    standby: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReleaseKind {
    /// Backend copy succeeded; trains `baseline_hold` (if untimed) and clears stall sojourn.
    Completed,
    /// Permit was never started, cancelled, or failed; skips `baseline_hold` training.
    Incomplete,
}

#[derive(Debug, Clone, Copy)]
struct ActivePermit {
    priority: Priority,
    bytes: u64,
    acquired_at: Instant,
    expected_hold: Duration,
    finish_at: Instant,
}

#[derive(Debug)]
struct WaiterEntry {
    bytes: u64,
    enqueued_at: Instant,
    deadline: Instant,
    timing: Option<PermitTiming>,
    tx: oneshot::Sender<WaitGrant>,
    paired_global: Option<(Priority, u64)>,
}

/// Waiter wakeups collected under mutexes, to be delivered after releasing all locks.
/// Stores the common single-waiter handoff inline without heap allocation, and delivers any
/// remaining outcomes under `catch_unwind` in [`Drop`] so a panicking waker cannot strand
/// unrelated waiters.
#[must_use = "pending admission wakeups must be delivered outside locks"]
struct PendingWakes {
    wakes: SmallVec<[(oneshot::Sender<WaitGrant>, WaitGrant); 1]>,
    dropped: SmallVec<[oneshot::Sender<WaitGrant>; 2]>,
}

impl PendingWakes {
    fn new() -> Self {
        Self {
            wakes: SmallVec::new(),
            dropped: SmallVec::new(),
        }
    }

    fn push(&mut self, tx: oneshot::Sender<WaitGrant>, outcome: WaitGrant) {
        self.wakes.push((tx, outcome));
    }

    fn push_dropped(&mut self, tx: oneshot::Sender<WaitGrant>) {
        self.dropped.push(tx);
    }

    fn deliver(mut self) {
        self.wakes.reverse();
        while let Some((tx, outcome)) = self.wakes.pop() {
            let _ = tx.send(outcome);
        }
        while let Some(tx) = self.dropped.pop() {
            drop(tx);
        }
    }
}

impl Drop for PendingWakes {
    fn drop(&mut self) {
        while let Some((tx, outcome)) = self.wakes.pop() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = tx.send(outcome);
            }));
        }
        while let Some(tx) = self.dropped.pop() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                drop(tx);
            }));
        }
    }
}

/// Strict-FIFO waiter queue backed by a `BTreeMap` for `O(log N)` cancellation by waiter ID.
#[derive(Debug, Default)]
struct WaiterQueue {
    next_waiter_id: u64,
    waiters: BTreeMap<u64, WaiterEntry>,
    queued_bytes: u64,
    formed_at: Option<Instant>,
    /// Longest observed sojourn of a waiter that actually timed out (`now >= deadline`) since
    /// the last grant, completed release, or clearing of overdue permits. Prevents eager
    /// expiry eviction from hiding a sustained total stall under moderate load where every
    /// live waiter still has `head_wait < patience`.
    expired_sojourn: Option<Duration>,
}

impl WaiterQueue {
    fn is_empty(&self) -> bool {
        self.waiters.is_empty()
    }

    fn len(&self) -> u32 {
        self.waiters.len() as u32
    }

    fn queued_bytes(&self) -> u64 {
        self.queued_bytes
    }

    fn formed_at(&self) -> Option<Instant> {
        self.formed_at
    }

    fn expired_sojourn(&self) -> Option<Duration> {
        self.expired_sojourn
    }

    fn clear_expired_sojourn(&mut self) {
        self.expired_sojourn = None;
    }

    fn record_expired(&mut self, enqueued_at: Instant, now: Instant) {
        let sojourn = now.saturating_duration_since(enqueued_at);
        self.expired_sojourn = Some(
            self.expired_sojourn
                .map_or(sojourn, |prev| prev.max(sojourn)),
        );
    }

    fn front(&self) -> Option<&WaiterEntry> {
        self.waiters.first_key_value().map(|(_, entry)| entry)
    }

    fn pop_front(&mut self) -> Option<WaiterEntry> {
        let (_, waiter) = self.waiters.pop_first()?;
        self.queued_bytes -= waiter.bytes;
        if self.waiters.is_empty() {
            self.formed_at = None;
        }
        Some(waiter)
    }

    fn enqueue(
        &mut self,
        bytes: u64,
        enqueued_at: Instant,
        deadline: Instant,
        timing: Option<PermitTiming>,
        track_burst: bool,
        paired_global: Option<(Priority, u64)>,
    ) -> (u64, oneshot::Receiver<WaitGrant>) {
        if track_burst {
            self.formed_at.get_or_insert(enqueued_at);
        }
        let id = self.next_waiter_id;
        self.next_waiter_id += 1;
        let (tx, rx) = oneshot::channel();
        self.waiters.insert(
            id,
            WaiterEntry {
                bytes,
                enqueued_at,
                deadline,
                timing,
                tx,
                paired_global,
            },
        );
        self.queued_bytes += bytes;
        (id, rx)
    }

    fn remove(&mut self, id: u64, now: Instant) -> Option<WaiterEntry> {
        let waiter = self.waiters.remove(&id)?;
        self.queued_bytes -= waiter.bytes;
        if now >= waiter.deadline {
            self.record_expired(waiter.enqueued_at, now);
        }
        if self.waiters.is_empty() {
            self.formed_at = None;
        }
        Some(waiter)
    }

    /// Evicts expired (`deadline <= now`) or closed front waiters into `wakes`, returning
    /// whether any waiter was removed.
    fn evict_expired(&mut self, now: Instant, wakes: &mut PendingWakes) -> bool {
        let mut evicted = false;
        while let Some(front) = self.waiters.first_entry() {
            let expired = front.get().deadline <= now;
            if !expired && !front.get().tx.is_closed() {
                break;
            }
            let waiter = front.remove();
            self.queued_bytes -= waiter.bytes;
            evicted = true;
            if expired {
                self.record_expired(waiter.enqueued_at, now);
            }
            if waiter.tx.is_closed() {
                wakes.push_dropped(waiter.tx);
            } else {
                wakes.push(waiter.tx, WaitGrant::Expired);
            }
        }
        if self.waiters.is_empty() {
            self.formed_at = None;
        }
        evicted
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        let sum_bytes: u64 = self.waiters.values().map(|w| w.bytes).sum();
        assert_eq!(self.queued_bytes, sum_bytes, "queued_bytes mismatch");
        if self.waiters.is_empty() {
            assert!(
                self.formed_at.is_none(),
                "formed_at must clear when queue empties"
            );
        }
    }
}

/// Present-state admission state for one budget (global or per-replica).
#[derive(Debug, Default)]
struct BudgetState {
    reserved_bytes: [u64; Priority::COUNT],
    reserved_requests: [u32; Priority::COUNT],
    standby_bytes: [u64; Priority::COUNT],
    standby_requests: [u32; Priority::COUNT],
    next_permit_id: u64,
    healthy_permits: BTreeMap<(Instant, u64), ActivePermit>,
    healthy_by_finish: BTreeMap<(Instant, u64), (Priority, u64)>,
    overdue_permits: BTreeMap<(Instant, u64), ActivePermit>,
    healthy_count: [u32; Priority::COUNT],
    healthy_bytes: [u64; Priority::COUNT],
    healthy_req_rate: [f64; Priority::COUNT],
    healthy_byte_rate: [f64; Priority::COUNT],
    overdue_count: [u32; Priority::COUNT],
    overdue_bytes: [u64; Priority::COUNT],
    overdue_req_rate: [f64; Priority::COUNT],
    overdue_byte_rate: [f64; Priority::COUNT],
    baseline_hold: [Option<Duration>; Priority::COUNT],
    queues: [WaiterQueue; Priority::COUNT],
}

#[cfg(test)]
impl BudgetState {
    fn healthy_rates_snapshot(&self) -> ([f64; Priority::COUNT], [f64; Priority::COUNT]) {
        (self.healthy_req_rate, self.healthy_byte_rate)
    }

    fn healthy_count_for(&self, priority: Priority) -> u32 {
        self.healthy_count[priority.index()]
    }

    fn overdue_count_for(&self, priority: Priority) -> u32 {
        self.overdue_count[priority.index()]
    }

    fn baseline_hold(&self, priority: Priority) -> Option<Duration> {
        self.baseline_hold[priority.index()]
    }
}

#[derive(Default)]
struct ActiveRates {
    healthy_count: u32,
    healthy_req_rate: f64,
    healthy_byte_rate: f64,
    overdue_count: u32,
    overdue_req_rate: f64,
    overdue_byte_rate: f64,
    untimed_reqs: u32,
    untimed_bytes: u64,
}

fn rate_wait(needed_reqs: u64, req_rate: f64, needed_bytes: u64, byte_rate: f64) -> Duration {
    let req_wait = if needed_reqs > 0 && req_rate > 0.0 {
        Duration::try_from_secs_f64(needed_reqs as f64 / req_rate).unwrap_or(Duration::MAX)
    } else {
        Duration::ZERO
    };
    let byte_wait = if needed_bytes > 0 && byte_rate > 0.0 {
        Duration::try_from_secs_f64(needed_bytes as f64 / byte_rate).unwrap_or(Duration::MAX)
    } else {
        Duration::ZERO
    };
    req_wait.max(byte_wait)
}

impl BudgetState {
    fn reserved_bytes_for(&self, priority: Priority) -> u64 {
        self.reserved_bytes[priority.index()]
    }

    fn reserved_requests_for(&self, priority: Priority) -> u32 {
        self.reserved_requests[priority.index()]
    }

    fn reserved_bytes_all(&self) -> [u64; Priority::COUNT] {
        self.reserved_bytes
    }

    fn total_reserved_bytes(&self) -> u64 {
        self.reserved_bytes[Priority::Normal.index()] + self.reserved_bytes[Priority::High.index()]
    }

    fn total_reserved_requests(&self) -> u32 {
        self.reserved_requests[Priority::Normal.index()]
            + self.reserved_requests[Priority::High.index()]
    }

    fn free_bytes(&self, priority: Priority, caps: Caps) -> u64 {
        let total_free = caps.max_bytes.saturating_sub(self.total_reserved_bytes());
        match priority {
            Priority::High => total_free,
            Priority::Normal => caps
                .normal_max_bytes
                .saturating_sub(self.reserved_bytes[Priority::Normal.index()])
                .min(total_free),
        }
    }

    fn free_requests(&self, priority: Priority, caps: Caps) -> u32 {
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

    fn queue(&self, priority: Priority) -> &WaiterQueue {
        &self.queues[priority.index()]
    }

    fn queue_mut(&mut self, priority: Priority) -> &mut WaiterQueue {
        &mut self.queues[priority.index()]
    }

    fn has_waiters(&self) -> bool {
        !self.queues[Priority::High.index()].is_empty()
            || !self.queues[Priority::Normal.index()].is_empty()
    }

    fn has_waiters_ahead(&self, priority: Priority) -> bool {
        !self.queues[Priority::High.index()].is_empty()
            || (priority == Priority::Normal && !self.queues[Priority::Normal.index()].is_empty())
    }

    fn has_headroom(&self, priority: Priority, bytes: u64, caps: Caps) -> bool {
        !self.has_waiters_ahead(priority)
            && self.free_requests(priority, caps) > 0
            && bytes <= self.free_bytes(priority, caps)
    }

    fn clear_sojourn_if_idle(&mut self) {
        if self.total_reserved_requests() == 0 && !self.has_waiters() {
            self.queues[Priority::High.index()].clear_expired_sojourn();
            self.queues[Priority::Normal.index()].clear_expired_sojourn();
        }
    }

    fn evict_expired(&mut self, now: Instant, wakes: &mut PendingWakes) -> bool {
        let high = self.queues[Priority::High.index()].evict_expired(now, wakes);
        let normal = self.queues[Priority::Normal.index()].evict_expired(now, wakes);
        self.clear_sojourn_if_idle();
        high || normal
    }

    fn sweep_overdue(&mut self, now: Instant) {
        while let Some(front) = self.healthy_permits.first_entry() {
            if front.key().0 > now {
                break;
            }
            let ((_, id), permit) = front.remove_entry();
            if permit.bytes > 0 {
                let removed = self.healthy_by_finish.remove(&(permit.finish_at, id));
                debug_assert_eq!(removed, Some((permit.priority, permit.bytes)));
            }
            let idx = permit.priority.index();
            let hold_secs = permit.expected_hold.as_secs_f64();
            self.healthy_count[idx] -= 1;
            self.healthy_bytes[idx] -= permit.bytes;
            if self.healthy_count[idx] == 0 {
                self.healthy_req_rate[idx] = 0.0;
                self.healthy_byte_rate[idx] = 0.0;
            } else {
                self.healthy_req_rate[idx] =
                    (self.healthy_req_rate[idx] - 1.0 / hold_secs).max(0.0);
                self.healthy_byte_rate[idx] =
                    (self.healthy_byte_rate[idx] - permit.bytes as f64 / hold_secs).max(0.0);
            }
            self.overdue_permits
                .insert((permit.acquired_at, id), permit);
            self.overdue_count[idx] += 1;
            self.overdue_bytes[idx] += permit.bytes;
            self.overdue_req_rate[idx] += 1.0 / hold_secs;
            self.overdue_byte_rate[idx] += permit.bytes as f64 / hold_secs;
        }
    }

    fn head_wait(&self, priority: Priority, now: Instant) -> Duration {
        let high = self.queues[Priority::High.index()]
            .front()
            .map_or(Duration::ZERO, |w| {
                now.saturating_duration_since(w.enqueued_at)
            });
        match priority {
            Priority::High => high,
            Priority::Normal => {
                let normal = self.queues[Priority::Normal.index()]
                    .front()
                    .map_or(Duration::ZERO, |w| {
                        now.saturating_duration_since(w.enqueued_at)
                    });
                high.max(normal)
            }
        }
    }

    fn queue_sojourn(&self, priority: Priority, now: Instant) -> Duration {
        let queue = &self.queues[priority.index()];
        let live = queue.front().map_or(Duration::ZERO, |w| {
            now.saturating_duration_since(w.enqueued_at)
        });
        live.max(queue.expired_sojourn().unwrap_or(Duration::ZERO))
    }

    fn stall_sojourn(&self, priority: Priority, now: Instant) -> Duration {
        let high = self.queue_sojourn(Priority::High, now);
        match priority {
            Priority::High => high,
            Priority::Normal => high.max(self.queue_sojourn(Priority::Normal, now)),
        }
    }

    fn track_active_permit(
        &mut self,
        id: u64,
        priority: Priority,
        bytes: u64,
        timing: Option<PermitTiming>,
        now: Instant,
    ) -> Option<Instant> {
        let idx = priority.index();
        let effective_timing = timing.or_else(|| {
            self.baseline_hold[idx].map(|hold| PermitTiming {
                expected_hold: hold,
                overdue_after: hold
                    .saturating_mul(UNTIMED_OVERDUE_MULTIPLIER)
                    .max(MIN_EXPECTED_HOLD),
            })
        });
        effective_timing.and_then(|timing| {
            let expected_hold = timing.expected_hold.max(MIN_EXPECTED_HOLD);
            let overdue_after = timing.overdue_after.max(expected_hold);
            let overdue_at = now.checked_add(overdue_after)?;
            let finish_at = now.checked_add(expected_hold)?;
            let hold_secs = expected_hold.as_secs_f64();
            let active = ActivePermit {
                priority,
                bytes,
                acquired_at: now,
                expected_hold,
                finish_at,
            };
            self.healthy_permits.insert((overdue_at, id), active);
            if bytes > 0 {
                self.healthy_by_finish
                    .insert((finish_at, id), (priority, bytes));
            }
            self.healthy_count[idx] += 1;
            self.healthy_bytes[idx] += bytes;
            self.healthy_req_rate[idx] += 1.0 / hold_secs;
            self.healthy_byte_rate[idx] += bytes as f64 / hold_secs;
            Some(overdue_at)
        })
    }

    fn remove_timed_permit(&mut self, token: PermitToken) {
        let Some(overdue_at) = token.overdue_at else {
            return;
        };
        let idx = token.priority.index();
        if let Some(permit) = self.healthy_permits.remove(&(overdue_at, token.id)) {
            if permit.bytes > 0 {
                let removed = self.healthy_by_finish.remove(&(permit.finish_at, token.id));
                debug_assert_eq!(removed, Some((permit.priority, permit.bytes)));
            }
            let hold_secs = permit.expected_hold.as_secs_f64();
            self.healthy_count[idx] -= 1;
            self.healthy_bytes[idx] -= permit.bytes;
            if self.healthy_count[idx] == 0 {
                self.healthy_req_rate[idx] = 0.0;
                self.healthy_byte_rate[idx] = 0.0;
            } else {
                self.healthy_req_rate[idx] =
                    (self.healthy_req_rate[idx] - 1.0 / hold_secs).max(0.0);
                self.healthy_byte_rate[idx] =
                    (self.healthy_byte_rate[idx] - permit.bytes as f64 / hold_secs).max(0.0);
            }
        } else {
            let permit = self
                .overdue_permits
                .remove(&(token.acquired_at, token.id))
                .expect("timed permit must be in healthy or overdue set");
            let hold_secs = permit.expected_hold.as_secs_f64();
            self.overdue_count[idx] -= 1;
            self.overdue_bytes[idx] -= permit.bytes;
            if self.overdue_count[idx] == 0 {
                self.overdue_req_rate[idx] = 0.0;
                self.overdue_byte_rate[idx] = 0.0;
            } else {
                self.overdue_req_rate[idx] =
                    (self.overdue_req_rate[idx] - 1.0 / hold_secs).max(0.0);
                self.overdue_byte_rate[idx] =
                    (self.overdue_byte_rate[idx] - permit.bytes as f64 / hold_secs).max(0.0);
            }
        }
    }

    fn sweep_overdue_if_sojourn(&mut self, now: Instant) {
        let has_expired_sojourn = self.queues[Priority::High.index()]
            .expired_sojourn()
            .is_some()
            || self.queues[Priority::Normal.index()]
                .expired_sojourn()
                .is_some();
        if has_expired_sojourn {
            self.sweep_overdue(now);
        }
    }

    /// Reserves capacity in standby mode (holding slots/bytes without aging until
    /// [`Self::activate`] starts service timing).
    fn reserve(&mut self, priority: Priority, bytes: u64, now: Instant) -> PermitToken {
        let idx = priority.index();
        self.reserved_bytes[idx] += bytes;
        self.reserved_requests[idx] += 1;
        self.standby_bytes[idx] += bytes;
        self.standby_requests[idx] += 1;
        let id = self.next_permit_id;
        self.next_permit_id += 1;
        PermitToken {
            id,
            priority,
            bytes,
            acquired_at: now,
            overdue_at: None,
            from_model: false,
            standby: true,
        }
    }

    fn try_reserve(
        &mut self,
        priority: Priority,
        bytes: u64,
        caps: Caps,
        now: Instant,
    ) -> Option<PermitToken> {
        if !self.has_headroom(priority, bytes, caps) {
            return None;
        }
        Some(self.reserve(priority, bytes, now))
    }

    /// Reserves capacity as an active permit immediately at `now` so woken queue grants keep
    /// contributing live throughput before their tasks are polled.
    fn reserve_active(
        &mut self,
        priority: Priority,
        bytes: u64,
        timing: Option<PermitTiming>,
        now: Instant,
    ) -> PermitToken {
        let idx = priority.index();
        self.reserved_bytes[idx] += bytes;
        self.reserved_requests[idx] += 1;
        let id = self.next_permit_id;
        self.next_permit_id += 1;
        let overdue_at = self.track_active_permit(id, priority, bytes, timing, now);
        PermitToken {
            id,
            priority,
            bytes,
            acquired_at: now,
            overdue_at,
            from_model: timing.is_some(),
            standby: false,
        }
    }

    fn try_reserve_active(
        &mut self,
        priority: Priority,
        bytes: u64,
        timing: Option<PermitTiming>,
        caps: Caps,
        now: Instant,
    ) -> Option<PermitToken> {
        if !self.has_headroom(priority, bytes, caps) {
            return None;
        }
        Some(self.reserve_active(priority, bytes, timing, now))
    }

    /// Transitions a pre-reserved standby permit into an active permit starting at `now`, or
    /// refreshes an already-active permit's clock (e.g. a queued grant after oneshot poll lag)
    /// with the selected replica's `timing` (or untimed fallback if `None`).
    fn activate(&mut self, token: &mut PermitToken, timing: Option<PermitTiming>, now: Instant) {
        let idx = token.priority.index();
        let was_overdue = if token.standby {
            self.standby_requests[idx] -= 1;
            self.standby_bytes[idx] -= token.bytes;
            token.standby = false;
            false
        } else {
            let prev_overdue = self.overdue_count[idx];
            self.remove_timed_permit(*token);
            self.overdue_count[idx] < prev_overdue
        };
        token.acquired_at = now;
        token.from_model = timing.is_some();
        token.overdue_at =
            self.track_active_permit(token.id, token.priority, token.bytes, timing, now);
        if was_overdue {
            self.sweep_overdue_if_sojourn(now);
            if self.overdue_count[Priority::High.index()] == 0
                && self.overdue_count[Priority::Normal.index()] == 0
            {
                self.queues[Priority::High.index()].clear_expired_sojourn();
                self.queues[Priority::Normal.index()].clear_expired_sojourn();
            }
        }
    }

    fn release(&mut self, token: PermitToken, kind: ReleaseKind, now: Instant) {
        let idx = token.priority.index();
        self.reserved_bytes[idx] -= token.bytes;
        self.reserved_requests[idx] -= 1;
        if token.standby {
            self.standby_requests[idx] -= 1;
            self.standby_bytes[idx] -= token.bytes;
        } else {
            self.remove_timed_permit(token);
        }
        self.sweep_overdue_if_sojourn(now);
        if !token.standby && kind == ReleaseKind::Completed {
            self.queues[idx].clear_expired_sojourn();
            if token.priority == Priority::Normal {
                self.queues[Priority::High.index()].clear_expired_sojourn();
            } else if self.overdue_count[Priority::Normal.index()] == 0 {
                self.queues[Priority::Normal.index()].clear_expired_sojourn();
            }
            if !token.from_model {
                let held = now.saturating_duration_since(token.acquired_at);
                if !held.is_zero() {
                    self.baseline_hold[idx] = Some(match self.baseline_hold[idx] {
                        None => held,
                        Some(prev) => {
                            prev.mul_f64(1.0 - BASELINE_ALPHA) + held.mul_f64(BASELINE_ALPHA)
                        }
                    });
                }
            }
        }
        if self.overdue_count[Priority::High.index()] == 0
            && self.overdue_count[Priority::Normal.index()] == 0
        {
            self.queues[Priority::High.index()].clear_expired_sojourn();
            self.queues[Priority::Normal.index()].clear_expired_sojourn();
        }
    }

    fn lone_healthy_permit(&self, normal_only: bool) -> Option<&ActivePermit> {
        if normal_only {
            self.healthy_permits
                .values()
                .find(|permit| permit.priority == Priority::Normal)
        } else {
            self.healthy_permits.values().next()
        }
    }

    fn oldest_overdue_age(&self, normal_only: bool, now: Instant) -> Duration {
        let oldest = if normal_only {
            self.overdue_permits
                .iter()
                .find(|(_, permit)| permit.priority == Priority::Normal)
        } else {
            self.overdue_permits.first_key_value()
        };
        oldest.map_or(Duration::ZERO, |((acquired_at, _), _)| {
            now.saturating_duration_since(*acquired_at)
        })
    }

    fn active_rates(&self, normal_only: bool) -> ActiveRates {
        let priorities: &[Priority] = if normal_only {
            &[Priority::Normal]
        } else {
            &Priority::ALL
        };
        let mut rates = ActiveRates::default();
        for &p in priorities {
            let i = p.index();
            rates.healthy_count += self.healthy_count[i];
            rates.healthy_req_rate += self.healthy_req_rate[i];
            rates.healthy_byte_rate += self.healthy_byte_rate[i];
            rates.overdue_count += self.overdue_count[i];
            rates.overdue_req_rate += self.overdue_req_rate[i];
            rates.overdue_byte_rate += self.overdue_byte_rate[i];
            rates.untimed_reqs += self.reserved_requests[i]
                - self.healthy_count[i]
                - self.overdue_count[i]
                - self.standby_requests[i];
            rates.untimed_bytes += self.reserved_bytes[i]
                - self.healthy_bytes[i]
                - self.overdue_bytes[i]
                - self.standby_bytes[i];
        }
        if rates.overdue_count == 0 {
            for &p in priorities {
                let i = p.index();
                if let Some(base) = self.baseline_hold[i] {
                    let untimed_reqs = self.reserved_requests[i]
                        - self.healthy_count[i]
                        - self.overdue_count[i]
                        - self.standby_requests[i];
                    if untimed_reqs > 0 {
                        let untimed_bytes = self.reserved_bytes[i]
                            - self.healthy_bytes[i]
                            - self.overdue_bytes[i]
                            - self.standby_bytes[i];
                        let base_secs = base.max(MIN_EXPECTED_HOLD).as_secs_f64();
                        rates.healthy_count += untimed_reqs;
                        rates.healthy_req_rate += f64::from(untimed_reqs) / base_secs;
                        rates.healthy_byte_rate += untimed_bytes as f64 / base_secs;
                        rates.untimed_reqs -= untimed_reqs;
                        rates.untimed_bytes -= untimed_bytes;
                    }
                }
            }
        }
        rates
    }

    fn discrete_byte_wait(
        &self,
        rem_bytes: u64,
        normal_only: bool,
        healthy_byte_rate: f64,
        now: Instant,
    ) -> Duration {
        let mut covered = 0u64;
        let mut last_finish = now;
        let mut walked = false;
        for (&(finish_at, _), &(priority, bytes)) in &self.healthy_by_finish {
            if normal_only && priority != Priority::Normal {
                continue;
            }
            walked = true;
            last_finish = finish_at;
            covered = covered.saturating_add(bytes);
            if covered >= rem_bytes {
                return finish_at.saturating_duration_since(now);
            }
        }
        let remaining = rem_bytes - covered;
        let tail = Duration::try_from_secs_f64(remaining as f64 / healthy_byte_rate)
            .unwrap_or(Duration::MAX);
        if walked {
            last_finish
                .saturating_duration_since(now)
                .saturating_add(tail)
        } else {
            tail
        }
    }

    fn predict_constraint(
        &self,
        needed_reqs: u64,
        needed_bytes: u64,
        normal_only: bool,
        stall_sojourn: Duration,
        policy: WaitPolicy,
        now: Instant,
    ) -> Option<Duration> {
        let rates = self.active_rates(normal_only);
        let req_stalled = needed_reqs > 0 && rates.healthy_req_rate <= 0.0;
        let byte_stalled = needed_bytes > 0 && rates.healthy_byte_rate <= 0.0;

        if !req_stalled && !byte_stalled {
            let mut req_wait = if needed_reqs > 0 {
                Duration::try_from_secs_f64(needed_reqs as f64 / rates.healthy_req_rate)
                    .unwrap_or(Duration::MAX)
            } else {
                Duration::ZERO
            };
            if rates.healthy_count == 1
                && u64::from(rates.untimed_reqs) < needed_reqs
                && let Some(active) = self.lone_healthy_permit(normal_only)
            {
                let elapsed = now
                    .saturating_duration_since(active.acquired_at)
                    .min(active.expected_hold);
                req_wait = req_wait.max(active.expected_hold).saturating_sub(elapsed);
            }
            let mut byte_wait = if needed_bytes > 0 {
                Duration::try_from_secs_f64(needed_bytes as f64 / rates.healthy_byte_rate)
                    .unwrap_or(Duration::MAX)
            } else {
                Duration::ZERO
            };
            let rem_bytes = needed_bytes.saturating_sub(rates.untimed_bytes);
            if rem_bytes > 0 {
                byte_wait = byte_wait.max(self.discrete_byte_wait(
                    rem_bytes,
                    normal_only,
                    rates.healthy_byte_rate,
                    now,
                ));
            }
            let mut wait = req_wait.max(byte_wait);
            if rates.overdue_count > 0 {
                wait = wait.max(stall_sojourn);
            }
            return Some(wait);
        }

        if rates.overdue_count == 0 {
            return None;
        }

        let nominal_wait = rate_wait(
            needed_reqs,
            rates.healthy_req_rate + rates.overdue_req_rate,
            needed_bytes,
            rates.healthy_byte_rate + rates.overdue_byte_rate,
        );

        match policy {
            WaitPolicy::Spill => {
                let oldest_overdue_age = self.oldest_overdue_age(normal_only, now);
                Some(oldest_overdue_age.max(stall_sojourn).max(nominal_wait))
            }
            WaitPolicy::HardShed => Some(stall_sojourn.max(nominal_wait)),
        }
    }

    fn predict_wait(
        &mut self,
        priority: Priority,
        requested_bytes: u64,
        caps: Caps,
        policy: WaitPolicy,
        now: Instant,
    ) -> Option<Duration> {
        self.sweep_overdue(now);

        let high_q = &self.queues[Priority::High.index()];
        let normal_q = &self.queues[Priority::Normal.index()];
        let (shared_ahead_reqs, shared_ahead_bytes) = match priority {
            Priority::High => (u64::from(high_q.len()), high_q.queued_bytes()),
            Priority::Normal => (
                u64::from(high_q.len()) + u64::from(normal_q.len()),
                high_q
                    .queued_bytes()
                    .saturating_add(normal_q.queued_bytes()),
            ),
        };
        let shared_free_reqs = caps
            .max_requests
            .saturating_sub(self.total_reserved_requests());
        let shared_free_bytes = caps.max_bytes.saturating_sub(self.total_reserved_bytes());
        let shared_needed_reqs =
            (shared_ahead_reqs + 1).saturating_sub(u64::from(shared_free_reqs));
        let shared_needed_bytes = shared_ahead_bytes
            .saturating_add(requested_bytes)
            .saturating_sub(shared_free_bytes);

        let has_reserve = priority == Priority::Normal
            && (caps.normal_max_requests < caps.max_requests
                || caps.normal_max_bytes < caps.max_bytes);
        let (norm_needed_reqs, norm_needed_bytes) = if has_reserve {
            let norm_free_reqs = caps
                .normal_max_requests
                .saturating_sub(self.reserved_requests[Priority::Normal.index()]);
            let norm_free_bytes = caps
                .normal_max_bytes
                .saturating_sub(self.reserved_bytes[Priority::Normal.index()]);
            (
                (u64::from(normal_q.len()) + 1).saturating_sub(u64::from(norm_free_reqs)),
                normal_q
                    .queued_bytes()
                    .saturating_add(requested_bytes)
                    .saturating_sub(norm_free_bytes),
            )
        } else {
            (0, 0)
        };

        let shared_binding = shared_needed_reqs > 0 || shared_needed_bytes > 0;
        let norm_binding = norm_needed_reqs > 0 || norm_needed_bytes > 0;
        if !shared_binding && !norm_binding {
            return Some(Duration::ZERO);
        }

        let shared_wait = shared_binding.then(|| {
            let sojourn = self.stall_sojourn(priority, now);
            self.predict_constraint(
                shared_needed_reqs,
                shared_needed_bytes,
                false,
                sojourn,
                policy,
                now,
            )
        });
        let norm_wait = norm_binding.then(|| {
            let sojourn = self.queue_sojourn(Priority::Normal, now);
            self.predict_constraint(
                norm_needed_reqs,
                norm_needed_bytes,
                true,
                sojourn,
                policy,
                now,
            )
        });

        match (shared_wait.flatten(), norm_wait.flatten()) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    fn headroom(
        &mut self,
        priority: Priority,
        bytes: u64,
        caps: Caps,
        policy: WaitPolicy,
        now: Instant,
    ) -> ReplicaHeadroom {
        let has_headroom =
            bytes <= caps.limit_bytes(priority) && self.has_headroom(priority, bytes, caps);
        let head_wait = self.head_wait(priority, now);
        let predicted_wait = if has_headroom {
            None
        } else {
            self.predict_wait(priority, bytes, caps, policy, now)
        };
        ReplicaHeadroom {
            has_headroom,
            active: self.total_reserved_requests(),
            waiting: self.queues[priority.index()].len(),
            predicted_wait,
            head_wait,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "single atomic enqueue check combining policy, timing, and paired metadata"
    )]
    fn try_enqueue_waiter(
        &mut self,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        standing_wait_cap: Option<Duration>,
        timing: Option<PermitTiming>,
        caps: Caps,
        policy: WaitPolicy,
        now: Instant,
        paired_global: Option<(Priority, u64)>,
    ) -> Result<(u64, oneshot::Receiver<WaitGrant>, Instant), DownloadError> {
        self.sweep_overdue(now);
        let has_overdue = self.overdue_count[Priority::High.index()]
            + self.overdue_count[Priority::Normal.index()]
            > 0;
        let queue_standing = |p: Priority| {
            let queue = &self.queues[p.index()];
            (has_overdue
                && queue
                    .expired_sojourn()
                    .is_some_and(|sojourn| sojourn >= BURST_WINDOW))
                || queue.formed_at().is_some_and(|formed_at| {
                    now.saturating_duration_since(formed_at) >= BURST_WINDOW
                })
        };
        let latest_start = if let Some(expected) = standing_wait_cap {
            let standing = match priority {
                Priority::High => queue_standing(Priority::High),
                Priority::Normal => {
                    queue_standing(Priority::High) || queue_standing(Priority::Normal)
                }
            };
            match now.checked_add(expected.max(MIN_WAIT)) {
                Some(patience) if standing => latest_start.min(patience),
                _ => latest_start,
            }
        } else {
            latest_start
        };
        let predicted = self
            .predict_wait(priority, bytes, caps, policy, now)
            .unwrap_or_else(|| self.head_wait(priority, now));
        if now
            .checked_add(predicted)
            .is_none_or(|eta| eta >= latest_start)
        {
            return Err(DownloadError::AdmissionTimeout);
        }
        let (id, rx) = self.queues[priority.index()].enqueue(
            bytes,
            now,
            latest_start,
            timing,
            standing_wait_cap.is_some(),
            paired_global,
        );
        Ok((id, rx, latest_start))
    }

    #[cfg(test)]
    fn assert_rate_match(
        label: &str,
        count: u32,
        req_rate: f64,
        byte_rate: f64,
        exp_req: f64,
        exp_byte: f64,
    ) {
        if count == 0 {
            assert_eq!(req_rate, 0.0, "{label} req_rate must be 0");
            assert_eq!(byte_rate, 0.0, "{label} byte_rate must be 0");
        } else {
            let req_tol = exp_req.abs() * 1e-6 + 1e-6;
            let byte_tol = exp_byte.abs() * 1e-6 + 1e-6;
            assert!(
                (req_rate - exp_req).abs() <= req_tol,
                "{label} req_rate drift: {req_rate} vs {exp_req}"
            );
            assert!(
                (byte_rate - exp_byte).abs() <= byte_tol,
                "{label} byte_rate drift: {byte_rate} vs {exp_byte}"
            );
        }
    }

    #[cfg(test)]
    fn assert_invariants(&self, caps: Caps) {
        assert!(self.total_reserved_requests() <= caps.max_requests);
        assert!(self.total_reserved_bytes() <= caps.max_bytes);
        assert!(self.reserved_requests[Priority::Normal.index()] <= caps.normal_max_requests);
        assert!(self.reserved_bytes[Priority::Normal.index()] <= caps.normal_max_bytes);

        let tally = |map: &BTreeMap<(Instant, u64), ActivePermit>| {
            let mut count = [0u32; Priority::COUNT];
            let mut bytes = [0u64; Priority::COUNT];
            let mut req_rate = [0.0f64; Priority::COUNT];
            let mut byte_rate = [0.0f64; Priority::COUNT];
            for permit in map.values() {
                let i = permit.priority.index();
                let secs = permit.expected_hold.as_secs_f64();
                count[i] += 1;
                bytes[i] += permit.bytes;
                req_rate[i] += 1.0 / secs;
                byte_rate[i] += permit.bytes as f64 / secs;
            }
            (count, bytes, req_rate, byte_rate)
        };

        let (h_cnt, h_bytes, h_req, h_byte) = tally(&self.healthy_permits);
        let (o_cnt, o_bytes, o_req, o_byte) = tally(&self.overdue_permits);
        assert_eq!(
            self.healthy_permits.len(),
            (self.healthy_count[0] + self.healthy_count[1]) as usize
        );
        assert_eq!(
            self.healthy_by_finish.len(),
            self.healthy_permits
                .values()
                .filter(|permit| permit.bytes > 0)
                .count()
        );
        for (&(_, id), permit) in &self.healthy_permits {
            let expected = (permit.bytes > 0).then_some((permit.priority, permit.bytes));
            assert_eq!(
                self.healthy_by_finish.get(&(permit.finish_at, id)).copied(),
                expected,
                "healthy_by_finish out of sync with healthy_permits"
            );
        }
        assert_eq!(
            self.overdue_permits.len(),
            (self.overdue_count[0] + self.overdue_count[1]) as usize
        );

        for p in Priority::ALL {
            let i = p.index();
            assert_eq!(self.healthy_count[i], h_cnt[i]);
            assert_eq!(self.healthy_bytes[i], h_bytes[i]);
            assert_eq!(self.overdue_count[i], o_cnt[i]);
            assert_eq!(self.overdue_bytes[i], o_bytes[i]);
            assert!(
                self.healthy_count[i] + self.overdue_count[i] + self.standby_requests[i]
                    <= self.reserved_requests[i]
            );
            assert!(
                self.healthy_bytes[i] + self.overdue_bytes[i] + self.standby_bytes[i]
                    <= self.reserved_bytes[i]
            );
            Self::assert_rate_match(
                "healthy",
                self.healthy_count[i],
                self.healthy_req_rate[i],
                self.healthy_byte_rate[i],
                h_req[i],
                h_byte[i],
            );
            Self::assert_rate_match(
                "overdue",
                self.overdue_count[i],
                self.overdue_req_rate[i],
                self.overdue_byte_rate[i],
                o_req[i],
                o_byte[i],
            );
            self.queues[i].assert_invariants();
        }
        if self.total_reserved_requests() == 0 {
            assert_eq!(self.standby_requests, [0; Priority::COUNT]);
            assert_eq!(self.standby_bytes, [0; Priority::COUNT]);
            if !self.has_waiters() {
                assert!(
                    self.queues[Priority::High.index()]
                        .expired_sojourn()
                        .is_none()
                );
                assert!(
                    self.queues[Priority::Normal.index()]
                        .expired_sojourn()
                        .is_none()
                );
            }
        }
    }
}

#[derive(Debug)]
enum WaitGrant {
    Single(DownloadPermit),
    Both(CopyPermit),
    RetryGlobal,
    Expired,
}

/// Cancel-safe wait guard: if dropped before receiving an outcome, removes the waiter under lock,
/// closes `rx` outside locks (dropping any concurrently delivered unconsumed permit cleanly),
/// delivers downstream wakes, and drops the removed waiter entry outside locks.
struct WaitGuard<'a> {
    admission: &'a Arc<DownloadAdmission>,
    priority: Priority,
    id: u64,
    rx: Option<oneshot::Receiver<WaitGrant>>,
    active: bool,
}

impl<'a> WaitGuard<'a> {
    fn new(
        admission: &'a Arc<DownloadAdmission>,
        priority: Priority,
        id: u64,
        rx: oneshot::Receiver<WaitGrant>,
    ) -> Self {
        Self {
            admission,
            priority,
            id,
            rx: Some(rx),
            active: true,
        }
    }

    async fn wait(mut self, latest_start: Instant) -> Result<WaitGrant, DownloadError> {
        let rx = self.rx.as_mut().expect("receiver present while waiting");
        let grant = match timeout_at(latest_start, rx).await {
            Ok(Ok(WaitGrant::Expired) | Err(_)) => {
                self.active = false;
                #[cfg(all(test, feature = "s3"))]
                super::simulation::record_queued_admission_timeout();
                return Err(DownloadError::AdmissionTimeout);
            }
            Err(_) => {
                #[cfg(all(test, feature = "s3"))]
                super::simulation::record_queued_admission_timeout();
                return Err(DownloadError::AdmissionTimeout);
            }
            Ok(Ok(grant)) => grant,
        };
        self.active = false;
        // `timeout_at` polls `rx` before its timer; never accept a permit once `latest_start` has
        // elapsed. Dropping `grant` releases any unstarted standby permit outside locks.
        if Instant::now() >= latest_start {
            drop(grant);
            #[cfg(all(test, feature = "s3"))]
            super::simulation::record_queued_admission_timeout();
            return Err(DownloadError::AdmissionTimeout);
        }
        Ok(grant)
    }
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        let (removed, wakes): (Option<WaiterEntry>, PendingWakes) = if self.active {
            self.active = false;
            let now = Instant::now();
            let mut wakes = PendingWakes::new();
            let removed = if let Some(global) = &self.admission.paired_global {
                let mut g = global.state.lock();
                let mut r = self.admission.state.lock();
                let removed = r.queue_mut(self.priority).remove(self.id, now);
                if removed.is_some() && r.has_waiters() {
                    grant_replica_waiters_locked(
                        global,
                        &mut g,
                        self.admission,
                        &mut r,
                        now,
                        &mut wakes,
                    );
                } else {
                    r.clear_sojourn_if_idle();
                }
                removed
            } else {
                let mut state = self.admission.state.lock();
                let removed = state.queue_mut(self.priority).remove(self.id, now);
                if removed.is_some() && state.has_waiters() {
                    grant_waiters_locked(self.admission, &mut state, now, &mut wakes);
                } else {
                    state.clear_sojourn_if_idle();
                }
                removed
            };
            (removed, wakes)
        } else {
            (None, PendingWakes::new())
        };
        // Close `rx` outside locks first so any concurrently delivered unconsumed permit drops
        // cleanly and `removed.tx` cannot wake a dead waker; deliver downstream wakes before
        // dropping `removed`.
        drop(self.rx.take());
        wakes.deliver();
        drop(removed);
    }
}

/// Directly hands freed capacity to waiters in strict FIFO order per priority (`High` ahead of
/// `Normal`), collecting wakeups into `wakes` without sending under lock.
fn grant_waiters_locked(
    admission: &Arc<DownloadAdmission>,
    state: &mut BudgetState,
    now: Instant,
    wakes: &mut PendingWakes,
) {
    state.evict_expired(now, wakes);
    for priority in [Priority::High, Priority::Normal] {
        if priority == Priority::Normal && !state.queue(Priority::High).is_empty() {
            break;
        }
        loop {
            state.queue_mut(priority).evict_expired(now, wakes);
            let Some(front) = state.queue(priority).front() else {
                break;
            };
            if state.free_requests(priority, admission.caps) == 0
                || front.bytes > state.free_bytes(priority, admission.caps)
            {
                break;
            }
            let Some(waiter) = state.queue_mut(priority).pop_front() else {
                break;
            };
            state.queue_mut(priority).clear_expired_sojourn();
            let token = state.reserve_active(priority, waiter.bytes, waiter.timing, now);
            let permit = DownloadPermit::new(Arc::clone(admission), token);
            wakes.push(waiter.tx, WaitGrant::Single(permit));
        }
    }
    state.clear_sojourn_if_idle();
}

/// Grants freed per-replica capacity while holding both `global` and `replica` locks (in strict
/// `global -> replica` order), collecting wakeups into `wakes` without sending under lock.
fn grant_replica_waiters_locked(
    global: &Arc<DownloadAdmission>,
    g: &mut BudgetState,
    replica: &Arc<DownloadAdmission>,
    r: &mut BudgetState,
    now: Instant,
    wakes: &mut PendingWakes,
) {
    let g_evicted = g.evict_expired(now, wakes);
    loop {
        r.queue_mut(Priority::High).evict_expired(now, wakes);
        let Some(front) = r.queue(Priority::High).front() else {
            break;
        };
        if r.free_requests(Priority::High, replica.caps) == 0
            || front.bytes > r.free_bytes(Priority::High, replica.caps)
        {
            break;
        }
        let Some(waiter) = r.queue_mut(Priority::High).pop_front() else {
            break;
        };
        match waiter.paired_global {
            None => {
                r.queue_mut(Priority::High).clear_expired_sojourn();
                let token = r.reserve_active(Priority::High, waiter.bytes, waiter.timing, now);
                let permit = DownloadPermit::new(Arc::clone(replica), token);
                wakes.push(waiter.tx, WaitGrant::Single(permit));
            }
            Some((priority, g_bytes)) => {
                let high_global_waiting =
                    priority == Priority::Normal && !g.queue(Priority::High).is_empty();
                let global_fits = !high_global_waiting
                    && g.free_requests(priority, global.caps) > 0
                    && g_bytes <= g.free_bytes(priority, global.caps);
                if global_fits {
                    g.queue_mut(priority).clear_expired_sojourn();
                    r.queue_mut(Priority::High).clear_expired_sojourn();
                    let g_token = g.reserve_active(priority, g_bytes, waiter.timing, now);
                    let r_token =
                        r.reserve_active(Priority::High, waiter.bytes, waiter.timing, now);
                    let permit = CopyPermit::paired(
                        Arc::clone(global),
                        g_token,
                        Arc::clone(replica),
                        r_token,
                    );
                    wakes.push(waiter.tx, WaitGrant::Both(permit));
                } else {
                    wakes.push(waiter.tx, WaitGrant::RetryGlobal);
                }
            }
        }
    }
    if g_evicted && g.has_waiters() {
        grant_waiters_locked(global, g, now, wakes);
    }
    r.clear_sojourn_if_idle();
    g.clear_sojourn_if_idle();
}

fn release_paired(
    global: &Arc<DownloadAdmission>,
    global_token: PermitToken,
    replica: &Arc<DownloadAdmission>,
    replica_token: PermitToken,
    kind: ReleaseKind,
) {
    let now = Instant::now();
    let mut wakes = PendingWakes::new();
    {
        let mut g = global.state.lock();
        g.release(global_token, kind, now);
        {
            let mut r = replica.state.lock();
            r.release(replica_token, kind, now);
            if r.has_waiters() {
                grant_replica_waiters_locked(global, &mut g, replica, &mut r, now, &mut wakes);
            }
        }
        if g.has_waiters() {
            grant_waiters_locked(global, &mut g, now, &mut wakes);
        }
    }
    wakes.deliver();
}

#[derive(Debug)]
pub(super) struct DownloadPermit {
    admission: Option<Arc<DownloadAdmission>>,
    token: PermitToken,
    #[cfg(test)]
    completed: bool,
}

impl DownloadPermit {
    fn new(admission: Arc<DownloadAdmission>, token: PermitToken) -> Self {
        Self {
            admission: Some(admission),
            token,
            #[cfg(test)]
            completed: false,
        }
    }

    #[cfg(test)]
    fn activate(&mut self, timing: Option<PermitTiming>) {
        if let Some(admission) = &self.admission {
            let now = Instant::now();
            admission
                .state
                .lock()
                .activate(&mut self.token, timing, now);
        }
    }

    #[cfg(test)]
    fn mark_completed(&mut self) {
        self.completed = true;
    }

    fn into_parts(mut self) -> (Arc<DownloadAdmission>, PermitToken) {
        let admission = self.admission.take().expect("permit already consumed");
        (admission, self.token)
    }
}

impl Drop for DownloadPermit {
    fn drop(&mut self) {
        if let Some(admission) = self.admission.take() {
            #[cfg(test)]
            let kind = if self.completed {
                ReleaseKind::Completed
            } else {
                ReleaseKind::Incomplete
            };
            #[cfg(not(test))]
            let kind = ReleaseKind::Incomplete;
            admission.release(self.token, kind);
        }
    }
}

#[derive(Debug)]
pub(super) struct DownloadAdmission {
    caps: Caps,
    paired_global: Option<Arc<DownloadAdmission>>,
    state: Mutex<BudgetState>,
}

impl DownloadAdmission {
    fn from_caps(caps: Caps, paired_global: Option<Arc<DownloadAdmission>>) -> Arc<Self> {
        Arc::new(Self {
            caps,
            paired_global,
            state: Mutex::new(BudgetState::default()),
        })
    }

    pub(super) fn new(limits: DownloadLimits) -> Arc<Self> {
        Self::from_caps(
            Caps {
                max_bytes: limits.max_inflight_bytes,
                normal_max_bytes: limits.normal_max_bytes(),
                max_requests: limits.max_inflight_requests,
                normal_max_requests: limits.normal_max_requests(),
            },
            None,
        )
    }

    pub(super) fn memory_stats(&self) -> [(Priority, u64, u64); Priority::COUNT] {
        let reserved = self.state.lock().reserved_bytes_all();
        Priority::ALL.map(|priority| {
            (
                priority,
                reserved[priority.index()],
                self.caps.limit_bytes(priority),
            )
        })
    }

    pub(super) fn headroom(self: &Arc<Self>, priority: Priority, bytes: u64) -> ReplicaHeadroom {
        let now = Instant::now();
        let mut wakes = PendingWakes::new();
        let mut needs_paired_grant = false;
        let headroom = {
            let mut state = self.state.lock();
            let evicted = state.evict_expired(now, &mut wakes);
            if evicted && state.has_waiters() {
                if self.paired_global.is_some() {
                    needs_paired_grant = true;
                } else {
                    grant_waiters_locked(self, &mut state, now, &mut wakes);
                }
            }
            state.headroom(priority, bytes, self.caps, WaitPolicy::Spill, now)
        };
        wakes.deliver();
        if needs_paired_grant && let Some(global) = &self.paired_global {
            let mut paired_wakes = PendingWakes::new();
            let updated = {
                let mut g = global.state.lock();
                let mut r = self.state.lock();
                grant_replica_waiters_locked(global, &mut g, self, &mut r, now, &mut paired_wakes);
                r.headroom(priority, bytes, self.caps, WaitPolicy::Spill, now)
            };
            paired_wakes.deliver();
            return updated;
        }
        headroom
    }

    fn admission_metrics(&self, priority: Priority, track_bytes: bool) -> ReplicaAdmissionMetrics {
        let state = self.state.lock();
        ReplicaAdmissionMetrics {
            inflight_requests: state.reserved_requests_for(priority),
            inflight_bytes: track_bytes.then_some(state.reserved_bytes_for(priority)),
            waiting: state.queue(priority).len(),
        }
    }

    #[cfg(test)]
    fn reserved_bytes(&self, priority: Priority) -> u64 {
        self.state.lock().reserved_bytes_for(priority)
    }

    fn release(self: &Arc<Self>, token: PermitToken, kind: ReleaseKind) {
        let now = Instant::now();
        let mut wakes = PendingWakes::new();
        if let Some(global) = &self.paired_global {
            let mut g = global.state.lock();
            let mut r = self.state.lock();
            r.release(token, kind, now);
            if r.has_waiters() {
                grant_replica_waiters_locked(global, &mut g, self, &mut r, now, &mut wakes);
            }
        } else {
            let mut state = self.state.lock();
            state.release(token, kind, now);
            if state.has_waiters() {
                grant_waiters_locked(self, &mut state, now, &mut wakes);
            }
        }
        wakes.deliver();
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
    /// `latest_start` under `WaitPolicy::HardShed`. When `expected` is `Some`, a standing queue
    /// (older than `BURST_WINDOW`) caps waits to `expected.max(MIN_WAIT)` so copies are not
    /// delayed behind sustained global overload.
    #[cfg(test)]
    pub(super) async fn acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
    ) -> Result<DownloadPermit, DownloadError> {
        self.acquire_with_timing(
            priority,
            bytes,
            latest_start,
            expected,
            None,
            WaitPolicy::HardShed,
        )
        .await
    }

    async fn acquire_permit(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
        timing: Option<PermitTiming>,
        policy: WaitPolicy,
    ) -> Result<DownloadPermit, DownloadError> {
        self.check_fits(priority, bytes)?;
        let now = Instant::now();
        let mut wakes = PendingWakes::new();
        let outcome = {
            let mut state = self.state.lock();
            if state.has_waiters() {
                grant_waiters_locked(self, &mut state, now, &mut wakes);
            }
            if let Some(token) = state.try_reserve_active(priority, bytes, timing, self.caps, now) {
                Ok(Ok(DownloadPermit::new(Arc::clone(self), token)))
            } else {
                state
                    .try_enqueue_waiter(
                        priority,
                        bytes,
                        latest_start,
                        expected,
                        timing,
                        self.caps,
                        policy,
                        now,
                        None,
                    )
                    .map(Err)
            }
        };
        wakes.deliver();
        let (waiter_id, rx, latest_start) = match outcome? {
            Ok(permit) => return Ok(permit),
            Err(queued) => queued,
        };

        let grant = WaitGuard::new(self, priority, waiter_id, rx)
            .wait(latest_start)
            .await?;
        match grant {
            WaitGrant::Single(permit) => Ok(permit),
            WaitGrant::Both(_) | WaitGrant::RetryGlobal | WaitGrant::Expired => {
                unreachable!("unpaired waiter expects single permit grant")
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn acquire_with_timing(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        latest_start: Instant,
        expected: Option<Duration>,
        timing: Option<PermitTiming>,
        policy: WaitPolicy,
    ) -> Result<DownloadPermit, DownloadError> {
        let mut permit = self
            .acquire_permit(priority, bytes, latest_start, expected, timing, policy)
            .await?;
        permit.activate(timing);
        permit.mark_completed();
        Ok(permit)
    }

    #[cfg(test)]
    pub(super) fn try_acquire(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
    ) -> Option<DownloadPermit> {
        self.try_acquire_with_timing(priority, bytes, None)
    }

    #[cfg(test)]
    pub(super) fn try_acquire_with_timing(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
        timing: Option<PermitTiming>,
    ) -> Option<DownloadPermit> {
        let mut permit = self.try_reserve_standby(priority, bytes)?;
        permit.activate(timing);
        permit.mark_completed();
        Some(permit)
    }

    fn try_reserve_standby(
        self: &Arc<Self>,
        priority: Priority,
        bytes: u64,
    ) -> Option<DownloadPermit> {
        if bytes > self.caps.limit_bytes(priority) {
            return None;
        }
        let make_permit = |token| DownloadPermit::new(Arc::clone(self), token);
        let now = Instant::now();
        let mut wakes = PendingWakes::new();
        let mut needs_paired_grant = false;
        let permit = {
            let mut state = self.state.lock();
            if state.has_waiters() {
                if self.paired_global.is_some() {
                    let evicted = state.evict_expired(now, &mut wakes);
                    if evicted && state.has_waiters() {
                        needs_paired_grant = true;
                    }
                } else {
                    grant_waiters_locked(self, &mut state, now, &mut wakes);
                }
            }
            if needs_paired_grant {
                None
            } else {
                state
                    .try_reserve(priority, bytes, self.caps, now)
                    .map(make_permit)
            }
        };
        wakes.deliver();
        if needs_paired_grant && let Some(global) = &self.paired_global {
            let mut paired_wakes = PendingWakes::new();
            let permit = {
                let mut g = global.state.lock();
                let mut r = self.state.lock();
                grant_replica_waiters_locked(global, &mut g, self, &mut r, now, &mut paired_wakes);
                r.try_reserve(priority, bytes, self.caps, now)
                    .map(make_permit)
            };
            paired_wakes.deliver();
            return permit;
        }
        permit
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReplicaHeadroom {
    pub has_headroom: bool,
    pub active: u32,
    pub waiting: u32,
    pub predicted_wait: Option<Duration>,
    pub head_wait: Duration,
}

impl Default for ReplicaHeadroom {
    fn default() -> Self {
        Self {
            has_headroom: true,
            active: 0,
            waiting: 0,
            predicted_wait: None,
            head_wait: Duration::ZERO,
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
    caps: Caps,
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
            caps: Caps {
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
                head_wait: Duration::ZERO,
            };
        }
        let budget = self
            .by_replica
            .get(replica)
            .map(|entry| Arc::clone(entry.value()));
        budget.map_or_else(ReplicaHeadroom::default, |budget| {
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

    pub(super) fn try_reserve_standby(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
    ) -> Option<DownloadPermit> {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return None;
        }
        self.budget(replica)
            .try_reserve_standby(Priority::High, charge)
    }

    #[cfg(test)]
    pub(super) fn try_acquire_with_timing(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
        timing: Option<PermitTiming>,
    ) -> Option<DownloadPermit> {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return None;
        }
        self.budget(replica)
            .try_acquire_with_timing(Priority::High, charge, timing)
    }

    #[cfg(test)]
    pub(super) fn try_acquire(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
    ) -> Option<DownloadPermit> {
        self.try_acquire_with_timing(replica, body_bytes, None)
    }

    #[cfg(test)]
    pub(super) async fn acquire(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
        latest_start: Instant,
    ) -> Result<DownloadPermit, DownloadError> {
        self.acquire_with_timing(replica, body_bytes, latest_start, None, WaitPolicy::Spill)
            .await
    }

    #[cfg(test)]
    pub(super) async fn acquire_with_timing(
        &self,
        replica: &ReplicaName,
        body_bytes: u64,
        latest_start: Instant,
        timing: Option<PermitTiming>,
        policy: WaitPolicy,
    ) -> Result<DownloadPermit, DownloadError> {
        let charge = self.charge(body_bytes);
        if charge > self.caps.max_bytes {
            return Err(DownloadError::AdmissionExhausted {
                requested_bytes: charge,
                limit_bytes: self.caps.max_bytes,
            });
        }
        self.budget(replica)
            .acquire_with_timing(Priority::High, charge, latest_start, None, timing, policy)
            .await
    }
}

/// Combined admission permits held for the lifetime of an active backend copy.
///
/// Releasing a paired permit coordinates `global -> replica` lock order so waiting per-replica
/// copies receive both permits atomically without ping-ponging between the two queues.
#[derive(Debug)]
pub(super) struct CopyPermit {
    global: Arc<DownloadAdmission>,
    global_token: PermitToken,
    replica: Option<(Arc<DownloadAdmission>, PermitToken)>,
    completed: bool,
}

impl CopyPermit {
    pub(super) fn from_global(permit: DownloadPermit) -> Self {
        let (global, global_token) = permit.into_parts();
        Self {
            global,
            global_token,
            replica: None,
            completed: false,
        }
    }

    fn paired(
        global: Arc<DownloadAdmission>,
        global_token: PermitToken,
        replica: Arc<DownloadAdmission>,
        replica_token: PermitToken,
    ) -> Self {
        Self {
            global,
            global_token,
            replica: Some((replica, replica_token)),
            completed: false,
        }
    }

    /// Starts service timing for a standby permit, or refreshes an already-active queued grant's
    /// clock at execution start with the selected replica's `timing`.
    pub(super) fn activate(&mut self, timing: Option<PermitTiming>) {
        let now = Instant::now();
        let mut g = self.global.state.lock();
        g.activate(&mut self.global_token, timing, now);
        if let Some((replica, replica_token)) = &mut self.replica {
            let mut r = replica.state.lock();
            r.activate(replica_token, timing, now);
        }
    }

    /// Marks the backend copy as completed so release can train `baseline_hold` (if untimed) and
    /// clear stall sojourn. Cancelled, failed, credit-denied, or unstarted permits leave this
    /// `false`.
    pub(super) fn mark_completed(&mut self) {
        self.completed = true;
    }

    pub(super) fn swap_replica(&mut self, new_replica: Option<DownloadPermit>) {
        let old = self.replica.take();
        self.replica = new_replica.map(DownloadPermit::into_parts);
        if let Some((old_replica, old_token)) = old {
            old_replica.release(old_token, ReleaseKind::Incomplete);
        }
    }
}

impl Drop for CopyPermit {
    fn drop(&mut self) {
        let kind = if self.completed {
            ReleaseKind::Completed
        } else {
            ReleaseKind::Incomplete
        };
        if let Some((replica, replica_token)) = self.replica.take() {
            release_paired(
                &self.global,
                self.global_token,
                &replica,
                replica_token,
                kind,
            );
        } else {
            self.global.release(self.global_token, kind);
        }
    }
}

#[cfg(test)]
pub(super) fn try_acquire_copy(
    global: &Arc<DownloadAdmission>,
    priority: Priority,
    replica_admission: Option<&ReplicaAdmission>,
    replica: &ReplicaName,
    body_bytes: u64,
    timing: Option<PermitTiming>,
) -> TryAcquireCopy {
    match try_reserve_copy(global, priority, replica_admission, replica, body_bytes) {
        TryAcquireCopy::Acquired(mut permit) => {
            permit.activate(timing);
            permit.mark_completed();
            TryAcquireCopy::Acquired(permit)
        }
        other => other,
    }
}

/// Immediately reserves global and optional per-replica capacity in standby mode without aging
/// until [`CopyPermit::activate`] runs at execution start. Dropping before completion (unused
/// backup, denied hedge/retry credit, or cancelled/failed copy) releases capacity without
/// perturbing `baseline_hold`.
pub(super) fn try_reserve_copy(
    global: &Arc<DownloadAdmission>,
    priority: Priority,
    replica_admission: Option<&ReplicaAdmission>,
    replica: &ReplicaName,
    body_bytes: u64,
) -> TryAcquireCopy {
    let Some(replica_admission) = replica_admission else {
        return match global.try_reserve_standby(priority, body_bytes) {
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
    let now = Instant::now();
    let mut wakes = PendingWakes::new();
    let result = {
        let mut g = global.state.lock();
        if g.has_waiters() {
            grant_waiters_locked(global, &mut g, now, &mut wakes);
        }
        if g.has_headroom(priority, body_bytes, global.caps) {
            let mut r = replica_budget.state.lock();
            if r.has_waiters() {
                grant_replica_waiters_locked(
                    global,
                    &mut g,
                    &replica_budget,
                    &mut r,
                    now,
                    &mut wakes,
                );
            }
            if !g.has_headroom(priority, body_bytes, global.caps) {
                TryAcquireCopy::GlobalFull
            } else if !r.has_headroom(Priority::High, charge, replica_budget.caps) {
                TryAcquireCopy::ReplicaFull
            } else {
                let g_token = g.reserve(priority, body_bytes, now);
                let r_token = r.reserve(Priority::High, charge, now);
                TryAcquireCopy::Acquired(CopyPermit::paired(
                    Arc::clone(global),
                    g_token,
                    Arc::clone(&replica_budget),
                    r_token,
                ))
            }
        } else {
            TryAcquireCopy::GlobalFull
        }
    };
    wakes.deliver();
    result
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
    reason = "shared per-replica enqueue helper for step_acquire_copy"
)]
fn enqueue_replica_waiter_locked(
    r: &mut BudgetState,
    replica_caps: Caps,
    priority: Priority,
    body_bytes: u64,
    charge: u64,
    latest_start: Instant,
    replica_patience: Duration,
    timing: Option<PermitTiming>,
    replica_policy: WaitPolicy,
    now: Instant,
) -> Result<AcquireStep, AcquireError> {
    let replica_latest_start = replica_wait_deadline(now, latest_start, replica_patience);
    r.try_enqueue_waiter(
        Priority::High,
        charge,
        replica_latest_start,
        None,
        timing,
        replica_caps,
        replica_policy,
        now,
        Some((priority, body_bytes)),
    )
    .map(|(id, rx, deadline)| AcquireStep::WaitReplica(id, rx, deadline))
    .map_err(|_| AcquireError::ReplicaTimeout { queued: false })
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
    timing: Option<PermitTiming>,
    replica_policy: WaitPolicy,
    queued_global: Option<DownloadPermit>,
) -> Result<AcquireStep, AcquireError> {
    let now = Instant::now();
    let mut wakes = PendingWakes::new();
    let step = {
        let mut g = global.state.lock();
        let mut r = replica_budget.state.lock();
        if r.has_waiters() {
            grant_replica_waiters_locked(global, &mut g, replica_budget, &mut r, now, &mut wakes);
        }
        if g.has_waiters() {
            grant_waiters_locked(global, &mut g, now, &mut wakes);
        }
        if let Some(global_permit) = queued_global {
            if let Some(r_token) =
                r.try_reserve_active(Priority::High, charge, timing, replica_budget.caps, now)
            {
                let (global, g_token) = global_permit.into_parts();
                Ok(AcquireStep::Acquired(CopyPermit::paired(
                    global,
                    g_token,
                    Arc::clone(replica_budget),
                    r_token,
                )))
            } else {
                let enqueued = enqueue_replica_waiter_locked(
                    &mut r,
                    replica_budget.caps,
                    priority,
                    body_bytes,
                    charge,
                    latest_start,
                    replica_patience,
                    timing,
                    replica_policy,
                    now,
                );
                let (_, g_token) = global_permit.into_parts();
                g.release(g_token, ReleaseKind::Incomplete, now);
                drop(r);
                if g.has_waiters() {
                    grant_waiters_locked(global, &mut g, now, &mut wakes);
                }
                enqueued
            }
        } else if g.has_headroom(priority, body_bytes, global.caps) {
            if r.has_headroom(Priority::High, charge, replica_budget.caps) {
                let g_token = g.reserve_active(priority, body_bytes, timing, now);
                let r_token = r.reserve_active(Priority::High, charge, timing, now);
                Ok(AcquireStep::Acquired(CopyPermit::paired(
                    Arc::clone(global),
                    g_token,
                    Arc::clone(replica_budget),
                    r_token,
                )))
            } else {
                enqueue_replica_waiter_locked(
                    &mut r,
                    replica_budget.caps,
                    priority,
                    body_bytes,
                    charge,
                    latest_start,
                    replica_patience,
                    timing,
                    replica_policy,
                    now,
                )
            }
        } else {
            drop(r);
            g.try_enqueue_waiter(
                priority,
                body_bytes,
                latest_start,
                Some(allowance),
                timing,
                global.caps,
                WaitPolicy::HardShed,
                now,
                None,
            )
            .map(|(id, rx, deadline)| AcquireStep::WaitGlobal(id, rx, deadline))
            .map_err(AcquireError::Download)
        }
    };
    wakes.deliver();
    step
}

fn finish_acquire_error(err: AcquireError, queued_replica: bool, queued_any: bool) -> AcquireError {
    #[cfg(all(test, feature = "s3"))]
    if queued_any
        && matches!(
            err,
            AcquireError::ReplicaTimeout { .. }
                | AcquireError::Download(DownloadError::AdmissionTimeout)
        )
    {
        super::simulation::record_queued_admission_timeout();
    }
    #[cfg(not(all(test, feature = "s3")))]
    let _ = queued_any;
    match err {
        AcquireError::ReplicaTimeout { .. } => AcquireError::ReplicaTimeout {
            queued: queued_replica,
        },
        other @ AcquireError::Download(_) => other,
    }
}

/// Acquires active global and optional per-replica permits (tracking `timing` immediately at
/// grant handoff so woken waves preserve live throughput) without holding either while queued on
/// the other and without livelocking when both queues drain simultaneously. Callers must invoke
/// [`CopyPermit::activate`] when execution starts to refresh the clock and
/// [`CopyPermit::mark_completed`] on completion.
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
    timing: Option<PermitTiming>,
    has_escape_peers: bool,
) -> Result<CopyPermit, AcquireError> {
    global
        .check_fits(priority, body_bytes)
        .map_err(AcquireError::Download)?;
    let Some(replica_admission) = replica_admission else {
        let permit = global
            .acquire_permit(
                priority,
                body_bytes,
                latest_start,
                Some(allowance),
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .map_err(AcquireError::Download)?;
        return Ok(CopyPermit::from_global(permit));
    };
    replica_admission
        .check_fits(body_bytes)
        .map_err(AcquireError::Download)?;
    let replica_budget = replica_admission.budget(replica);
    let charge = replica_admission.charge(body_bytes);
    let (mut replica_patience, replica_policy) = if has_escape_peers {
        (allowance.max(MIN_WAIT), WaitPolicy::Spill)
    } else {
        (allowance.max(FINAL_REPLICA_WAIT_CAP), WaitPolicy::HardShed)
    };
    let mut queued_global: Option<DownloadPermit> = None;
    let mut queued = false;
    let mut queued_any = false;

    loop {
        let step = step_acquire_copy(
            global,
            priority,
            &replica_budget,
            body_bytes,
            charge,
            latest_start,
            allowance,
            replica_patience,
            timing,
            replica_policy,
            queued_global.take(),
        )
        .map_err(|err| finish_acquire_error(err, queued, queued_any))?;

        match step {
            AcquireStep::Acquired(permit) => return Ok(permit),
            AcquireStep::WaitGlobal(id, rx, deadline) => {
                queued_any = true;
                let grant = WaitGuard::new(global, priority, id, rx)
                    .wait(deadline)
                    .await
                    .map_err(AcquireError::Download)?;
                match grant {
                    WaitGrant::Single(permit) => queued_global = Some(permit),
                    WaitGrant::Both(_) | WaitGrant::RetryGlobal | WaitGrant::Expired => {
                        unreachable!("global waiter expects single permit grant")
                    }
                }
            }
            AcquireStep::WaitReplica(id, rx, deadline) => {
                queued = true;
                queued_any = true;
                let queued_at = Instant::now();
                let grant = WaitGuard::new(&replica_budget, Priority::High, id, rx)
                    .wait(deadline)
                    .await
                    .map_err(|error| match error {
                        DownloadError::AdmissionTimeout => AcquireError::ReplicaTimeout { queued },
                        other => AcquireError::Download(other),
                    })?;
                match grant {
                    WaitGrant::Both(permit) => return Ok(permit),
                    WaitGrant::RetryGlobal => {
                        replica_patience = replica_patience.saturating_sub(queued_at.elapsed());
                    }
                    WaitGrant::Single(_) | WaitGrant::Expired => {
                        unreachable!("paired waiter expects paired grant or retry")
                    }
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

    use super::{
        BURST_WINDOW, DownloadAdmission, MIN_WAIT, PermitTiming, ReplicaAdmission, WaitPolicy,
        acquire_copy, try_acquire_copy, try_reserve_copy,
    };
    use crate::{
        object_store::{DownloadError, DownloadLimits, ReplicaLimits},
        types::{Priority, ReplicaName},
    };

    /// An expected latency too long to limit any wait.
    const UNHURRIED: Option<Duration> = Some(Duration::from_secs(60));

    /// Copies hold the only slot for 100 ms; present-state prediction sheds arrivals whose
    /// predicted wait reaches `latest_start` while admitting those that fit.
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
                // Behind one waiting copy and one active permit halfway done, slot frees in 150 ms.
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
    }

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
        // `first` acquires when `held` drops at 50 ms (keeping the queue continuously non-empty
        // since t=0 so it is standing by t=100 ms while `second`'s head_wait is only 50 ms).
        let (first, second, (standing, waited), ()) = tokio::join!(
            async {
                let p = admission
                    .acquire(Priority::Normal, 4, late, expected)
                    .await?;
                sleep(Duration::from_millis(250)).await;
                drop(p);
                Ok::<_, DownloadError>(())
            },
            async {
                sleep(BURST_WINDOW / 2).await;
                admission
                    .acquire(Priority::Normal, 4, late, expected)
                    .await
                    .map(drop)
            },
            async {
                sleep(BURST_WINDOW).await;
                let joined = Instant::now();
                let result = admission.acquire(Priority::Normal, 4, late, expected).await;
                (result, joined.elapsed())
            },
            async {
                sleep(BURST_WINDOW / 2).await;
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
        let slow = Some(PermitTiming {
            expected_hold: Duration::from_millis(600),
            overdue_after: Duration::from_secs(2),
        });
        let high_timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(300),
            overdue_after: Duration::from_secs(2),
        });
        let (n1, n2, h1) = (
            admission
                .try_acquire_with_timing(Priority::Normal, 50, slow)
                .unwrap(),
            admission
                .try_acquire_with_timing(Priority::Normal, 25, slow)
                .unwrap(),
            admission
                .try_acquire_with_timing(Priority::High, 25, high_timing)
                .unwrap(),
        );
        let late = Instant::now() + Duration::from_secs(5);
        let mut normal_waiter = Box::pin(admission.acquire(Priority::Normal, 25, late, UNHURRIED));
        assert!(futures::poll!(normal_waiter.as_mut()).is_pending());
        sleep(BURST_WINDOW + Duration::from_millis(20)).await;

        // At t = 120 ms, h1 finishes in 180 ms (> MIN_WAIT = 100 ms, < 250 ms deadline). High
        // queues without being shed by Normal's standing queue or Normal-only 480 ms wait.
        let mut high_waiter = Box::pin(admission.acquire(
            Priority::High,
            25,
            Instant::now() + Duration::from_millis(250),
            Some(Duration::from_millis(10)),
        ));
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());
        sleep(MIN_WAIT + Duration::from_millis(50)).await;
        assert!(futures::poll!(high_waiter.as_mut()).is_pending());

        // Freeing 25 B fits either waiter; High must beat the earlier-arrived Normal waiter.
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

        assert!(admission.try_acquire(Priority::Normal, 10).is_none());
        let mut small = Box::pin(admission.acquire(Priority::Normal, 10, late, UNHURRIED));
        assert!(futures::poll!(small.as_mut()).is_pending());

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

        assert!(matches!(
            admission.check_fits(81),
            Err(DownloadError::AdmissionExhausted {
                requested_bytes: 101,
                limit_bytes: 100
            })
        ));
        assert!(admission.try_acquire(&r0, 81).is_none());

        let p0 = admission.try_acquire(&r0, 40).unwrap();
        assert!(admission.headroom(&r1, 40).has_headroom);
        assert!(admission.headroom(&r0, 20).has_headroom);
        assert!(!admission.headroom(&r0, 21).has_headroom);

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

        drop(held);
        assert!(admission.try_acquire(&r0, 8).is_none());
        drop(w1);
        let p2 = w2.await.expect("w2 receives transferred replica slot");
        drop(p2);
        assert!(admission.headroom(&r0, 8).has_headroom);
    }

    #[tokio::test(start_paused = true)]
    async fn paired_global_and_replica_queues_do_not_livelock_and_preserve_fifo() {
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

        let hold_r = try_acquire_copy(&global, Priority::Normal, Some(&ra), &rep_r, 64, None)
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
            None,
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
            None,
            false,
        ));
        assert!(futures::poll!(w_a.as_mut()).is_pending());
        assert!(futures::poll!(w_b.as_mut()).is_pending());

        let hold_s = try_acquire_copy(&global, Priority::Normal, Some(&ra), &rep_s, 64, None)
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
            None,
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
            None,
            false,
        ));
        assert!(futures::poll!(w_c.as_mut()).is_pending());
        assert!(futures::poll!(w_d.as_mut()).is_pending());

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

    #[tokio::test(start_paused = true)]
    async fn clustered_cancellations_and_timeouts_do_not_collapse_wait_prediction() {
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
            Some(std::sync::Arc::clone(&global)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(200),
            overdue_after: Duration::from_millis(500),
        });
        let active: Vec<_> = (0..4)
            .map(|_| {
                try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 16, timing)
                    .into_permit()
                    .unwrap()
            })
            .collect();

        let late = Instant::now() + Duration::from_secs(5);
        let mut waiters: Vec<_> = (0..10)
            .map(|_| Box::pin(ra.acquire_with_timing(&r0, 16, late, timing, WaitPolicy::Spill)))
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }
        sleep(Duration::from_millis(60)).await;
        let head_before = ra.headroom(&r0, 16).head_wait;
        assert_eq!(head_before, Duration::from_millis(60));

        // Cancel 8 non-head waiters in rapid succession (Bug #286 trigger).
        for w in waiters.drain(2..) {
            drop(w);
        }
        // Remaining 2 waiters + 1 arrival across 4 active 200 ms permits -> 3 / 20/s = 150 ms.
        let headroom = ra.headroom(&r0, 16);
        assert_eq!(headroom.waiting, 2);
        assert_eq!(headroom.head_wait, head_before);
        assert_eq!(headroom.predicted_wait, Some(Duration::from_millis(150)));

        // An arrival with 100 ms patience sheds immediately at 0 ms instead of queueing.
        let start = Instant::now();
        let err = ra
            .acquire_with_timing(
                &r0,
                16,
                start + Duration::from_millis(100),
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(start.elapsed(), Duration::ZERO);

        drop(waiters);
        drop(active);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
        global.state.lock().assert_invariants(global.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn spill_vs_hard_shed_policy_asymmetry_on_total_stall_and_blip_recovery() {
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(4),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(50),
            overdue_after: Duration::from_millis(100),
        });
        let stalled: Vec<_> = (0..4)
            .map(|_| {
                try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 16, timing)
                    .into_permit()
                    .unwrap()
            })
            .collect();

        let acquire = |allowance_ms: u64, has_escape_peers: bool| {
            acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &r0,
                16,
                Instant::now() + Duration::from_secs(5),
                Duration::from_millis(allowance_ms),
                timing,
                has_escape_peers,
            )
        };

        // Advance past overdue_after: all 4 permits are overdue -> live_healthy_rate == 0.
        sleep(Duration::from_millis(120)).await;
        assert_eq!(
            ra.headroom(&r0, 16).predicted_wait,
            Some(Duration::from_millis(120))
        );

        // With escape peers (WaitPolicy::Spill), 100 ms escape patience rejects at 0 ms.
        let start = Instant::now();
        let err = acquire(50, true).await.unwrap_err();
        assert!(matches!(
            err,
            super::AcquireError::ReplicaTimeout { queued: false }
        ));
        assert_eq!(start.elapsed(), Duration::ZERO);

        // Final replica (WaitPolicy::HardShed) uses blip-first head_wait floored by nominal wait
        // (50/4 = 12.5 ms), so a recoverable blip queues instead of returning false 503.
        let mut final_w1 = Box::pin(acquire(50, false));
        assert!(futures::poll!(final_w1.as_mut()).is_pending());

        // Once head_wait reaches FINAL_REPLICA_WAIT_CAP (1 s), sustained outage sheds new
        // arrivals immediately at 0 ms.
        let mut long_final = Box::pin(acquire(2_000, false));
        assert!(futures::poll!(long_final.as_mut()).is_pending());
        sleep(Duration::from_secs(1)).await;
        assert!(matches!(
            final_w1.await,
            Err(super::AcquireError::ReplicaTimeout { queued: true })
        ));
        let shed_start = Instant::now();
        let shed_err = acquire(50, false).await.unwrap_err();
        assert!(matches!(
            shed_err,
            super::AcquireError::ReplicaTimeout { queued: false }
        ));
        assert_eq!(shed_start.elapsed(), Duration::ZERO);

        // Completing the stalled permits restores live healthy throughput immediately.
        drop(long_final);
        drop(stalled);
        let fresh: Vec<_> = (0..4)
            .map(|_| {
                try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 16, timing)
                    .into_permit()
                    .unwrap()
            })
            .collect();
        // 4 fresh healthy permits at 50 ms -> predicted wait for 1 arrival = 50/4 = 12.5 ms.
        let recovered = ra.headroom(&r0, 16).predicted_wait.unwrap();
        assert!(
            recovered.abs_diff(Duration::from_micros(12_500)) <= Duration::from_micros(10),
            "post-blip recovery should snap back immediately, got {recovered:?}"
        );
        drop(fresh);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
        global.state.lock().assert_invariants(global.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn partial_stuck_slots_and_uniform_slowdown_reflect_live_capacity() {
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(8),
                ..ReplicaLimits::default()
            },
            None,
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(40),
            overdue_after: Duration::from_millis(80),
        });

        // 6 slots stall at t=0; 2 healthy slots start at t=90 ms.
        let stuck: Vec<_> = (0..6)
            .map(|_| ra.try_acquire_with_timing(&r0, 4, timing).unwrap())
            .collect();
        sleep(Duration::from_millis(90)).await;
        let healthy: Vec<_> = (0..2)
            .map(|_| ra.try_acquire_with_timing(&r0, 4, timing).unwrap())
            .collect();
        sleep(Duration::from_millis(10)).await;

        let late = Instant::now() + Duration::from_secs(5);
        let mut waiters: Vec<_> = (0..4)
            .map(|_| Box::pin(ra.acquire_with_timing(&r0, 4, late, timing, WaitPolicy::Spill)))
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }
        // 5 needed across 2 healthy 40 ms slots -> 100 ms (4x slower than all 8 healthy).
        assert_eq!(
            ra.headroom(&r0, 4).predicted_wait,
            Some(Duration::from_millis(100))
        );

        // Uniform-slowdown regime: 6 overdue + 2 fresh healthy permits while head waiter has waited
        // 150 ms (> 40 ms rate_wait for remaining 2 waiters -> head_wait floors prediction to
        // 150 ms). Once overdue permits recover, the floor clears immediately.
        let mut remaining = waiters.split_off(2);
        sleep(Duration::from_millis(150)).await;
        drop(healthy);
        // Dropping the 2 healthy permits admits the first 2 waiters as fresh healthy permits;
        // remaining[0] is now at the front with head_wait = 150 ms while 6 permits stay overdue.
        let fresh_p0 = waiters.remove(0).await.unwrap();
        let fresh_p1 = waiters.remove(0).await.unwrap();
        assert_eq!(
            ra.headroom(&r0, 4).predicted_wait,
            Some(Duration::from_millis(150))
        );
        // Once all 6 overdue permits finish and refill with healthy ones, overdue_count == 0 and
        // prediction snaps to pure healthy rate: 3 / (8 / 40 ms) = 15 ms.
        drop(stuck);
        let p2 = remaining.remove(0).await.unwrap();
        let p3 = remaining.remove(0).await.unwrap();
        let refilled: Vec<_> = (0..4)
            .map(|_| ra.try_acquire_with_timing(&r0, 4, timing).unwrap())
            .collect();
        let mut fresh_waiter = Box::pin(ra.acquire_with_timing(
            &r0,
            4,
            Instant::now() + Duration::from_secs(5),
            timing,
            WaitPolicy::Spill,
        ));
        assert!(futures::poll!(fresh_waiter.as_mut()).is_pending());
        assert_eq!(
            ra.headroom(&r0, 4).predicted_wait,
            Some(Duration::from_millis(10))
        );
        drop((fresh_waiter, fresh_p0, fresh_p1, p2, p3, refilled));
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn normal_cap_isolation_and_unconsumed_swap_preserve_estimates() {
        let admission = reserved_admission();
        let slow = Some(PermitTiming {
            expected_hold: Duration::from_millis(400),
            overdue_after: Duration::from_secs(2),
        });
        let fast = Some(PermitTiming {
            expected_hold: Duration::from_millis(10),
            overdue_after: Duration::from_millis(50),
        });
        // Normal fills its 75 B reserve with slow 400 ms permits; High holds fast 10 ms permit.
        let n1 = admission
            .try_acquire_with_timing(Priority::Normal, 50, slow)
            .unwrap();
        let n2 = admission
            .try_acquire_with_timing(Priority::Normal, 25, slow)
            .unwrap();
        let h1 = admission
            .try_acquire_with_timing(Priority::High, 25, fast)
            .unwrap();

        // Normal needs 25 B from Normal-only rate (75 B / 0.4 s = 187.5 B/s -> 133.3 ms), NOT
        // diluted by High's 2500 B/s fast permit.
        let normal_wait = admission
            .headroom(Priority::Normal, 25)
            .predicted_wait
            .unwrap();
        assert!(
            normal_wait >= Duration::from_millis(130),
            "normal must use normal-only healthy rate when capped, got {normal_wait:?}"
        );
        // High sees combined rate (2687.5 B/s -> ~9.3 ms).
        let high_wait = admission
            .headroom(Priority::High, 25)
            .predicted_wait
            .unwrap();
        assert!(
            high_wait < Duration::from_millis(20),
            "high uses combined healthy rate, got {high_wait:?}"
        );

        drop((n1, n2, h1));
        admission.state.lock().assert_invariants(admission.caps);

        // swap_replica releases the old replica permit as Incomplete so baseline_hold stays clean.
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(1),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&admission)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let r1 = ReplicaName::new("r1").unwrap();
        let mut copy = try_acquire_copy(&admission, Priority::Normal, Some(&ra), &r0, 10, None)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(500)).await;
        let new_r1 = ra.try_acquire(&r1, 10).unwrap();
        copy.swap_replica(Some(new_r1));
        // Old r0 permit was released Incomplete, so r0 still has no learned baseline_hold.
        let r0_hold = ra.try_acquire(&r0, 10).unwrap();
        assert_eq!(ra.headroom(&r0, 10).predicted_wait, None);
        drop((r0_hold, copy));

        // Strict FIFO mixed-size byte saturation increases smoothly as ahead_bytes crosses the
        // budget cap (no discontinuous fragmentation cliff).
        let mixed = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            max_inflight_requests: 10,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let hold_timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(100),
            overdue_after: Duration::from_secs(1),
        });
        let held = mixed
            .try_acquire_with_timing(Priority::Normal, 60, hold_timing)
            .unwrap();
        let late = Instant::now() + Duration::from_secs(5);
        let mut w1 = Box::pin(mixed.acquire(Priority::Normal, 50, late, UNHURRIED));
        assert!(futures::poll!(w1.as_mut()).is_pending());
        // ahead=50, req=45, free=40 -> needed=55 B at 600 B/s = 91.7 ms
        let below_cap = mixed.headroom(Priority::Normal, 45).predicted_wait.unwrap();
        let mut w2 = Box::pin(mixed.acquire(Priority::Normal, 60, late, UNHURRIED));
        assert!(futures::poll!(w2.as_mut()).is_pending());
        // ahead=110 (> 100 cap), req=10, free=40 -> needed=80 B at 600 B/s = 133.3 ms (smooth!)
        let above_cap = mixed.headroom(Priority::Normal, 10).predicted_wait.unwrap();
        assert!(
            above_cap > below_cap && above_cap < Duration::from_millis(150),
            "expected smooth linear growth across cap, got below={below_cap:?} above={above_cap:?}"
        );
        drop((w1, w2, held));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_front_waiters_are_evicted_and_late_timeout_grants_are_released() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 100,
            max_inflight_requests: 3,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let held = admission.try_acquire(Priority::Normal, 60).unwrap();

        // Queue a 50 B waiter expiring at +50 ms and a 20 B live waiter expiring at +500 ms.
        let expired_dl = Instant::now() + Duration::from_millis(50);
        let live_dl = Instant::now() + Duration::from_millis(500);
        let mut front_expired =
            Box::pin(admission.acquire(Priority::Normal, 50, expired_dl, UNHURRIED));
        let mut behind_live = Box::pin(admission.acquire(Priority::Normal, 20, live_dl, UNHURRIED));
        assert!(futures::poll!(front_expired.as_mut()).is_pending());
        assert!(futures::poll!(behind_live.as_mut()).is_pending());

        // Advance past front_expired's deadline WITHOUT polling front_expired.
        sleep(Duration::from_millis(60)).await;

        // headroom() evicts the expired front waiter and grants the fitting live 20 B waiter behind
        // it, so head_wait is not pinned and remaining headroom (20 B, 1 slot) is available.
        let hr = admission.headroom(Priority::Normal, 10);
        assert!(hr.has_headroom);
        assert_eq!(hr.waiting, 0);
        assert_eq!(hr.head_wait, Duration::ZERO);
        let live_try = admission.try_acquire(Priority::Normal, 10);
        assert!(live_try.is_some());
        drop(live_try);

        let p_live = behind_live
            .await
            .expect("live waiter granted after expired front evicted");
        assert!(matches!(
            front_expired.await,
            Err(DownloadError::AdmissionTimeout)
        ));
        drop((held, p_live));

        // Late-grant recheck: permit released at exact latest_start must not be accepted.
        let held = admission.try_acquire(Priority::Normal, 100).unwrap();
        let exact_dl = Instant::now() + Duration::from_millis(100);
        let mut late_waiter =
            Box::pin(admission.acquire(Priority::Normal, 100, exact_dl, UNHURRIED));
        let mut next_live = Box::pin(admission.acquire(
            Priority::Normal,
            100,
            Instant::now() + Duration::from_secs(1),
            UNHURRIED,
        ));
        assert!(futures::poll!(late_waiter.as_mut()).is_pending());
        assert!(futures::poll!(next_live.as_mut()).is_pending());

        // Advance to exact_dl - 1 ms, release held -> late_waiter receives grant in oneshot,
        // then advance 1 ms before polling late_waiter so `Instant::now() >= exact_dl`.
        sleep(Duration::from_millis(99)).await;
        drop(held);
        sleep(Duration::from_millis(1)).await;
        assert!(matches!(
            late_waiter.await,
            Err(DownloadError::AdmissionTimeout)
        ));
        let p_next = next_live
            .await
            .expect("next live waiter receives released late grant");
        drop(p_next);
        admission.state.lock().assert_invariants(admission.caps);

        // PendingWakes::drop delivers remaining outcomes under catch_unwind even if an earlier
        // waiter's waker panics during `deliver()`.
        {
            struct PanickingWake;
            impl std::task::Wake for PanickingWake {
                fn wake(self: std::sync::Arc<Self>) {
                    panic!("simulated waker panic");
                }
            }
            let (tx1, mut rx1) = tokio::sync::oneshot::channel();
            let (tx2, mut rx2) = tokio::sync::oneshot::channel();
            let waker = std::task::Waker::from(std::sync::Arc::new(PanickingWake));
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(std::pin::Pin::new(&mut rx1).poll(&mut cx).is_pending());
            let mut wakes = super::PendingWakes::new();
            wakes.push(tx1, super::WaitGrant::Expired);
            wakes.push(tx2, super::WaitGrant::RetryGlobal);
            let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                wakes.deliver();
            }));
            assert!(panicked.is_err());
            assert!(matches!(
                rx2.try_recv().unwrap(),
                super::WaitGrant::RetryGlobal
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn moderate_load_total_stall_sheds_after_first_expiry_and_ignores_early_cancels() {
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 1,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(50),
            overdue_after: Duration::from_millis(100),
        });
        let stalled = admission
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        let patience = Duration::from_millis(200);

        // Early cancellation before deadline must NOT record expired_sojourn.
        let mut early_cancel = Box::pin(admission.acquire_with_timing(
            Priority::Normal,
            4,
            Instant::now() + patience,
            Some(patience),
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(early_cancel.as_mut()).is_pending());
        sleep(Duration::from_millis(50)).await;
        drop(early_cancel);

        // Advance until the active permit is overdue (live_healthy_rate == 0, nominal 50 ms < 200
        // ms).
        sleep(Duration::from_millis(60)).await;
        let mut first_waiter = Box::pin(admission.acquire_with_timing(
            Priority::Normal,
            4,
            Instant::now() + patience,
            Some(patience),
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(
            futures::poll!(first_waiter.as_mut()).is_pending(),
            "early cancellation must not trigger immediate shedding"
        );

        // Let first_waiter reach its deadline without polling it, so evict_expired runs right
        // before try_enqueue_waiter on the next arrival. Even though evict_expired empties the
        // queue, expired_sojourn == 200 ms causes the new arrival to shed immediately at 0 ms.
        sleep(patience).await;
        let shed_start = Instant::now();
        let res = admission
            .acquire_with_timing(
                Priority::Normal,
                4,
                shed_start + patience,
                Some(patience),
                timing,
                WaitPolicy::HardShed,
            )
            .await;
        assert!(matches!(res, Err(DownloadError::AdmissionTimeout)));
        assert_eq!(shed_start.elapsed(), Duration::ZERO);
        assert!(matches!(
            first_waiter.await,
            Err(DownloadError::AdmissionTimeout)
        ));

        // A later arrival with a long download deadline still sees standing=true and sheds at 0 ms.
        sleep(Duration::from_millis(50)).await;
        let later_start = Instant::now();
        let res = admission
            .acquire_with_timing(
                Priority::Normal,
                4,
                later_start + Duration::from_secs(5),
                Some(patience),
                timing,
                WaitPolicy::HardShed,
            )
            .await;
        assert!(matches!(res, Err(DownloadError::AdmissionTimeout)));
        assert_eq!(later_start.elapsed(), Duration::ZERO);

        // Completing the stalled permit clears expired_sojourn immediately.
        drop(stalled);
        let recovered = admission
            .acquire_with_timing(
                Priority::Normal,
                4,
                Instant::now() + patience,
                Some(patience),
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .expect("completing stalled permit clears expired_sojourn");
        drop(recovered);
        admission.state.lock().assert_invariants(admission.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn normal_and_shared_caps_are_evaluated_independently() {
        const MIB: u64 = 1024 * 1024;
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            max_inflight_bytes: 16 * MIB,
            high_priority_reserve_percent: 25,
            ..DownloadLimits::default()
        });
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(50),
            overdue_after: Duration::from_millis(500),
        });

        // 3 × 1 MiB Normal (hits Normal 3-slot cap, but Normal still has 9 MiB byte headroom) +
        // 1 × 13 MiB High (fills shared 16 MiB byte cap).
        // Shared bytes are covered when High's 13 MiB permit finishes at 50 ms (not ~133 ms
        // Normal-only). Normal slot wait = 1 / (3 / 50 ms) = 16.7 ms.
        let mut n_holds: Vec<_> = (0..3)
            .map(|_| {
                admission
                    .try_acquire_with_timing(Priority::Normal, MIB, timing)
                    .unwrap()
            })
            .collect();
        let h_hold = admission
            .try_acquire_with_timing(Priority::High, 13 * MIB, timing)
            .unwrap();

        let predicted = admission
            .headroom(Priority::Normal, 8 * MIB)
            .predicted_wait
            .unwrap();
        assert_eq!(
            predicted,
            Duration::from_millis(50),
            "expected 50 ms shared discrete byte wait (not ~133 ms Normal-only), got {predicted:?}"
        );

        let deadline = Instant::now() + Duration::from_millis(100);
        let waiter = Box::pin(admission.acquire_with_timing(
            Priority::Normal,
            8 * MIB,
            deadline,
            Some(Duration::from_millis(100)),
            timing,
            WaitPolicy::HardShed,
        ));
        let (res, ()) = tokio::join!(waiter, async {
            sleep(Duration::from_millis(30)).await;
            drop(h_hold);
            n_holds.pop();
        });
        let permit = res.expect("8 MiB Normal read should queue and succeed instead of shedding");
        drop((permit, n_holds));

        // Conversely, when Normal's own 12 MiB byte cap is full (2 MiB at 20 ms + 10 MiB at
        // 100 ms) while High is idle (shared has 4 MiB free), a 6 MiB Normal arrival needs 2 MiB
        // from shared (20 ms) but 6 MiB from Normal (100 ms), so Normal's reserve cap dominates.
        let n_small = admission
            .try_acquire_with_timing(Priority::Normal, 2 * MIB, test_timing(20, 200))
            .unwrap();
        let n_big = admission
            .try_acquire_with_timing(Priority::Normal, 10 * MIB, test_timing(100, 1_000))
            .unwrap();
        let norm_byte_wait = admission
            .headroom(Priority::Normal, 6 * MIB)
            .predicted_wait
            .unwrap();
        assert_eq!(
            norm_byte_wait,
            Duration::from_millis(100),
            "expected 100 ms Normal-reserve byte wait (not 20 ms shared), got {norm_byte_wait:?}"
        );
        drop((n_small, n_big));
        admission.state.lock().assert_invariants(admission.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn standby_backup_does_not_age_until_activated_and_retargets_fresh() {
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
        let r0 = ReplicaName::new("r0").unwrap();
        let r1 = ReplicaName::new("r1").unwrap();

        // Reserve standby backup on r0 and wait 200 ms (far beyond a 30 ms overdue threshold).
        let unused = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 40)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(200)).await;
        assert_eq!(ra.headroom(&r0, 40).predicted_wait, None);
        assert_eq!(global.headroom(Priority::Normal, 40).predicted_wait, None);
        assert_eq!(global.state.lock().overdue_count_for(Priority::Normal), 0);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            0
        );
        // Dropping an unused standby backup releases without training baseline_hold.
        drop(unused);
        assert_eq!(global.state.lock().baseline_hold(Priority::Normal), None);
        assert_eq!(
            ra.budget(&r0).state.lock().baseline_hold(Priority::High),
            None
        );

        // Reserve again on r0, sit idle for 200 ms, retarget to r1, then activate with r1 timing.
        let mut backup = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 40)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(200)).await;
        let r1_standby = ra.try_reserve_standby(&r1, 40).unwrap();
        backup.swap_replica(Some(r1_standby));
        assert!(ra.headroom(&r0, 40).has_headroom);
        assert_eq!(ra.headroom(&r1, 40).predicted_wait, None);

        let r1_timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(20),
            overdue_after: Duration::from_millis(50),
        });
        backup.activate(r1_timing);
        assert_eq!(global.state.lock().overdue_count_for(Priority::Normal), 0);
        assert_eq!(
            ra.budget(&r1)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            0
        );
        assert_eq!(
            ra.headroom(&r1, 40).predicted_wait,
            Some(Duration::from_millis(20))
        );
        assert_eq!(
            global.headroom(Priority::Normal, 40).predicted_wait,
            Some(Duration::from_millis(20))
        );

        // Overdue clock starts fresh from activation (55 ms later, not 255 ms).
        sleep(Duration::from_millis(55)).await;
        assert_eq!(
            ra.headroom(&r1, 40).predicted_wait,
            Some(Duration::from_millis(55))
        );
        assert_eq!(
            global.headroom(Priority::Normal, 40).predicted_wait,
            Some(Duration::from_millis(55))
        );
        drop(backup);
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
        ra.budget(&r1).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_global_head_evicted_by_replica_cancel_unblocks_global_follower() {
        const MIB: u64 = 1024 * 1024;
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 16 * MIB,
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
        let r0 = ReplicaName::new("r0").unwrap();

        // Hold 8 MiB on global (leaving 8 MiB free) and occupy r0's single slot.
        let g_hold = global.try_acquire(Priority::Normal, 8 * MIB).unwrap();
        let r_hold = ra.try_acquire(&r0, 1).unwrap();

        // Queue an expired-soon 16 MiB global head followed by a live 4 MiB global follower.
        let short_dl = Instant::now() + Duration::from_millis(50);
        let live_dl = Instant::now() + Duration::from_millis(500);
        let mut expired_head =
            std::pin::pin!(global.acquire(Priority::Normal, 16 * MIB, short_dl, None));
        let mut live_follower =
            std::pin::pin!(global.acquire(Priority::Normal, 4 * MIB, live_dl, None));
        assert!(futures::poll!(expired_head.as_mut()).is_pending());
        assert!(futures::poll!(live_follower.as_mut()).is_pending());

        // Queue two paired replica waiters on full r0; cancelling the first invokes
        // grant_replica_waiters_locked while r0 remains full.
        let mut r_cancel = Box::pin(ra.acquire(&r0, 1, live_dl));
        let mut r_second = Box::pin(ra.acquire(&r0, 1, live_dl));
        assert!(futures::poll!(r_cancel.as_mut()).is_pending());
        assert!(futures::poll!(r_second.as_mut()).is_pending());

        // Advance past expired_head's deadline without polling it, then cancel r_cancel.
        sleep(Duration::from_millis(60)).await;
        drop(r_cancel);

        // Evicting the expired 16 MiB global head must immediately grant the 4 MiB global follower
        // even though r0 is still full.
        let granted = match futures::poll!(live_follower.as_mut()) {
            std::task::Poll::Ready(Ok(permit)) => permit,
            other => panic!("expected live 4 MiB global follower to be granted, got {other:?}"),
        };
        assert!(matches!(
            expired_head.await,
            Err(DownloadError::AdmissionTimeout)
        ));
        drop((r_second, granted, r_hold, g_hold));
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn lone_active_permit_floors_byte_deficit_at_expected_residual_hold() {
        const MIB: u64 = 1024 * 1024;
        const KIB: u64 = 1024;
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 16 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(200),
            overdue_after: Duration::from_millis(500),
        });
        let hold = admission
            .try_acquire_with_timing(Priority::Normal, 16 * MIB, timing)
            .unwrap();
        sleep(Duration::from_millis(10)).await;

        let predicted = admission
            .headroom(Priority::Normal, 64 * KIB)
            .predicted_wait
            .unwrap();
        assert_eq!(
            predicted,
            Duration::from_millis(190),
            "byte deficit on lone 200 ms permit after 10 ms must predict 190 ms residual hold"
        );

        // A 64 KiB arrival with 100 ms deadline sheds at 0 ms instead of queueing on a doomed wait.
        let start = Instant::now();
        let err = admission
            .acquire_with_timing(
                Priority::Normal,
                64 * KIB,
                start + Duration::from_millis(100),
                Some(Duration::from_millis(100)),
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(start.elapsed(), Duration::ZERO);
        drop(hold);
        admission.state.lock().assert_invariants(admission.caps);

        // Mixed timed + unmeasured reservations: when an unmeasured 1 MiB copy alongside a lone
        // timed 16 MiB permit can satisfy a 64 KiB arrival on its own, do NOT apply the 190 ms
        // residual floor; when a 4 MiB arrival exceeds the 1 MiB unmeasured copy, keep the floor.
        let mixed = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 17 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let timed_hold = mixed
            .try_acquire_with_timing(Priority::Normal, 16 * MIB, timing)
            .unwrap();
        let unmeasured_hold = mixed.try_acquire(Priority::Normal, MIB).unwrap();
        sleep(Duration::from_millis(10)).await;

        let small_wait = mixed
            .headroom(Priority::Normal, 64 * KIB)
            .predicted_wait
            .unwrap();
        assert!(
            small_wait < Duration::from_millis(10),
            "64 KiB covered by unmeasured 1 MiB copy must not floor at 190 ms, got {small_wait:?}"
        );
        let large_wait = mixed
            .headroom(Priority::Normal, 4 * MIB)
            .predicted_wait
            .unwrap();
        assert_eq!(
            large_wait,
            Duration::from_millis(190),
            "4 MiB exceeding unmeasured 1 MiB copy must floor at 190 ms residual hold"
        );
        drop((unmeasured_hold, timed_hold));
        mixed.state.lock().assert_invariants(mixed.caps);

        // Idle standby reservations (e.g. a 1 MiB recovery backup) must NOT suppress the lone
        // healthy permit's residual floor for a 64 KiB arrival.
        let timed_hold = mixed
            .try_acquire_with_timing(Priority::Normal, 16 * MIB, timing)
            .unwrap();
        let standby_backup = try_reserve_copy(
            &mixed,
            Priority::Normal,
            None,
            &ReplicaName::new("r0").unwrap(),
            MIB,
        )
        .into_permit()
        .unwrap();
        sleep(Duration::from_millis(10)).await;
        assert_eq!(
            mixed.headroom(Priority::Normal, 64 * KIB).predicted_wait,
            Some(Duration::from_millis(190)),
            "standby backup must not suppress lone timed permit residual floor"
        );
        drop((standby_backup, timed_hold));
        mixed.state.lock().assert_invariants(mixed.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_last_overdue_permit_clears_expired_sojourn_before_later_stall() {
        const MIB: u64 = 1024 * 1024;
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 16 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let timing_a = Some(PermitTiming {
            expected_hold: Duration::from_millis(20),
            overdue_after: Duration::from_millis(50),
        });
        let timing_b = Some(PermitTiming {
            expected_hold: Duration::from_millis(50),
            overdue_after: Duration::from_millis(500),
        });

        let mut permit_a = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        permit_a.activate(timing_a);
        let mut permit_b = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        permit_b.activate(timing_b);

        // Advance until A is overdue while B is still healthy, then let a 16 MiB waiter expire
        // after 200 ms.
        sleep(Duration::from_millis(60)).await;
        let patience = Duration::from_millis(200);
        let mut expired = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            16 * MIB,
            Instant::now() + patience,
            Some(patience),
            timing_b,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(expired.as_mut()).is_pending());
        sleep(patience).await;
        assert!(matches!(
            expired.await,
            Err(DownloadError::AdmissionTimeout)
        ));
        assert_eq!(
            admission
                .state
                .lock()
                .queue(Priority::Normal)
                .expired_sojourn(),
            Some(patience)
        );

        // Cancel A (incomplete release) while B stays healthy: no overdue permits remain, so A's
        // old 200 ms sojourn clears even though the budget is not idle.
        drop(permit_a);
        assert_eq!(
            admission
                .state
                .lock()
                .queue(Priority::Normal)
                .expired_sojourn(),
            None
        );

        // Later B crosses its own 500 ms overdue threshold; a new 16 MiB read with 100 ms slack
        // must queue (not immediately shed on A's old 200 ms sojourn).
        sleep(Duration::from_millis(260)).await;
        let mut later = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            16 * MIB,
            Instant::now() + Duration::from_millis(100),
            Some(Duration::from_millis(100)),
            timing_b,
            WaitPolicy::HardShed,
        ));
        assert!(
            futures::poll!(later.as_mut()).is_pending(),
            "new arrival must not shed on an already-cancelled earlier stall's sojourn"
        );
        drop(permit_b);
        let granted = later.await.expect("B finishing admits the queued read");
        drop(granted);
        admission.state.lock().assert_invariants(admission.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn release_sweeps_overdue_before_clearing_sojourn_and_activate_preserves_it() {
        const MIB: u64 = 1024 * 1024;
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 16 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let timing_a = Some(PermitTiming {
            expected_hold: Duration::from_millis(20),
            overdue_after: Duration::from_millis(50),
        });
        let timing_b = Some(PermitTiming {
            expected_hold: Duration::from_millis(20),
            overdue_after: Duration::from_millis(150),
        });

        let mut permit_a = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        permit_a.activate(timing_a);
        let mut permit_b = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        permit_b.activate(timing_b);

        // At 60 ms: A is swept overdue while B is still healthy. Waiter expires at 260 ms after B
        // has crossed its 150 ms overdue threshold without any intervening predict_wait.
        sleep(Duration::from_millis(60)).await;
        let patience = Duration::from_millis(200);
        let mut expired = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            16 * MIB,
            Instant::now() + patience,
            Some(patience),
            timing_b,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(expired.as_mut()).is_pending());
        sleep(patience).await;
        assert!(matches!(
            expired.await,
            Err(DownloadError::AdmissionTimeout)
        ));

        // Cancelling A sweeps B into overdue_permits and preserves the 200 ms sojourn so a new
        // 16 MiB arrival with 100 ms slack sheds immediately at 0 ms.
        drop(permit_a);
        assert_eq!(
            admission
                .state
                .lock()
                .queue(Priority::Normal)
                .expired_sojourn(),
            Some(patience)
        );
        let shed_start = Instant::now();
        let err = admission
            .acquire_with_timing(
                Priority::Normal,
                16 * MIB,
                shed_start + Duration::from_millis(100),
                Some(Duration::from_millis(100)),
                timing_b,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(shed_start.elapsed(), Duration::ZERO);
        drop(permit_b);

        // Activating a standby backup while another permit is overdue must not clear sojourn.
        let mut stalled = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        stalled.activate(timing_a);
        let mut backup = try_reserve_copy(&admission, Priority::Normal, None, &r0, 8 * MIB)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(60)).await;
        let mut stalled_waiter = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            16 * MIB,
            Instant::now() + patience,
            Some(patience),
            timing_a,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(stalled_waiter.as_mut()).is_pending());
        sleep(patience).await;
        assert!(matches!(
            stalled_waiter.await,
            Err(DownloadError::AdmissionTimeout)
        ));
        backup.activate(timing_a);
        assert_eq!(
            admission
                .state
                .lock()
                .queue(Priority::Normal)
                .expired_sojourn(),
            Some(patience),
            "activating a standby backup while another permit is overdue must not clear sojourn"
        );
        drop((backup, stalled));
        admission.state.lock().assert_invariants(admission.caps);
    }

    fn test_timing(hold_ms: u64, overdue_ms: u64) -> Option<PermitTiming> {
        Some(PermitTiming {
            expected_hold: Duration::from_millis(hold_ms),
            overdue_after: Duration::from_millis(overdue_ms),
        })
    }

    fn test_sojourn(admission: &DownloadAdmission, priority: Priority) -> Option<Duration> {
        admission.state.lock().queue(priority).expired_sojourn()
    }

    fn test_limits(requests: u32) -> DownloadLimits {
        DownloadLimits {
            max_inflight_requests: requests,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        }
    }

    fn test_replicas(
        global: &std::sync::Arc<DownloadAdmission>,
        requests: u32,
    ) -> std::sync::Arc<ReplicaAdmission> {
        ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(requests),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(global)),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn global_and_final_replica_queues_ride_out_blips_under_hard_shed() {
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = test_timing(50, 100);
        let patience = Duration::from_millis(200);

        // Global queue without ReplicaLimits uses HardShed and rides out a blip.
        let global = DownloadAdmission::new(test_limits(1));
        let stalled = try_acquire_copy(&global, Priority::Normal, None, &r0, 16, timing)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(400)).await;
        let mut waiter = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            None,
            &r0,
            16,
            Instant::now() + patience,
            patience,
            timing,
            false,
        ));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(stalled);
        waiter.await.unwrap();

        // Global queue with ReplicaLimits uses HardShed even when escape peers exist.
        let global = DownloadAdmission::new(test_limits(1));
        let ra = test_replicas(&global, 8);
        let stalled = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 16, timing)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(400)).await;
        let mut waiter = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            16,
            Instant::now() + patience,
            patience,
            timing,
            true,
        ));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(stalled);
        waiter.await.unwrap();

        // Final-replica queue (`has_escape_peers = false`) uses HardShed and rides out a blip.
        let global = DownloadAdmission::new(test_limits(8));
        let ra = test_replicas(&global, 1);
        let stalled = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 16, timing)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(1_200)).await;
        let mut waiter = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            16,
            Instant::now() + Duration::from_secs(5),
            Duration::from_millis(50),
            timing,
            false,
        ));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(stalled);
        waiter.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn completion_and_grants_clear_sojourn_while_peer_remains_overdue() {
        let timing = test_timing(50, 100);
        let patience = Duration::from_millis(200);
        let r0 = ReplicaName::new("r0").unwrap();

        // Completed release clears expired_sojourn even while another permit stays overdue.
        let admission = DownloadAdmission::new(test_limits(2));
        let a = admission
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        let _b = admission
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        admission
            .acquire(
                Priority::Normal,
                4,
                Instant::now() + patience,
                Some(patience),
            )
            .await
            .unwrap_err();
        assert_eq!(test_sojourn(&admission, Priority::Normal), Some(patience));
        drop(a);
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);

        // Global waiter grant clears expired_sojourn even on an incomplete release while peer B
        // stays overdue.
        let admission = DownloadAdmission::new(test_limits(2));
        let mut a = try_reserve_copy(&admission, Priority::Normal, None, &r0, 4)
            .into_permit()
            .unwrap();
        let mut b = try_reserve_copy(&admission, Priority::Normal, None, &r0, 4)
            .into_permit()
            .unwrap();
        a.activate(timing);
        b.activate(timing);
        sleep(Duration::from_millis(120)).await;
        let mut short = std::pin::pin!(admission.acquire(
            Priority::Normal,
            4,
            Instant::now() + patience,
            UNHURRIED,
        ));
        let mut long = std::pin::pin!(admission.acquire(
            Priority::Normal,
            4,
            Instant::now() + Duration::from_secs(5),
            UNHURRIED,
        ));
        assert!(futures::poll!(short.as_mut()).is_pending());
        assert!(futures::poll!(long.as_mut()).is_pending());
        sleep(patience).await;
        short.await.unwrap_err();
        assert_eq!(test_sojourn(&admission, Priority::Normal), Some(patience));
        drop(a);
        let _granted = long.await.unwrap();
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);
        drop(b);

        // Paired replica grant clears replica expired_sojourn while peer B stays overdue.
        let global = DownloadAdmission::new(test_limits(8));
        let ra = test_replicas(&global, 2);
        let mut a = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 4)
            .into_permit()
            .unwrap();
        let mut b = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 4)
            .into_permit()
            .unwrap();
        a.activate(timing);
        b.activate(timing);
        sleep(Duration::from_millis(120)).await;
        let mut short = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            4,
            Instant::now() + patience,
            patience,
            timing,
            false,
        ));
        let mut long = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            4,
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(5),
            timing,
            false,
        ));
        assert!(futures::poll!(short.as_mut()).is_pending());
        assert!(futures::poll!(long.as_mut()).is_pending());
        sleep(patience).await;
        short.await.unwrap_err();
        assert_eq!(
            test_sojourn(&ra.budget(&r0), Priority::High),
            Some(patience)
        );
        drop(a);
        let _granted = long.await.unwrap();
        assert_eq!(test_sojourn(&ra.budget(&r0), Priority::High), None);
        drop(b);
    }

    #[tokio::test(start_paused = true)]
    async fn early_cancel_records_no_sojourn_and_deep_total_stall_sheds_immediately() {
        let admission = DownloadAdmission::new(test_limits(1));
        let _stalled = admission
            .try_acquire_with_timing(Priority::Normal, 4, test_timing(50, 100))
            .unwrap();
        let mut early = Box::pin(admission.acquire(
            Priority::Normal,
            4,
            Instant::now() + Duration::from_millis(200),
            UNHURRIED,
        ));
        assert!(futures::poll!(early.as_mut()).is_pending());
        sleep(Duration::from_millis(150)).await;
        drop(early);
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);

        // Even with zero expired sojourn and fresh waiters, a deep nominal backlog behind an
        // overdue permit sheds immediately at 0 ms under HardShed.
        let mut waiters: Vec<_> = (0..10)
            .map(|_| {
                Box::pin(admission.acquire(
                    Priority::Normal,
                    4,
                    Instant::now() + Duration::from_secs(5),
                    UNHURRIED,
                ))
            })
            .collect();
        for waiter in &mut waiters {
            assert!(futures::poll!(waiter.as_mut()).is_pending());
        }
        let start = Instant::now();
        admission
            .acquire(
                Priority::Normal,
                4,
                start + Duration::from_millis(200),
                UNHURRIED,
            )
            .await
            .unwrap_err();
        assert_eq!(start.elapsed(), Duration::ZERO);
        drop(waiters);
    }

    #[tokio::test(start_paused = true)]
    async fn requeueing_on_full_replica_hands_freed_global_slot_to_next_waiter() {
        let global = DownloadAdmission::new(test_limits(2));
        let ra = test_replicas(&global, 1);
        let r0 = ReplicaName::new("r0").unwrap();
        let r1 = ReplicaName::new("r1").unwrap();
        let r2 = ReplicaName::new("r2").unwrap();
        let _p0 = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 4, None)
            .into_permit()
            .unwrap();
        let p1 = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r1, 4, None)
            .into_permit()
            .unwrap();
        let late = Instant::now() + Duration::from_secs(5);
        let second = Duration::from_secs(1);
        let mut a = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            4,
            late,
            second,
            None,
            false,
        ));
        let mut b = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r2,
            4,
            late,
            second,
            None,
            false,
        ));
        assert!(futures::poll!(a.as_mut()).is_pending());
        assert!(futures::poll!(b.as_mut()).is_pending());
        drop(p1);
        assert!(futures::poll!(a.as_mut()).is_pending());
        assert!(
            futures::poll!(b.as_mut()).is_ready(),
            "global slot released when A requeues on full r0 must immediately wake B"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_release_and_retry_global_bounce_preserve_expired_sojourn() {
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 3,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_requests: Some(2),
                ..ReplicaLimits::default()
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = Some(PermitTiming {
            expected_hold: Duration::from_millis(20),
            overdue_after: Duration::from_millis(50),
        });
        let patience = Duration::from_millis(200);

        // Two active permits fill r0 while global still has 1 free slot so waiters queue on r0.
        let mut stalled_keep = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 10)
            .into_permit()
            .unwrap();
        stalled_keep.activate(timing);
        let mut stalled_cancel = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 10)
            .into_permit()
            .unwrap();
        stalled_cancel.activate(timing);
        sleep(Duration::from_millis(60)).await;

        // Expire a waiter on r0 so r0 records expired_sojourn = 200 ms, and queue a second paired
        // waiter behind it.
        let mut r_expire = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            Instant::now() + patience,
            patience,
            timing,
            false,
        ));
        let mut r_bounce = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(1),
            timing,
            false,
        ));
        assert!(futures::poll!(r_expire.as_mut()).is_pending());
        assert!(futures::poll!(r_bounce.as_mut()).is_pending());
        sleep(patience).await;
        assert!(matches!(
            r_expire.await,
            Err(super::AcquireError::ReplicaTimeout { queued: true })
        ));
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .queue(Priority::High)
                .expired_sojourn(),
            Some(patience)
        );

        // Fill the 3rd global slot and queue a High-priority global waiter ahead of Normal
        // r_bounce, then cancel (incomplete release) stalled_cancel: High global waiter takes the
        // freed global slot, r_bounce gets RetryGlobal, and neither the incomplete release nor
        // RetryGlobal clears r0's expired_sojourn.
        let g_fill = global.try_acquire(Priority::Normal, 10).unwrap();
        let mut g_waiter = std::pin::pin!(global.acquire(
            Priority::High,
            10,
            Instant::now() + Duration::from_secs(5),
            UNHURRIED,
        ));
        assert!(futures::poll!(g_waiter.as_mut()).is_pending());
        drop(stalled_cancel);
        let g_perm = g_waiter.await.expect("High global waiter takes freed slot");
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .queue(Priority::High)
                .expired_sojourn(),
            Some(patience),
            "incomplete release and RetryGlobal bounce must preserve expired_sojourn"
        );

        stalled_keep.mark_completed();
        drop(stalled_keep);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .queue(Priority::High)
                .expired_sojourn(),
            None
        );
        drop((g_perm, g_fill));
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn incomplete_copy_permits_and_unpolled_grants_do_not_train_baseline() {
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 2,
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
        let r0 = ReplicaName::new("r0").unwrap();

        let mut completed = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 20)
            .into_permit()
            .unwrap();
        completed.activate(None);
        sleep(Duration::from_millis(100)).await;
        completed.mark_completed();
        drop(completed);
        assert_eq!(
            global.state.lock().baseline_hold(Priority::Normal),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            ra.budget(&r0).state.lock().baseline_hold(Priority::High),
            Some(Duration::from_millis(100))
        );

        let denied_credit = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 20)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(1)).await;
        drop(denied_credit);

        let mut cancelled = try_reserve_copy(&global, Priority::Normal, Some(&ra), &r0, 20)
            .into_permit()
            .unwrap();
        cancelled.activate(None);
        sleep(Duration::from_millis(1)).await;
        drop(cancelled);

        // Unpolled untimed queued grant dropped from oneshot also releases Incomplete.
        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 20, None)
            .into_permit()
            .unwrap();
        {
            let mut unpolled = std::pin::pin!(acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &r0,
                20,
                Instant::now() + Duration::from_secs(5),
                Duration::from_secs(1),
                None,
                false,
            ));
            assert!(futures::poll!(unpolled.as_mut()).is_pending());
            drop(hold);
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            global.state.lock().baseline_hold(Priority::Normal),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            ra.budget(&r0).state.lock().baseline_hold(Priority::High),
            Some(Duration::from_millis(100))
        );
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn queued_grants_track_active_rate_immediately_and_refresh_on_activate() {
        let global = DownloadAdmission::new(test_limits(2));
        let ra = test_replicas(&global, 1);
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = test_timing(10, 10);

        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 20, timing)
            .into_permit()
            .unwrap();
        let late = Instant::now() + Duration::from_secs(5);
        let mut queued = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            20,
            late,
            Duration::from_secs(1),
            timing,
            false,
        ));
        assert!(futures::poll!(queued.as_mut()).is_pending());
        drop(hold);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .healthy_count_for(Priority::High),
            1
        );
        assert!(ra.budget(&r0).state.lock().healthy_by_finish.is_empty());
        assert_eq!(global.state.lock().healthy_by_finish.len(), 1);
        assert_eq!(
            ra.headroom(&r0, 20).predicted_wait,
            Some(Duration::from_millis(10))
        );

        // Simulate 50 ms of oneshot poll lag (5x overdue_after) before the woken task polls.
        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ra.headroom(&r0, 20).predicted_wait,
            Some(Duration::from_millis(50))
        );
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            1
        );

        let mut permit = queued.await.expect("queued grant received");
        permit.activate(timing);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            0
        );
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .healthy_count_for(Priority::High),
            1
        );
        assert!(ra.budget(&r0).state.lock().healthy_by_finish.is_empty());
        assert_eq!(
            ra.headroom(&r0, 20).predicted_wait,
            Some(Duration::from_millis(10))
        );
        drop(permit);
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn global_wave_grants_preserve_live_throughput_before_poll() {
        let timing = test_timing(50, 150);
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(test_limits(64));
        let overdue = global
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        sleep(Duration::from_millis(160)).await;
        let healthy: Vec<_> = (0..63)
            .map(|_| {
                global
                    .try_acquire_with_timing(Priority::Normal, 4, timing)
                    .unwrap()
            })
            .collect();
        let late = Instant::now() + Duration::from_secs(5);
        let mut waiters: Vec<_> = (0..63)
            .map(|_| {
                Box::pin(acquire_copy(
                    &global,
                    Priority::Normal,
                    None,
                    &r0,
                    4,
                    late,
                    Duration::from_secs(1),
                    timing,
                    false,
                ))
            })
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }

        drop(healthy);
        assert_eq!(global.state.lock().healthy_count_for(Priority::Normal), 63);
        let expected_wait = Duration::from_secs_f64(0.05 / 63.0);
        let global_pred = global.headroom(Priority::Normal, 4).predicted_wait.unwrap();
        assert!(
            global_pred.abs_diff(expected_wait) <= Duration::from_micros(50),
            "global wave grant should keep 63 healthy permits live, got {global_pred:?}"
        );
        {
            let mut probe = std::pin::pin!(acquire_copy(
                &global,
                Priority::Normal,
                None,
                &r0,
                4,
                Instant::now() + Duration::from_millis(100),
                Duration::from_millis(100),
                timing,
                false,
            ));
            assert!(futures::poll!(probe.as_mut()).is_pending());
        }
        drop(overdue);
        for w in waiters {
            w.await.unwrap();
        }
        global.state.lock().assert_invariants(global.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn paired_replica_wave_grants_preserve_live_throughput_before_poll() {
        let timing = test_timing(50, 150);
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(test_limits(128));
        let ra = test_replicas(&global, 64);
        let overdue = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 4, timing)
            .into_permit()
            .unwrap();
        sleep(Duration::from_millis(160)).await;
        let healthy: Vec<_> = (0..63)
            .map(|_| {
                try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 4, timing)
                    .into_permit()
                    .unwrap()
            })
            .collect();
        let late = Instant::now() + Duration::from_secs(5);
        let mut waiters: Vec<_> = (0..63)
            .map(|_| {
                Box::pin(acquire_copy(
                    &global,
                    Priority::Normal,
                    Some(&ra),
                    &r0,
                    4,
                    late,
                    Duration::from_secs(1),
                    timing,
                    true,
                ))
            })
            .collect();
        for w in &mut waiters {
            assert!(futures::poll!(w.as_mut()).is_pending());
        }

        drop(healthy);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .healthy_count_for(Priority::High),
            63
        );
        let expected_wait = Duration::from_secs_f64(0.05 / 63.0);
        let spill_pred = ra.headroom(&r0, 4).predicted_wait.unwrap();
        assert!(
            spill_pred.abs_diff(expected_wait) <= Duration::from_micros(50),
            "replica wave grant should not trigger 100%-stalled spill, got {spill_pred:?}"
        );
        {
            let mut probe = std::pin::pin!(acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &r0,
                4,
                Instant::now() + Duration::from_secs(5),
                Duration::from_millis(50),
                timing,
                true,
            ));
            assert!(futures::poll!(probe.as_mut()).is_pending());
        }
        drop(overdue);
        for w in waiters {
            w.await.unwrap();
        }
        global.state.lock().assert_invariants(global.caps);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn normal_arrival_respects_standing_high_queue_ahead() {
        // 1) Standing High queue via formed_at >= BURST_WINDOW while Normal queue is empty.
        {
            let admission = DownloadAdmission::new(test_limits(1));
            let timing = test_timing(200, 600);
            let _active = admission
                .try_acquire_with_timing(Priority::High, 4, timing)
                .unwrap();
            let far = Instant::now() + Duration::from_secs(5);
            let mut high_waiter = std::pin::pin!(admission.acquire_with_timing(
                Priority::High,
                4,
                far,
                UNHURRIED,
                timing,
                WaitPolicy::HardShed,
            ));
            assert!(futures::poll!(high_waiter.as_mut()).is_pending());

            // Before BURST_WINDOW (50 ms), Normal stays in burst mode and queues up to `far`.
            sleep(Duration::from_millis(50)).await;
            {
                let mut burst_normal = std::pin::pin!(admission.acquire_with_timing(
                    Priority::Normal,
                    4,
                    far,
                    Some(Duration::from_millis(50)),
                    timing,
                    WaitPolicy::HardShed,
                ));
                assert!(futures::poll!(burst_normal.as_mut()).is_pending());
            }

            // Once High has stood for BURST_WINDOW (100 ms) with Normal queue empty, a Normal
            // arrival caps its wait to max(50 ms, MIN_WAIT = 100 ms) and sheds at 0 ms.
            sleep(Duration::from_millis(50)).await;
            assert!(admission.state.lock().queue(Priority::Normal).is_empty());
            let start = Instant::now();
            let err = admission
                .acquire_with_timing(
                    Priority::Normal,
                    4,
                    far,
                    Some(Duration::from_millis(50)),
                    timing,
                    WaitPolicy::HardShed,
                )
                .await
                .unwrap_err();
            assert!(matches!(err, DownloadError::AdmissionTimeout));
            assert_eq!(start.elapsed(), Duration::ZERO);
        }

        // 2) Standing High stall via expired_sojourn >= BURST_WINDOW while overdue and both queues
        // are empty.
        let admission = DownloadAdmission::new(test_limits(1));
        let stall_timing = test_timing(50, 100);
        let _stalled = admission
            .try_acquire_with_timing(Priority::High, 4, stall_timing)
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        let patience = Duration::from_millis(200);
        let err = admission
            .acquire_with_timing(
                Priority::High,
                4,
                Instant::now() + patience,
                Some(patience),
                stall_timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert!(admission.state.lock().queue(Priority::High).is_empty());
        assert!(admission.state.lock().queue(Priority::Normal).is_empty());

        let start = Instant::now();
        let err = admission
            .acquire_with_timing(
                Priority::Normal,
                4,
                Instant::now() + Duration::from_secs(5),
                Some(Duration::from_millis(50)),
                stall_timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn baseline_hold_is_tracked_per_priority() {
        let admission = DownloadAdmission::new(test_limits(1));

        // Fast 5 ms untimed High completion trains only High's baseline_hold.
        let fast_high = admission.try_acquire(Priority::High, 10).unwrap();
        sleep(Duration::from_millis(5)).await;
        drop(fast_high);
        assert_eq!(
            admission.state.lock().baseline_hold(Priority::High),
            Some(Duration::from_millis(5))
        );
        assert_eq!(admission.state.lock().baseline_hold(Priority::Normal), None);

        // An unmeasured Normal permit must not inherit High's 5 ms hold or flip overdue at 50 ms.
        let slow_normal = admission.try_acquire(Priority::Normal, 10).unwrap();
        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            admission.headroom(Priority::Normal, 10).predicted_wait,
            None
        );
        assert_eq!(
            admission.state.lock().overdue_count_for(Priority::Normal),
            0
        );
        assert_eq!(
            admission.state.lock().healthy_count_for(Priority::Normal),
            0
        );

        // Completing the Normal permit at 200 ms trains Normal's baseline without perturbing High.
        sleep(Duration::from_millis(150)).await;
        drop(slow_normal);
        assert_eq!(
            admission.state.lock().baseline_hold(Priority::High),
            Some(Duration::from_millis(5))
        );
        assert_eq!(
            admission.state.lock().baseline_hold(Priority::Normal),
            Some(Duration::from_millis(200))
        );

        let next_normal = admission.try_acquire(Priority::Normal, 10).unwrap();
        assert_eq!(
            admission.headroom(Priority::Normal, 10).predicted_wait,
            Some(Duration::from_millis(200))
        );
        drop(next_normal);

        let next_high = admission.try_acquire(Priority::High, 10).unwrap();
        assert_eq!(
            admission.headroom(Priority::High, 10).predicted_wait,
            Some(Duration::from_millis(5))
        );
        drop(next_high);
        admission.state.lock().assert_invariants(admission.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn discrete_byte_walk_handles_multiple_large_permits_and_multi_wave_backlogs() {
        const KIB: u64 = 1024;
        const MIB: u64 = 1024 * 1024;

        // Two 16 MiB / 200 ms permits in a 32 MiB cap: after 10 ms elapsed, a 64 KiB arrival must
        // predict 190 ms (not 0.39 ms fluid rate) and shed immediately under 100 ms patience.
        let admission = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 32 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let timing = test_timing(200, 1_000);
        let h1 = admission
            .try_acquire_with_timing(Priority::Normal, 16 * MIB, timing)
            .unwrap();
        let h2 = admission
            .try_acquire_with_timing(Priority::Normal, 16 * MIB, timing)
            .unwrap();
        sleep(Duration::from_millis(10)).await;
        assert_eq!(
            admission
                .headroom(Priority::Normal, 64 * KIB)
                .predicted_wait,
            Some(Duration::from_millis(190))
        );
        let start = Instant::now();
        let err = admission
            .acquire_with_timing(
                Priority::Normal,
                64 * KIB,
                start + Duration::from_millis(100),
                Some(Duration::from_millis(100)),
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(start.elapsed(), Duration::ZERO);
        drop((h1, h2));
        admission.state.lock().assert_invariants(admission.caps);

        // Staggered finishes (8 MiB at +50 ms, 8 MiB at +150 ms) in a 16 MiB cap, including
        // multi-wave tail fallback beyond the active wave.
        let staggered = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 16 * MIB,
            max_inflight_requests: 8,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let a = staggered
            .try_acquire_with_timing(Priority::Normal, 8 * MIB, test_timing(50, 500))
            .unwrap();
        let b = staggered
            .try_acquire_with_timing(Priority::Normal, 8 * MIB, test_timing(150, 500))
            .unwrap();
        assert_eq!(
            staggered.headroom(Priority::Normal, 4 * MIB).predicted_wait,
            Some(Duration::from_millis(50))
        );
        assert_eq!(
            staggered
                .headroom(Priority::Normal, 10 * MIB)
                .predicted_wait,
            Some(Duration::from_millis(150))
        );
        let mut q = std::pin::pin!(staggered.acquire_with_timing(
            Priority::Normal,
            12 * MIB,
            Instant::now() + Duration::from_secs(5),
            UNHURRIED,
            test_timing(50, 500),
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(q.as_mut()).is_pending());
        // 12 MiB ahead + 8 MiB arrival = 20 MiB -> walks 16 MiB to 150 ms + 4 MiB / (8/0.05 +
        // 8/0.15) = 150 ms + 18.75 ms = 168.75 ms.
        let multi = staggered
            .headroom(Priority::Normal, 8 * MIB)
            .predicted_wait
            .unwrap();
        assert!(
            multi.abs_diff(Duration::from_micros(168_750)) <= Duration::from_micros(100),
            "expected ~168.75 ms multi-wave byte wait, got {multi:?}"
        );
        drop((a, b));
        staggered.state.lock().assert_invariants(staggered.caps);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_budget_clears_expired_sojourn_after_eviction_and_retry_global() {
        // 1) Dropping the last permit after a waiter expired unpolled must leave expired_sojourn
        // cleared once the budget is idle.
        let timing = test_timing(50, 400);
        let admission = DownloadAdmission::new(test_limits(1));
        let hold = admission
            .try_acquire_with_timing(Priority::Normal, 1, timing)
            .unwrap();
        let mut waiter = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            1,
            Instant::now() + Duration::from_millis(300),
            Some(Duration::from_millis(300)),
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        sleep(Duration::from_millis(300)).await;
        drop(hold);
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);
        admission.state.lock().assert_invariants(admission.caps);
        assert!(matches!(waiter.await, Err(DownloadError::AdmissionTimeout)));

        // 2) Paired RetryGlobal pop followed by an expired waiter leaving r0 idle must also clear
        // r0's expired_sojourn.
        let global = DownloadAdmission::new(test_limits(2));
        let ra = test_replicas(&global, 1);
        let r0 = ReplicaName::new("r0").unwrap();
        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 1, timing)
            .into_permit()
            .unwrap();
        let mut r_bounce = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            1,
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(1),
            timing,
            false,
        ));
        let mut r_expired = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            1,
            Instant::now() + Duration::from_millis(150),
            Duration::from_millis(150),
            timing,
            false,
        ));
        assert!(futures::poll!(r_bounce.as_mut()).is_pending());
        assert!(futures::poll!(r_expired.as_mut()).is_pending());

        let g_fill = global
            .try_acquire_with_timing(Priority::Normal, 1, timing)
            .unwrap();
        let mut g_steal = std::pin::pin!(global.acquire_with_timing(
            Priority::High,
            1,
            Instant::now() + Duration::from_secs(5),
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(g_steal.as_mut()).is_pending());

        sleep(Duration::from_millis(150)).await;
        drop(hold);
        assert_eq!(test_sojourn(&ra.budget(&r0), Priority::High), None);
        ra.budget(&r0).state.lock().assert_invariants(ra.caps);
        let g_perm = g_steal.await.unwrap();
        assert!(matches!(
            r_expired.await,
            Err(super::AcquireError::ReplicaTimeout { queued: true })
        ));
        drop((g_perm, g_fill));
        let _ = r_bounce.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn activate_was_overdue_clears_sojourn_when_no_other_permit_overdue() {
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(test_limits(2));
        let ra = test_replicas(&global, 1);
        let fast = test_timing(10, 10);
        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 10, fast)
            .into_permit()
            .unwrap();
        let mut lagged = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(1),
            fast,
            false,
        ));
        assert!(futures::poll!(lagged.as_mut()).is_pending());
        drop(hold);
        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ra.headroom(&r0, 10).predicted_wait,
            Some(Duration::from_millis(50))
        );
        assert!(
            acquire_copy(
                &global,
                Priority::Normal,
                Some(&ra),
                &r0,
                10,
                Instant::now() + Duration::from_millis(100),
                Duration::from_millis(100),
                fast,
                false,
            )
            .await
            .is_err()
        );
        assert_eq!(
            test_sojourn(&ra.budget(&r0), Priority::High),
            Some(Duration::from_millis(100))
        );
        let mut permit = lagged.await.unwrap();
        permit.activate(fast);
        assert_eq!(test_sojourn(&ra.budget(&r0), Priority::High), None);
        drop(permit);
    }

    #[tokio::test(start_paused = true)]
    async fn activate_was_overdue_sweeps_silent_overdue_peer_and_preserves_sojourn() {
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(test_limits(4));
        let ra = test_replicas(&global, 2);
        let fast = test_timing(10, 10);
        let slow = test_timing(50, 120);
        let hold_a = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 10, fast)
            .into_permit()
            .unwrap();
        let hold_b = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 10, slow)
            .into_permit()
            .unwrap();
        let mut lagged_a = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            Instant::now() + Duration::from_secs(5),
            Duration::from_secs(1),
            fast,
            false,
        ));
        assert!(futures::poll!(lagged_a.as_mut()).is_pending());
        drop(hold_a);
        sleep(Duration::from_millis(20)).await;
        // Sweep lagged_a overdue while hold_b (120 ms overdue_after) is still healthy.
        let _ = ra.headroom(&r0, 10);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            1
        );
        // Queue a waiter that expires at +150 ms (t = 170 ms, after hold_b crossed 120 ms).
        let mut expiring = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            Instant::now() + Duration::from_millis(150),
            Duration::from_millis(150),
            fast,
            false,
        ));
        assert!(futures::poll!(expiring.as_mut()).is_pending());
        sleep(Duration::from_millis(150)).await;
        assert!(expiring.await.is_err());
        assert_eq!(
            test_sojourn(&ra.budget(&r0), Priority::High),
            Some(Duration::from_millis(150))
        );
        let mut permit_a = lagged_a.await.unwrap();
        permit_a.activate(fast);
        assert_eq!(
            ra.budget(&r0)
                .state
                .lock()
                .overdue_count_for(Priority::High),
            1
        );
        assert_eq!(
            test_sojourn(&ra.budget(&r0), Priority::High),
            Some(Duration::from_millis(150))
        );
        drop((permit_a, hold_b));
    }

    #[tokio::test(start_paused = true)]
    async fn cross_priority_completed_release_sojourn_clearing_rules() {
        let timing = test_timing(50, 100);
        let patience = Duration::from_millis(200);

        // 1) Normal completion clears both Normal and High sojourn while a High permit stays
        // overdue.
        let admission = DownloadAdmission::new(test_limits(2));
        let h_overdue = admission
            .try_acquire_with_timing(Priority::High, 4, timing)
            .unwrap();
        let n_complete = admission
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        let mut h_exp = std::pin::pin!(admission.acquire_with_timing(
            Priority::High,
            4,
            Instant::now() + patience,
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        let mut n_exp = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            4,
            Instant::now() + patience,
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(h_exp.as_mut()).is_pending());
        assert!(futures::poll!(n_exp.as_mut()).is_pending());
        sleep(patience).await;
        let _ = h_exp.await.unwrap_err();
        let _ = n_exp.await.unwrap_err();
        assert_eq!(test_sojourn(&admission, Priority::High), Some(patience));
        assert_eq!(test_sojourn(&admission, Priority::Normal), Some(patience));
        drop(n_complete);
        assert_eq!(test_sojourn(&admission, Priority::High), None);
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);
        drop(h_overdue);

        // 2) High completion clears High sojourn, preserves Normal sojourn when a Normal permit is
        // overdue, and clears Normal sojourn when no Normal permit is overdue.
        let admission = DownloadAdmission::new(test_limits(2));
        let n_overdue = admission
            .try_acquire_with_timing(Priority::Normal, 4, timing)
            .unwrap();
        let h_complete = admission
            .try_acquire_with_timing(Priority::High, 4, timing)
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        let mut h_exp = std::pin::pin!(admission.acquire_with_timing(
            Priority::High,
            4,
            Instant::now() + patience,
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        let mut n_exp = std::pin::pin!(admission.acquire_with_timing(
            Priority::Normal,
            4,
            Instant::now() + patience,
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(h_exp.as_mut()).is_pending());
        assert!(futures::poll!(n_exp.as_mut()).is_pending());
        sleep(patience).await;
        let _ = h_exp.await.unwrap_err();
        let _ = n_exp.await.unwrap_err();
        drop(h_complete);
        assert_eq!(test_sojourn(&admission, Priority::High), None);
        assert_eq!(test_sojourn(&admission, Priority::Normal), Some(patience));
        drop(n_overdue);

        let admission = DownloadAdmission::new(test_limits(2));
        let h_stay = admission
            .try_acquire_with_timing(Priority::High, 4, timing)
            .unwrap();
        let h_finish = admission
            .try_acquire_with_timing(Priority::High, 4, timing)
            .unwrap();
        sleep(Duration::from_millis(120)).await;
        let _ = admission
            .acquire_with_timing(
                Priority::Normal,
                4,
                Instant::now() + patience,
                UNHURRIED,
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert_eq!(test_sojourn(&admission, Priority::Normal), Some(patience));
        drop(h_finish);
        assert_eq!(test_sojourn(&admission, Priority::Normal), None);
        drop(h_stay);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_completion_skips_baseline_and_standing_requires_overdue_and_cold_head_wait() {
        // 1) Timed completed permits never train baseline_hold.
        let admission = DownloadAdmission::new(test_limits(1));
        let timed = admission
            .try_acquire_with_timing(Priority::Normal, 4, test_timing(50, 200))
            .unwrap();
        sleep(Duration::from_millis(100)).await;
        drop(timed);
        assert_eq!(admission.state.lock().baseline_hold(Priority::Normal), None);

        // 2) `has_overdue` guard: expired_sojourn >= BURST_WINDOW without overdue permits must not
        // force standing-queue truncation on a fresh burst arrival.
        let pool = DownloadAdmission::new(test_limits(2));
        let h1 = pool
            .try_acquire_with_timing(Priority::Normal, 4, test_timing(100, 2_000))
            .unwrap();
        let h2 = pool
            .try_acquire_with_timing(Priority::Normal, 4, test_timing(400, 2_000))
            .unwrap();
        // Combined req rate = 12.5/s (80 ms wait < 150 ms) so waiter queues and expires at 150 ms
        // while neither permit is overdue.
        let err = pool
            .acquire_with_timing(
                Priority::Normal,
                4,
                Instant::now() + Duration::from_millis(150),
                UNHURRIED,
                test_timing(100, 2_000),
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(
            test_sojourn(&pool, Priority::Normal),
            Some(Duration::from_millis(150))
        );
        // Queue 2 fresh burst waiters (formed_at == now); a 3rd arrival needs 3/12.5 = 240 ms
        // (> 100 ms standing cap, < 5 s burst deadline) and must queue because has_overdue ==
        // false.
        {
            let far = Instant::now() + Duration::from_secs(5);
            let mut b1 = std::pin::pin!(pool.acquire_with_timing(
                Priority::Normal,
                4,
                far,
                Some(Duration::from_millis(50)),
                test_timing(100, 2_000),
                WaitPolicy::HardShed,
            ));
            let mut b2 = std::pin::pin!(pool.acquire_with_timing(
                Priority::Normal,
                4,
                far,
                Some(Duration::from_millis(50)),
                test_timing(100, 2_000),
                WaitPolicy::HardShed,
            ));
            let mut b3 = std::pin::pin!(pool.acquire_with_timing(
                Priority::Normal,
                4,
                far,
                Some(Duration::from_millis(50)),
                test_timing(100, 2_000),
                WaitPolicy::HardShed,
            ));
            assert!(futures::poll!(b1.as_mut()).is_pending());
            assert!(futures::poll!(b2.as_mut()).is_pending());
            assert!(futures::poll!(b3.as_mut()).is_pending());
        }
        drop((h1, h2));

        // 3) Cold-start fallback uses head_wait when predict_wait returns None.
        let cold = DownloadAdmission::new(test_limits(1));
        let _hold = cold.try_acquire(Priority::Normal, 4).unwrap();
        let mut first = std::pin::pin!(cold.acquire(
            Priority::Normal,
            4,
            Instant::now() + Duration::from_secs(5),
            UNHURRIED,
        ));
        assert!(futures::poll!(first.as_mut()).is_pending());
        sleep(Duration::from_millis(150)).await;
        let start = Instant::now();
        let err = cold
            .acquire(
                Priority::Normal,
                4,
                start + Duration::from_millis(100),
                UNHURRIED,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn normal_reserve_constraint_uses_normal_sojourn_not_high_sojourn() {
        let reserved = DownloadAdmission::new(DownloadLimits {
            max_inflight_requests: 4,
            max_inflight_bytes: 100,
            high_priority_reserve_percent: 25,
            ..DownloadLimits::default()
        });
        let r0 = ReplicaName::new("r0").unwrap();
        let timing = test_timing(50, 100);
        let n_holds: Vec<_> = (0..3)
            .map(|_| {
                reserved
                    .try_acquire_with_timing(Priority::Normal, 10, timing)
                    .unwrap()
            })
            .collect();
        let mut h_cancel = try_reserve_copy(&reserved, Priority::High, None, &r0, 10)
            .into_permit()
            .unwrap();
        h_cancel.activate(timing);
        sleep(Duration::from_millis(120)).await;
        let mut h_exp = std::pin::pin!(reserved.acquire_with_timing(
            Priority::High,
            10,
            Instant::now() + Duration::from_millis(500),
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        let mut n_exp = std::pin::pin!(reserved.acquire_with_timing(
            Priority::Normal,
            10,
            Instant::now() + Duration::from_millis(100),
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(h_exp.as_mut()).is_pending());
        assert!(futures::poll!(n_exp.as_mut()).is_pending());
        sleep(Duration::from_millis(100)).await;
        assert!(n_exp.await.is_err());
        sleep(Duration::from_millis(400)).await;
        assert!(h_exp.await.is_err());
        // Cancel High permit (Incomplete): shared has 1 free slot while Normal's 3-slot reserve is
        // still full and High's 500 ms sojourn stays recorded.
        drop(h_cancel);
        assert_eq!(
            test_sojourn(&reserved, Priority::High),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            test_sojourn(&reserved, Priority::Normal),
            Some(Duration::from_millis(100))
        );
        {
            let mut fits = std::pin::pin!(reserved.acquire_with_timing(
                Priority::Normal,
                10,
                Instant::now() + Duration::from_millis(200),
                UNHURRIED,
                timing,
                WaitPolicy::HardShed,
            ));
            assert!(futures::poll!(fits.as_mut()).is_pending());
        }
        let shed_start = Instant::now();
        let err = reserved
            .acquire_with_timing(
                Priority::Normal,
                10,
                shed_start + Duration::from_millis(100),
                UNHURRIED,
                timing,
                WaitPolicy::HardShed,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DownloadError::AdmissionTimeout));
        assert_eq!(shed_start.elapsed(), Duration::ZERO);
        drop(n_holds);
    }

    #[tokio::test(start_paused = true)]
    async fn paired_regrant_unblocks_follower_on_headroom_and_standby() {
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 200,
            max_inflight_requests: 4,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_bytes: Some(100),
                max_inflight_requests: Some(4),
                per_request_overhead_bytes: 0,
            },
            Some(std::sync::Arc::clone(&global)),
        );

        // 1) headroom() evicting an expired paired head must immediately re-grant a fitting live
        // paired follower.
        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 60, None)
            .into_permit()
            .unwrap();
        let mut exp = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            50,
            Instant::now() + Duration::from_millis(50),
            Duration::from_millis(50),
            None,
            false,
        ));
        let mut live = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            20,
            Instant::now() + Duration::from_millis(500),
            Duration::from_millis(500),
            None,
            false,
        ));
        assert!(futures::poll!(exp.as_mut()).is_pending());
        assert!(futures::poll!(live.as_mut()).is_pending());
        sleep(Duration::from_millis(60)).await;
        let hr = ra.headroom(&r0, 10);
        assert!(hr.has_headroom);
        assert_eq!(hr.waiting, 0);
        let p_live = live.await.expect("paired follower granted via headroom()");
        assert!(exp.await.is_err());
        drop((p_live, hold));

        // 2) try_reserve_standby() evicting an expired paired head must re-grant the 30 B live
        // paired follower before attempting its own 20 B reservation (so standby returns None).
        let global = DownloadAdmission::new(DownloadLimits {
            max_inflight_bytes: 200,
            max_inflight_requests: 4,
            high_priority_reserve_percent: 0,
            ..DownloadLimits::default()
        });
        let ra = ReplicaAdmission::new(
            ReplicaLimits {
                max_inflight_bytes: Some(100),
                max_inflight_requests: Some(4),
                per_request_overhead_bytes: 0,
            },
            Some(std::sync::Arc::clone(&global)),
        );
        let hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 60, None)
            .into_permit()
            .unwrap();
        let mut exp = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            50,
            Instant::now() + Duration::from_millis(50),
            Duration::from_millis(50),
            None,
            false,
        ));
        let mut live = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            30,
            Instant::now() + Duration::from_millis(500),
            Duration::from_millis(500),
            None,
            false,
        ));
        assert!(futures::poll!(exp.as_mut()).is_pending());
        assert!(futures::poll!(live.as_mut()).is_pending());
        sleep(Duration::from_millis(60)).await;
        assert!(
            ra.try_reserve_standby(&r0, 20).is_none(),
            "standby must not steal bytes ahead of newly unblocked 30 B paired follower"
        );
        let p_live = live
            .await
            .expect("paired follower granted via try_reserve_standby()");
        assert!(exp.await.is_err());
        drop((p_live, hold));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_global_shrinks_remaining_replica_patience() {
        let r0 = ReplicaName::new("r0").unwrap();
        let global = DownloadAdmission::new(test_limits(2));
        let ra = test_replicas(&global, 1);
        let timing = test_timing(20, 500);
        let r_hold = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 10, timing)
            .into_permit()
            .unwrap();
        let start = Instant::now();
        let mut bounce = std::pin::pin!(acquire_copy(
            &global,
            Priority::Normal,
            Some(&ra),
            &r0,
            10,
            start + Duration::from_secs(5),
            Duration::from_millis(200),
            timing,
            true,
        ));
        assert!(futures::poll!(bounce.as_mut()).is_pending());
        let g_fill = global
            .try_acquire_with_timing(Priority::Normal, 10, timing)
            .unwrap();
        let mut g_high = std::pin::pin!(global.acquire_with_timing(
            Priority::High,
            10,
            start + Duration::from_secs(5),
            UNHURRIED,
            timing,
            WaitPolicy::HardShed,
        ));
        assert!(futures::poll!(g_high.as_mut()).is_pending());

        sleep(Duration::from_millis(150)).await;
        drop(r_hold);
        let g_high_perm = g_high.await.unwrap();
        // Refill r0 while freeing global so `bounce` processes RetryGlobal and re-queues on r0
        // with only 50 ms of remaining replica_patience.
        drop(g_fill);
        let r_refill = try_acquire_copy(&global, Priority::Normal, Some(&ra), &r0, 10, timing)
            .into_permit()
            .unwrap();
        drop(g_high_perm);
        let err = bounce.await.unwrap_err();
        assert!(matches!(
            err,
            super::AcquireError::ReplicaTimeout { queued: true }
        ));
        assert_eq!(
            start.elapsed(),
            Duration::from_millis(200),
            "RetryGlobal must shrink remaining replica_patience instead of resetting to 200 ms"
        );
        drop(r_refill);
    }

    #[derive(Debug, Clone)]
    enum StatefulOp {
        TryAcquire {
            high: bool,
            bytes: u64,
            timed: Option<(u64, u64)>,
            paired: bool,
        },
        ReserveStandby {
            high: bool,
            bytes: u64,
            paired: bool,
        },
        ActivateStandby {
            idx: usize,
            timed: Option<(u64, u64)>,
        },
        Enqueue {
            high: bool,
            bytes: u64,
            ttl_ms: u64,
            timed: Option<(u64, u64)>,
            paired: bool,
        },
        DropPermit(usize),
        CancelWaiter(usize),
        SwapReplica(usize),
        AdvanceMs(u64),
        AdvanceWithoutPoll(u64),
        Headroom {
            high: bool,
            bytes: u64,
        },
    }

    enum StatefulHeld {
        Global(#[expect(dead_code, reason = "held for RAII Drop")] super::DownloadPermit),
        Copy(super::CopyPermit),
    }

    enum StatefulPending {
        Global {
            priority: Priority,
            fut: std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<super::DownloadPermit, DownloadError>>>,
            >,
        },
        Paired {
            fut: std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<super::CopyPermit, super::AcquireError>>,
                >,
            >,
        },
    }

    struct StatefulHarness {
        global: std::sync::Arc<DownloadAdmission>,
        ra: std::sync::Arc<ReplicaAdmission>,
        r0: ReplicaName,
        r1: ReplicaName,
        held: Vec<StatefulHeld>,
        pending: Vec<StatefulPending>,
    }

    impl StatefulHarness {
        fn new() -> Self {
            let global = DownloadAdmission::new(DownloadLimits {
                max_inflight_bytes: 100,
                max_inflight_requests: 6,
                high_priority_reserve_percent: 25,
                ..DownloadLimits::default()
            });
            let ra = ReplicaAdmission::new(
                ReplicaLimits {
                    max_inflight_requests: Some(4),
                    max_inflight_bytes: Some(80),
                    per_request_overhead_bytes: 5,
                },
                Some(std::sync::Arc::clone(&global)),
            );
            Self {
                global,
                ra,
                r0: ReplicaName::new("r0").unwrap(),
                r1: ReplicaName::new("r1").unwrap(),
                held: Vec::new(),
                pending: Vec::new(),
            }
        }

        fn make_timing(timed: Option<(u64, u64)>) -> Option<PermitTiming> {
            timed.map(|(h, mult)| PermitTiming {
                expected_hold: Duration::from_millis(h),
                overdue_after: Duration::from_millis(h * mult),
            })
        }

        fn assert_work_conserving(label: &str, admission: &DownloadAdmission) {
            let now = Instant::now();
            let state = admission.state.lock();
            for priority in [Priority::High, Priority::Normal] {
                if let Some(front) = state.queue(priority).front() {
                    if front.deadline > now && !front.tx.is_closed() {
                        assert!(
                            state.free_requests(priority, admission.caps) == 0
                                || front.bytes > state.free_bytes(priority, admission.caps),
                            "{label}: a fitting {priority:?} head waiter is stranded"
                        );
                    }
                    break;
                }
            }
        }

        fn check_all(&self) {
            self.global.state.lock().assert_invariants(self.global.caps);
            Self::assert_work_conserving("global", &self.global);
            let r0 = self.ra.budget(&self.r0);
            r0.state.lock().assert_invariants(self.ra.caps);
            Self::assert_work_conserving("r0", &r0);
            let r1 = self.ra.budget(&self.r1);
            r1.state.lock().assert_invariants(self.ra.caps);
            Self::assert_work_conserving("r1", &r1);
        }

        async fn enqueue(
            &mut self,
            prio: Priority,
            bytes: u64,
            ttl_ms: u64,
            timing: Option<PermitTiming>,
            paired: bool,
        ) {
            let dl = Instant::now() + Duration::from_millis(ttl_ms);
            if paired {
                let (g, ra_c, r0_c) = (
                    std::sync::Arc::clone(&self.global),
                    std::sync::Arc::clone(&self.ra),
                    self.r0.clone(),
                );
                let mut fut = Box::pin(async move {
                    acquire_copy(
                        &g,
                        prio,
                        Some(&ra_c),
                        &r0_c,
                        bytes,
                        dl,
                        Duration::from_millis(ttl_ms),
                        timing,
                        false,
                    )
                    .await
                });
                match futures::poll!(fut.as_mut()) {
                    std::task::Poll::Ready(Ok(p)) => self.held.push(StatefulHeld::Copy(p)),
                    std::task::Poll::Ready(Err(_)) => {}
                    std::task::Poll::Pending => self.pending.push(StatefulPending::Paired { fut }),
                }
            } else {
                let g = std::sync::Arc::clone(&self.global);
                let mut fut = Box::pin(async move {
                    g.acquire_with_timing(prio, bytes, dl, UNHURRIED, timing, WaitPolicy::HardShed)
                        .await
                });
                match futures::poll!(fut.as_mut()) {
                    std::task::Poll::Ready(Ok(p)) => self.held.push(StatefulHeld::Global(p)),
                    std::task::Poll::Ready(Err(_)) => {}
                    std::task::Poll::Pending => self.pending.push(StatefulPending::Global {
                        priority: prio,
                        fut,
                    }),
                }
            }
        }

        async fn poll_ready_pending(&mut self) {
            let mut still = Vec::with_capacity(self.pending.len());
            for mut p in std::mem::take(&mut self.pending) {
                match &mut p {
                    StatefulPending::Global { fut, .. } => match futures::poll!(fut.as_mut()) {
                        std::task::Poll::Ready(Ok(perm)) => {
                            self.held.push(StatefulHeld::Global(perm));
                        }
                        std::task::Poll::Ready(Err(_)) => {}
                        std::task::Poll::Pending => still.push(p),
                    },
                    StatefulPending::Paired { fut } => match futures::poll!(fut.as_mut()) {
                        std::task::Poll::Ready(Ok(perm)) => {
                            self.held.push(StatefulHeld::Copy(perm));
                        }
                        std::task::Poll::Ready(Err(_)) => {}
                        std::task::Poll::Pending => still.push(p),
                    },
                }
            }
            self.pending = still;
        }

        async fn cancel_waiter(&mut self, idx: usize) {
            self.poll_ready_pending().await;
            if self.pending.is_empty() {
                return;
            }
            let idx = idx % self.pending.len();
            let is_non_head_global = matches!(self.pending[idx], StatefulPending::Global { .. })
                && self.pending[..idx].iter().any(|p| {
                    matches!(
                        (p, &self.pending[idx]),
                        (
                            StatefulPending::Global { priority: a, .. },
                            StatefulPending::Global { priority: b, .. }
                        ) if a == b
                    )
                });
            let prio_before = match &self.pending[idx] {
                StatefulPending::Global { priority, .. } => Some(*priority),
                StatefulPending::Paired { .. } => None,
            };
            let head_before = prio_before.map(|p| self.global.headroom(p, 1).head_wait);
            let rates_before = self.global.state.lock().healthy_rates_snapshot();
            drop(self.pending.remove(idx));
            if is_non_head_global && let (Some(p), Some(before)) = (prio_before, head_before) {
                let after = self.global.headroom(p, 1).head_wait;
                assert!(
                    after >= before,
                    "non-head cancel decreased head_wait: {before:?} -> {after:?}"
                );
                assert_eq!(
                    self.global.state.lock().healthy_rates_snapshot(),
                    rates_before,
                    "non-head cancel perturbed healthy rates"
                );
            }
        }

        async fn advance_ms(&mut self, ms: u64) {
            sleep(Duration::from_millis(ms)).await;
            self.poll_ready_pending().await;
        }

        fn priority(high: bool) -> Priority {
            if high {
                Priority::High
            } else {
                Priority::Normal
            }
        }

        fn try_acquire(&mut self, high: bool, bytes: u64, timed: Option<(u64, u64)>, paired: bool) {
            let prio = Self::priority(high);
            let timing = Self::make_timing(timed);
            if paired {
                if let Some(p) =
                    try_acquire_copy(&self.global, prio, Some(&self.ra), &self.r0, bytes, timing)
                        .into_permit()
                {
                    self.held.push(StatefulHeld::Copy(p));
                }
            } else if let Some(p) = self.global.try_acquire_with_timing(prio, bytes, timing) {
                self.held.push(StatefulHeld::Global(p));
            }
        }

        async fn apply(&mut self, op: StatefulOp) {
            match op {
                StatefulOp::TryAcquire {
                    high,
                    bytes,
                    timed,
                    paired,
                } => self.try_acquire(high, bytes, timed, paired),
                StatefulOp::ReserveStandby {
                    high,
                    bytes,
                    paired,
                } => {
                    let ra = paired.then_some(self.ra.as_ref());
                    if let Some(p) =
                        try_reserve_copy(&self.global, Self::priority(high), ra, &self.r0, bytes)
                            .into_permit()
                    {
                        self.held.push(StatefulHeld::Copy(p));
                    }
                }
                StatefulOp::ActivateStandby { idx, timed } if !self.held.is_empty() => {
                    let idx = idx % self.held.len();
                    if let StatefulHeld::Copy(copy) = &mut self.held[idx] {
                        copy.activate(Self::make_timing(timed));
                    }
                }
                StatefulOp::Enqueue {
                    high,
                    bytes,
                    ttl_ms,
                    timed,
                    paired,
                } => {
                    self.enqueue(
                        Self::priority(high),
                        bytes,
                        ttl_ms,
                        Self::make_timing(timed),
                        paired,
                    )
                    .await;
                }
                StatefulOp::DropPermit(idx) if !self.held.is_empty() => {
                    let idx = idx % self.held.len();
                    self.held.swap_remove(idx);
                }
                StatefulOp::CancelWaiter(idx) => self.cancel_waiter(idx).await,
                StatefulOp::SwapReplica(idx) if !self.held.is_empty() => {
                    let idx = idx % self.held.len();
                    if let StatefulHeld::Copy(copy) = &mut self.held[idx] {
                        let new_r = if copy.global_token.standby {
                            self.ra.try_reserve_standby(&self.r1, 10)
                        } else {
                            self.ra.try_acquire(&self.r1, 10)
                        };
                        if let Some(new_r) = new_r {
                            copy.swap_replica(Some(new_r));
                        }
                    }
                }
                StatefulOp::AdvanceMs(ms) => self.advance_ms(ms).await,
                StatefulOp::AdvanceWithoutPoll(ms) => sleep(Duration::from_millis(ms)).await,
                StatefulOp::Headroom { high, bytes } => {
                    let _ = self.global.headroom(Self::priority(high), bytes);
                    let _ = self.ra.headroom(&self.r0, bytes);
                }
                StatefulOp::DropPermit(_)
                | StatefulOp::SwapReplica(_)
                | StatefulOp::ActivateStandby { .. } => {}
            }
        }

        async fn drain_and_verify_idle(mut self) {
            let drain_now = Instant::now();
            self.held.clear();
            // Poll without advancing virtual time: once all held permits drop, every fitting live
            // waiter (and any expired waiter behind it) must resolve immediately with zero
            // stranding.
            loop {
                let mut progressed = false;
                let mut still = Vec::new();
                for mut p in std::mem::take(&mut self.pending) {
                    let ready = match &mut p {
                        StatefulPending::Global { fut, .. } => match futures::poll!(fut.as_mut()) {
                            std::task::Poll::Ready(res) => {
                                drop(res);
                                true
                            }
                            std::task::Poll::Pending => false,
                        },
                        StatefulPending::Paired { fut } => match futures::poll!(fut.as_mut()) {
                            std::task::Poll::Ready(res) => {
                                drop(res);
                                true
                            }
                            std::task::Poll::Pending => false,
                        },
                    };
                    if ready {
                        progressed = true;
                    } else {
                        still.push(p);
                    }
                }
                self.pending = still;
                if !progressed {
                    break;
                }
            }
            assert!(
                self.pending.is_empty(),
                "stranded {} waiter(s) after draining all permits",
                self.pending.len()
            );
            assert_eq!(Instant::now(), drain_now);
            self.check_all();
            assert_eq!(self.global.state.lock().total_reserved_requests(), 0);
            assert_eq!(self.global.state.lock().total_reserved_bytes(), 0);
            assert!(!self.global.state.lock().has_waiters());
            assert_eq!(
                self.ra
                    .budget(&self.r0)
                    .state
                    .lock()
                    .total_reserved_requests(),
                0
            );
            assert!(!self.ra.budget(&self.r0).state.lock().has_waiters());
            assert_eq!(
                self.ra
                    .budget(&self.r1)
                    .state
                    .lock()
                    .total_reserved_requests(),
                0
            );
            assert!(!self.ra.budget(&self.r1).state.lock().has_waiters());
        }
    }

    async fn run_stateful_case(ops: Vec<StatefulOp>) {
        let mut harness = StatefulHarness::new();
        for op in ops {
            harness.apply(op).await;
            harness.check_all();
        }
        harness.drain_and_verify_idle().await;
    }

    #[test]
    fn budget_state_stateful_proptest_invariants() {
        use proptest::{
            collection, prop_oneof,
            strategy::Strategy,
            test_runner::{Config as ProptestConfig, TestRunner},
        };

        let timed_strat = proptest::option::of((5u64..=200, 1u64..=4));
        let op_strat = prop_oneof![
            4 => (proptest::bool::ANY, 1u64..=40, timed_strat.clone(), proptest::bool::ANY)
                .prop_map(|(high, bytes, timed, paired)| StatefulOp::TryAcquire { high, bytes, timed, paired }),
            2 => (proptest::bool::ANY, 1u64..=40, proptest::bool::ANY)
                .prop_map(|(high, bytes, paired)| StatefulOp::ReserveStandby { high, bytes, paired }),
            2 => (0usize..16, timed_strat.clone())
                .prop_map(|(idx, timed)| StatefulOp::ActivateStandby { idx, timed }),
            4 => (proptest::bool::ANY, 1u64..=40, 10u64..=300, timed_strat, proptest::bool::ANY)
                .prop_map(|(high, bytes, ttl_ms, timed, paired)| StatefulOp::Enqueue { high, bytes, ttl_ms, timed, paired }),
            3 => (0usize..16).prop_map(StatefulOp::DropPermit),
            3 => (0usize..16).prop_map(StatefulOp::CancelWaiter),
            1 => (0usize..16).prop_map(StatefulOp::SwapReplica),
            3 => (1u64..=80).prop_map(StatefulOp::AdvanceMs),
            3 => (1u64..=120).prop_map(StatefulOp::AdvanceWithoutPoll),
            2 => (proptest::bool::ANY, 1u64..=40).prop_map(|(high, bytes)| StatefulOp::Headroom { high, bytes }),
        ];

        let mut runner = TestRunner::new(ProptestConfig {
            cases: 96,
            ..ProptestConfig::default()
        });
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();

        runner
            .run(&collection::vec(op_strat, 1..=50), |ops| {
                rt.block_on(run_stateful_case(ops));
                Ok(())
            })
            .unwrap();
    }
}
