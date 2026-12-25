use std::{
    collections::VecDeque,
    future::poll_fn,
    pin::Pin,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

use tokio::{
    select,
    time::{Instant, sleep_until},
};

use super::{
    DownloadError, DownloadOutput, DownloadRequest, DownloadScheduler, Hedge, HedgePhase,
    HedgeTimer, ObjectPiece, PreparedRead, ReadAttempt, ReplicaDeadline, ReplicaOperation,
    RequestTimeline,
};
#[cfg(test)]
use crate::object_store::simulation::{self, AttemptKind};
use crate::{
    object_store::{
        admission::{
            AcquireError, CopyPermit, PermitTiming, TryAcquireCopy, try_acquire_copy,
            try_reserve_backup_copy,
        },
        budget::{HedgePermit, RetryPermit},
        stats::{LatencyModel, ProbePermit, RoutingSnapshot, ScheduledRescue},
    },
    types::{ReplicaList, ReplicaName},
};

const MAX_CONCURRENT_COPIES: usize = 3;

enum VisitedReplicas {
    Mask(u64),
    Bits(Vec<bool>),
}

impl VisitedReplicas {
    fn new(len: usize) -> Self {
        if len <= u64::BITS as usize {
            Self::Mask(0)
        } else {
            Self::Bits(vec![false; len])
        }
    }

    fn contains(&self, index: usize) -> bool {
        match self {
            Self::Mask(mask) => (*mask & (1u64 << index)) != 0,
            Self::Bits(bits) => bits[index],
        }
    }

    fn insert(&mut self, index: usize) {
        match self {
            Self::Mask(mask) => *mask |= 1u64 << index,
            Self::Bits(bits) => bits[index] = true,
        }
    }
}

struct Completion {
    index: usize,
    is_primary: bool,
    is_hedge: bool,
    final_wait: bool,
    result: Result<ObjectPiece, AcquireError>,
}

async fn next_completion<F: Future<Output = Completion>>(
    copies: &mut Vec<(usize, Pin<Box<F>>)>,
) -> Completion {
    let (position, completion) = poll_fn(|context| {
        for (position, (_, future)) in copies.iter_mut().enumerate() {
            if let Poll::Ready(completion) = future.as_mut().poll(context) {
                return Poll::Ready((position, completion));
            }
        }
        Poll::Pending
    })
    .await;
    drop(copies.remove(position));
    completion
}

fn priority(error: &DownloadError) -> u8 {
    match error {
        DownloadError::NoSuchKey => 0,
        DownloadError::RangeNotSatisfied { .. } => 1,
        DownloadError::AdmissionTimeout => 2,
        DownloadError::Timeout { .. } => 3,
        DownloadError::UnknownReplica
        | DownloadError::InvalidObjectState(_)
        | DownloadError::InvalidResponse(_)
        | DownloadError::BodyStreaming(_)
        | DownloadError::Overloaded(_)
        | DownloadError::Unknown(_)
        | DownloadError::ObjectTooLarge { .. }
        | DownloadError::AdmissionExhausted { .. }
        | DownloadError::Conflict => 4,
    }
}

/// Whether a copy gave up in the local per-replica queue before contacting the backend.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum LocalQueue {
    #[default]
    NotTimedOut,
    /// Timed out once in the local queue; eligible for one requeue or immediate retry.
    TimedOut,
    /// Currently running a requeued or immediate-retry attempt.
    Requeued,
    /// Timed out on a requeued attempt; eligible only for immediate admission once free.
    Exhausted,
}

impl LocalQueue {
    const fn can_retry_immediately(self) -> bool {
        matches!(self, Self::TimedOut | Self::Exhausted)
    }
}

#[derive(Default)]
#[cfg_attr(test, derive(Clone))]
struct ReplicaState {
    tried: bool,
    local_queue: LocalQueue,
    body_failed: bool,
    error: Option<(usize, DownloadError)>,
}

impl ReplicaState {
    fn settled(&self) -> bool {
        self.error
            .as_ref()
            .is_some_and(|(_, error)| error.repeats_within_replica())
    }
}

#[cfg_attr(test, derive(Clone))]
struct ReplicaStates {
    replicas: Vec<ReplicaState>,
    failure_sequence: usize,
    largest_object_size: Option<u64>,
}

impl ReplicaStates {
    fn new(replica_count: usize) -> Self {
        Self {
            replicas: std::iter::repeat_with(ReplicaState::default)
                .take(replica_count)
                .collect(),
            failure_sequence: 0,
            largest_object_size: None,
        }
    }

    /// A conclusive error settles the replica. Otherwise keep its highest-priority error.
    /// Sequence numbers preserve the latest diagnostic across equally relevant replica errors.
    fn record(&mut self, index: usize, error: DownloadError) {
        if let DownloadError::RangeNotSatisfied { object_size, .. } = &error {
            self.largest_object_size = self.largest_object_size.max(*object_size);
        }
        let replica = &mut self.replicas[index];
        if let Some((_, previous)) = &replica.error
            && !error.repeats_within_replica()
            && (previous.repeats_within_replica() || priority(&error) < priority(previous))
        {
            return;
        }
        self.failure_sequence += 1;
        replica.error = Some((self.failure_sequence, error));
    }

    fn into_error(
        self,
        replicas: &[ReplicaName],
        retry_budget_exhausted: bool,
        elapsed: Duration,
    ) -> DownloadError {
        let first_unsettled = self.replicas.iter().position(|replica| !replica.settled());
        let mut last_error = self
            .replicas
            .into_iter()
            .filter_map(|replica| replica.error)
            .max_by_key(|(sequence, error)| (priority(error), *sequence))
            .map(|(_, error)| error);
        if let Some(DownloadError::RangeNotSatisfied { object_size, .. }) = &mut last_error {
            *object_size = self.largest_object_size;
        }
        match (last_error, first_unsettled) {
            (
                None | Some(DownloadError::NoSuchKey | DownloadError::RangeNotSatisfied { .. }),
                Some(_),
            ) if retry_budget_exhausted => DownloadError::Overloaded(
                "Replica retry budget exhausted during widespread overload".to_owned(),
            ),
            (
                Some(DownloadError::NoSuchKey | DownloadError::RangeNotSatisfied { .. }),
                Some(index),
            ) => DownloadError::Timeout {
                replica: replicas[index].clone(),
                timeout: elapsed,
            },
            (Some(error), _) => error,
            (None, _) => DownloadError::Unknown("No replica could complete the read".to_owned()),
        }
    }
}

enum AttemptCredit {
    Hedge(HedgePhase, HedgePermit),
    Retry(RetryPermit),
}

struct AttemptPermits {
    admission: CopyPermit,
    credit: Option<AttemptCredit>,
}

struct BackupPermit {
    replica_idx: usize,
    permit: CopyPermit,
}

struct InFlightCopy<'a>(&'a AtomicUsize);

impl Drop for InFlightCopy<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ReplicaRequest<'a> {
    scheduler: &'a DownloadScheduler,
    download: DownloadRequest<'a>,
    bytes: u64,
    read: &'a dyn PreparedRead,
    download_deadline: Instant,
    deadlines: Vec<ReplicaDeadline>,
    primary_timeline: RequestTimeline,
    /// Response length announced to a finished copy.
    finished_body_bytes: OnceLock<u64>,
    copies_in_flight: AtomicUsize,
    /// Whether a copy started while another was in flight.
    hedged: AtomicBool,
    /// The early hedge that started, if any.
    started_hedge: OnceLock<(HedgePhase, usize)>,
}

struct CopyAttempt {
    index: usize,
    model: LatencyModel,
    is_primary: bool,
    has_escape_peers: bool,
    #[cfg(test)]
    kind: AttemptKind,
    probe: Option<ProbePermit>,
    permits: Option<AttemptPermits>,
}

impl ReplicaRequest<'_> {
    fn body_bytes(&self) -> Option<u64> {
        self.primary_timeline
            .announced_body_bytes()
            .or_else(|| self.finished_body_bytes.get().copied())
    }

    /// Allow each unmeasured phase half of a replica's share of the download timeout, within
    /// its own timeout.
    fn unmeasured(&self) -> Duration {
        let policy = self.scheduler.policy;
        policy
            .replica_share(self.download.replicas.len())
            .min(policy.replica_timeout)
            / 2
    }

    fn output(
        &self,
        piece: ObjectPiece,
        primary: usize,
        used: usize,
        start: Instant,
        is_hedge: bool,
    ) -> DownloadOutput {
        let hedge = self.started_hedge.get().map(|&(phase, replica)| Hedge {
            phase,
            same_replica: replica == primary,
            won: is_hedge,
        });
        DownloadOutput {
            piece,
            primary_replica_idx: primary,
            used_replica_idx: used,
            latency: start.elapsed(),
            hedged: self.hedged.load(Ordering::Relaxed),
            hedge,
        }
    }

    async fn attempt(&self, copy: CopyAttempt) -> Completion {
        let CopyAttempt {
            index,
            model,
            is_primary,
            has_escape_peers,
            #[cfg(test)]
            kind,
            probe,
            permits,
        } = copy;
        let own_timeline = RequestTimeline::default();
        let timeline = if is_primary {
            &self.primary_timeline
        } else {
            &own_timeline
        };
        let (admission, credit) = match permits {
            Some(permits) => (Some(permits.admission), permits.credit),
            None => (None, None),
        };
        let is_hedge = matches!(credit, Some(AttemptCredit::Hedge(..)));
        let replica = &self.download.replicas[index];
        let result = ReplicaOperation {
            scheduler: self.scheduler,
            replica,
            bytes: self.bytes,
            model,
            timeline,
            deadline: &self.deadlines[index],
            unmeasured: self.unmeasured(),
            has_escape_peers,
            probe,
        }
        .execute(admission, async move |deadline| {
            let _hedge = match credit {
                Some(AttemptCredit::Hedge(phase, permit)) => {
                    let _ = self.started_hedge.set((phase, index));
                    Some(permit.start())
                }
                Some(AttemptCredit::Retry(permit)) => {
                    permit.start();
                    None
                }
                None => None,
            };
            let overlaps = self.copies_in_flight.fetch_add(1, Ordering::Relaxed) > 0;
            if overlaps {
                self.hedged.store(true, Ordering::Relaxed);
            }
            let _in_flight = InFlightCopy(&self.copies_in_flight);
            let fetch = self.scheduler.fetch_piece(
                self.read,
                ReadAttempt {
                    index,
                    replica_name: replica,
                    object: self.download.object,
                    range: self.download.range,
                    object_size: self.download.object_size,
                    checksum: self.download.checksum,
                    deadline,
                    is_hedge,
                    timeline,
                },
            );
            #[cfg(test)]
            let fetch = simulation::record_copy(
                self.download.object,
                replica,
                self.bytes,
                kind,
                overlaps,
                fetch,
            );
            fetch.await
        })
        .await;
        if let Some(bytes) = timeline.announced_body_bytes() {
            let _ = self.finished_body_bytes.set(bytes);
        }
        Completion {
            index,
            is_primary,
            is_hedge,
            final_wait: !has_escape_peers,
            result,
        }
    }
}

/// Completes with the rescue whose timer fires next, or never once none remain.
async fn next_rescue(rescues: &mut VecDeque<ScheduledRescue>, start: Instant) -> ScheduledRescue {
    let Some(&rescue) = rescues.front() else {
        return std::future::pending().await;
    };
    sleep_until(start + rescue.after).await;
    rescues.pop_front();
    rescue
}

#[derive(Debug, Clone, Copy)]
enum Trigger {
    Fallback,
    Rescue(ScheduledRescue),
    Hedge(HedgePhase),
}

struct Followups<'a> {
    request: &'a ReplicaRequest<'a>,
    states: ReplicaStates,
    /// Replica currently driving `primary_timeline` and early hedging (advances on escape from a
    /// pre-start primary queue timeout).
    primary_idx: usize,
    /// Whether a failed body was retried against its replica.
    retried: bool,
    /// Whether a final per-replica wait cap has already been spent, preventing repeated 1 s waits.
    final_queue_exhausted: bool,
    retry_budget_exhausted: bool,
    backup_admission: Option<BackupPermit>,
}

impl Followups<'_> {
    fn started(&mut self, index: usize) {
        let replica = &mut self.states.replicas[index];
        replica.tried = true;
        if replica.local_queue.can_retry_immediately() {
            replica.local_queue = LocalQueue::Requeued;
        }
    }

    fn failed(&mut self, index: usize, error: DownloadError) {
        let replica = &mut self.states.replicas[index];
        replica.body_failed |= error.should_retry_same_replica();
        self.states.record(index, error);
    }

    fn into_error(self, elapsed: Duration) -> DownloadError {
        self.states.into_error(
            self.request.download.replicas,
            self.retry_budget_exhausted,
            elapsed,
        )
    }

    /// A later copy needs the time its replica would allow before a timeout counts as a
    /// failure, within the replica's shared deadline.
    fn has_time(&self, routing: &RoutingSnapshot, index: usize, now: Instant) -> bool {
        let request = self.request;
        request.deadlines[index]
            .expires_at()
            .is_none_or(|deadline| {
                let expected = routing.model(index).timeout_allowance(
                    request.bytes,
                    request.body_bytes(),
                    request.unmeasured(),
                );
                deadline.saturating_duration_since(now) > expected
            })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal follow-up selector keeping eligibility criteria in one place"
    )]
    fn select_replica(
        &self,
        routing: &RoutingSnapshot,
        trigger: Trigger,
        idle: bool,
        now: Instant,
        remaining: Duration,
        excluded: &VisitedReplicas,
        allow_body_retry: bool,
    ) -> Option<usize> {
        let untried =
            |index: usize| !self.states.replicas[index].tried && !excluded.contains(index);
        let untried_or_escaped = |index: usize| {
            (!self.states.replicas[index].tried
                || self.states.replicas[index]
                    .local_queue
                    .can_retry_immediately())
                && !excluded.contains(index)
        };
        match trigger {
            Trigger::Rescue(rescue) => (!excluded.contains(rescue.index)
                && routing.feasible(rescue.index, rescue.budget))
            .then_some(rescue.index),
            Trigger::Hedge(_) => routing
                .best(
                    |index| {
                        untried_or_escaped(index)
                            && !routing.overloaded(index)
                            && routing.feasible(index, remaining)
                            && routing.has_headroom(index)
                    },
                    remaining,
                )
                .or_else(|| {
                    let primary = self.primary_idx;
                    (!excluded.contains(primary)
                        && !routing.overloaded(primary)
                        && routing.has_headroom(primary)
                        && self.has_time(routing, primary, now))
                    .then_some(primary)
                }),
            Trigger::Fallback => routing.best(untried, remaining).or_else(|| {
                if !idle {
                    return None;
                }
                if allow_body_retry
                    && !self.retried
                    && let Some(index) = routing.best(
                        |index| {
                            let replica = &self.states.replicas[index];
                            !excluded.contains(index)
                                && replica.body_failed
                                && !replica.settled()
                                && self.has_time(routing, index, now)
                        },
                        remaining,
                    )
                {
                    return Some(index);
                }
                routing.best(
                    |index| {
                        let replica = &self.states.replicas[index];
                        let can_queue = replica.local_queue == LocalQueue::TimedOut
                            && !self.final_queue_exhausted;
                        replica.local_queue.can_retry_immediately()
                            && !excluded.contains(index)
                            && (can_queue || routing.has_headroom(index))
                    },
                    remaining,
                )
            }),
        }
    }

    /// Selects a follow-up replica and, when immediate admission is required, claims capacity
    /// while skipping replicas whose per-replica budget is full.
    #[expect(
        clippy::too_many_arguments,
        reason = "internal follow-up admission loop"
    )]
    fn select_and_admit(
        &mut self,
        routing: &RoutingSnapshot,
        trigger: Trigger,
        idle: bool,
        now: Instant,
        remaining: Duration,
        overloaded: bool,
        allow_body_retry: bool,
    ) -> Option<(usize, bool, Option<CopyPermit>)> {
        let early = matches!(trigger, Trigger::Hedge(_));
        let scheduler = self.request.scheduler;
        let mut excluded = VisitedReplicas::new(self.request.download.replicas.len());
        loop {
            let index = self.select_replica(
                routing,
                trigger,
                idle,
                now,
                remaining,
                &excluded,
                allow_body_retry,
            )?;
            let local_queue = self.states.replicas[index].local_queue;
            let retrying =
                !early && self.states.replicas[index].tried && !local_queue.can_retry_immediately();
            let immediate_only = early
                || retrying
                || overloaded
                || self.final_queue_exhausted
                || local_queue == LocalQueue::Exhausted;
            let record_denied = (overloaded || self.final_queue_exhausted)
                && !retrying
                && matches!(trigger, Trigger::Fallback);
            if let Some(backup) = &mut self.backup_admission {
                match &scheduler.replica_admission {
                    None => {
                        backup.replica_idx = index;
                        return Some((index, retrying, None));
                    }
                    Some(_) if backup.replica_idx == index => {
                        return Some((index, retrying, None));
                    }
                    Some(replica_admission) => {
                        if let Some(new_replica) = replica_admission.try_reserve_standby(
                            &self.request.download.replicas[index],
                            self.request.bytes,
                        ) {
                            backup.permit.swap_replica(Some(new_replica));
                            backup.replica_idx = index;
                            return Some((index, retrying, None));
                        }
                        if matches!(trigger, Trigger::Rescue(_)) {
                            // Keep the reserved backup intact rather than dropping its global slot
                            // to queue on a saturated rescue target.
                            return None;
                        }
                        if immediate_only {
                            if record_denied {
                                self.states.record(index, DownloadError::AdmissionTimeout);
                            }
                            excluded.insert(index);
                            continue;
                        }
                        if !self.states.replicas[backup.replica_idx].tried
                            && !excluded.contains(backup.replica_idx)
                        {
                            // Skip a saturated non-backup fallback while the pre-reserved backup
                            // is still eligible so fallback consumes its reserved slot.
                            excluded.insert(index);
                            continue;
                        }
                        // Reserved backup is no longer eligible: drop its permit before queueing
                        // so we never hold global memory while waiting.
                        self.backup_admission = None;
                        return Some((index, retrying, None));
                    }
                }
            }
            // Hedges, retries, overload copies, exhausted replicas, and fallbacks after a final
            // wait never queue for admission, so a copy cannot spend a credit or repeat a final
            // wait.
            if !immediate_only {
                return Some((index, retrying, None));
            }
            let timing = routing.model(index).permit_timing(self.request.bytes);
            match scheduler.try_acquire_copy(
                &self.request.download.replicas[index],
                self.request.bytes,
                timing,
            ) {
                TryAcquireCopy::Acquired(permit) => return Some((index, retrying, Some(permit))),
                TryAcquireCopy::ReplicaFull => {
                    if record_denied {
                        self.states.record(index, DownloadError::AdmissionTimeout);
                    }
                    excluded.insert(index);
                }
                TryAcquireCopy::GlobalFull if retrying && !overloaded => {
                    excluded.insert(index);
                }
                TryAcquireCopy::GlobalFull => {
                    if record_denied {
                        self.states.record(index, DownloadError::AdmissionTimeout);
                    }
                    return None;
                }
            }
        }
    }

    /// Prefer untried replicas. Retry a failed body only after other copies finish,
    /// at most once per download and within the retry budget.
    fn next(&mut self, trigger: Trigger, idle: bool) -> Option<CopyAttempt> {
        if let Trigger::Rescue(rescue) = trigger
            && self.states.replicas[rescue.index].tried
            && !self.states.replicas[rescue.index]
                .local_queue
                .can_retry_immediately()
        {
            return None;
        }
        let is_fallback = matches!(trigger, Trigger::Fallback);
        if is_fallback {
            self.retry_budget_exhausted = false;
        }
        let now = Instant::now();
        let remaining = self
            .request
            .download_deadline
            .saturating_duration_since(now);
        if remaining.is_zero() {
            return None;
        }
        let scheduler = self.request.scheduler;
        let mut routing = scheduler.stats.snapshot(
            self.request.download.replicas,
            self.request.bytes,
            scheduler.policy,
            scheduler.replica_admission.as_deref(),
        );
        if let Some(backup) = &self.backup_admission {
            routing.mark_reserved_headroom(backup.replica_idx);
        }
        let overloaded = routing.all_overloaded();
        let (index, retrying, admission, credit) = {
            let mut allow_body_retry = true;
            loop {
                let (index, retrying, admission) = self.select_and_admit(
                    &routing,
                    trigger,
                    idle,
                    now,
                    remaining,
                    overloaded,
                    allow_body_retry,
                )?;
                let credit = if let Trigger::Hedge(phase) = trigger {
                    Some(AttemptCredit::Hedge(
                        phase,
                        scheduler
                            .attempt_budget
                            .try_hedge(&self.request.download.replicas[index])?,
                    ))
                } else if overloaded || retrying {
                    let Some(permit) = scheduler.attempt_budget.try_retry() else {
                        if retrying && !overloaded {
                            allow_body_retry = false;
                            continue;
                        }
                        if overloaded && is_fallback {
                            self.retry_budget_exhausted = true;
                        }
                        return None;
                    };
                    Some(AttemptCredit::Retry(permit))
                } else {
                    None
                };
                break (index, retrying, admission, credit);
            }
        };
        let admission = admission.or_else(|| {
            self.backup_admission
                .take_if(|backup| backup.replica_idx == index)
                .map(|backup| backup.permit)
        });
        self.retried |= retrying;
        let permits = admission.map(|admission| AttemptPermits { admission, credit });
        self.started(index);
        let has_escape_peers = self.states.replicas[index].local_queue != LocalQueue::Requeued
            && self
                .states
                .replicas
                .iter()
                .enumerate()
                .any(|(peer, replica)| {
                    !replica.tried && routing.worth_escaping_to(peer, remaining)
                });
        Some(CopyAttempt {
            index,
            model: routing.model(index).clone(),
            is_primary: false,
            has_escape_peers,
            #[cfg(test)]
            kind: match trigger {
                Trigger::Hedge(_) => AttemptKind::EarlyHedge,
                Trigger::Rescue(_) => AttemptKind::DeadlineRescue,
                Trigger::Fallback if retrying => AttemptKind::BodyRetry,
                Trigger::Fallback => AttemptKind::Fallback,
            },
            probe: None,
            permits,
        })
    }
}

impl DownloadScheduler {
    fn try_reserve_backup_copy(&self, replica: &ReplicaName, bytes: u64) -> TryAcquireCopy {
        try_reserve_backup_copy(
            &self.shared.admission,
            self.priority,
            self.replica_admission.as_deref(),
            replica,
            bytes,
        )
    }

    fn try_acquire_copy(
        &self,
        replica: &ReplicaName,
        bytes: u64,
        timing: Option<PermitTiming>,
    ) -> TryAcquireCopy {
        try_acquire_copy(
            &self.shared.admission,
            self.priority,
            self.replica_admission.as_deref(),
            replica,
            bytes,
            timing,
        )
    }

    /// Conclusive errors settle a replica, so its remaining copies cannot keep the download
    /// waiting.
    pub(super) async fn download_replicas(
        &self,
        download: DownloadRequest<'_>,
        bytes: u64,
        read: &dyn PreparedRead,
    ) -> Result<DownloadOutput, DownloadError> {
        self.shared.admission.check_fits(self.priority, bytes)?;
        if let Some(replica_admission) = &self.replica_admission {
            replica_admission.check_fits(bytes)?;
        }
        let start = Instant::now();
        let deadline = start
            .checked_add(self.policy.download_timeout)
            .ok_or_else(|| {
                DownloadError::Unknown(
                    "Download timeout exceeds the clock's supported range".to_owned(),
                )
            })?;
        let routing = self.stats.snapshot(
            download.replicas,
            bytes,
            self.policy,
            self.replica_admission.as_deref(),
        );
        let (primary_copy, backup_admission) = self.prepare_primary(
            download.replicas,
            bytes,
            deadline.saturating_duration_since(Instant::now()),
            &routing,
        );
        let replica_count = download.replicas.len();
        let request = ReplicaRequest {
            scheduler: self,
            download,
            bytes,
            read,
            download_deadline: deadline,
            deadlines: (0..replica_count)
                .map(|_| ReplicaDeadline::new(deadline))
                .collect(),
            primary_timeline: RequestTimeline::default(),
            finished_body_bytes: OnceLock::new(),
            copies_in_flight: AtomicUsize::new(0),
            hedged: AtomicBool::new(false),
            started_hedge: OnceLock::new(),
        };
        self.drive_copies(&request, &routing, start, primary_copy, backup_admission)
            .await
    }

    async fn drive_copies(
        &self,
        request: &ReplicaRequest<'_>,
        routing: &RoutingSnapshot,
        start: Instant,
        primary_copy: CopyAttempt,
        backup_admission: Option<BackupPermit>,
    ) -> Result<DownloadOutput, DownloadError> {
        let primary = primary_copy.index;
        let probing = primary_copy.probe.is_some();
        let mut rescues = routing.rescue_schedule(primary, probing);
        let mut followups = Followups {
            request,
            states: ReplicaStates::new(request.download.replicas.len()),
            primary_idx: primary,
            retried: false,
            final_queue_exhausted: false,
            retry_budget_exhausted: false,
            backup_admission,
        };
        followups.started(primary);
        let mut hedge = HedgeTimer::new(
            primary_copy.model.clone(),
            &request.primary_timeline,
            request.bytes,
            self.policy.hedge_budget_percent > 0 && !probing,
        );
        let mut active = Vec::with_capacity(MAX_CONCURRENT_COPIES);
        active.push((primary, Box::pin(request.attempt(primary_copy))));
        while !active.is_empty() {
            let mut take_over_primary = false;
            let trigger = select! {
                biased;
                Completion { index, is_primary, is_hedge, final_wait, result } = next_completion(&mut active) => {
                    let (error, replica_admission_timeout) = match result {
                        Ok(piece) => {
                            return Ok(request.output(
                                piece,
                                followups.primary_idx,
                                index,
                                start,
                                is_hedge,
                            ));
                        }
                        Err(AcquireError::ReplicaTimeout { queued }) => {
                            followups.final_queue_exhausted |= final_wait && queued;
                            let replica = &mut followups.states.replicas[index];
                            replica.local_queue = match replica.local_queue {
                                LocalQueue::NotTimedOut => LocalQueue::TimedOut,
                                LocalQueue::TimedOut
                                | LocalQueue::Requeued
                                | LocalQueue::Exhausted => LocalQueue::Exhausted,
                            };
                            (DownloadError::AdmissionTimeout, true)
                        }
                        Err(AcquireError::Download(error)) => (error, false),
                    };
                    if error.ends_read() {
                        return Err(error);
                    }
                    if error.repeats_within_replica() {
                        active.retain(|(replica, _)| *replica != index);
                    }
                    if is_primary {
                        hedge.disarm();
                        take_over_primary = replica_admission_timeout;
                    }
                    let fallback =
                        replica_admission_timeout || error.should_attempt_fallback_replica();
                    followups.failed(index, error);
                    if !fallback {
                        continue;
                    }
                    Trigger::Fallback
                },
                rescue = next_rescue(&mut rescues, start) => Trigger::Rescue(rescue),
                phase = hedge.due() => Trigger::Hedge(phase),
            };
            if active.len() < MAX_CONCURRENT_COPIES
                && let Some(mut copy) = followups.next(trigger, active.is_empty())
            {
                if take_over_primary {
                    copy.is_primary = true;
                    followups.primary_idx = copy.index;
                    hedge = HedgeTimer::new(
                        copy.model.clone(),
                        &request.primary_timeline,
                        request.bytes,
                        self.policy.hedge_budget_percent > 0 && !probing,
                    );
                    let fresh = self.stats.snapshot(
                        request.download.replicas,
                        request.bytes,
                        self.policy,
                        self.replica_admission.as_deref(),
                    );
                    rescues = fresh.rescue_schedule(copy.index, probing);
                }
                if matches!(trigger, Trigger::Hedge(_)) {
                    hedge.disarm();
                }
                active.push((copy.index, Box::pin(request.attempt(copy))));
            }
        }
        Err(followups.into_error(start.elapsed()))
    }

    /// The primary copy, and admission reserved for a backup while it probes recovery.
    fn prepare_primary(
        &self,
        replicas: &ReplicaList,
        bytes: u64,
        remaining: Duration,
        routing: &RoutingSnapshot,
    ) -> (CopyAttempt, Option<BackupPermit>) {
        let mut index = match routing.primary_with_backup(remaining) {
            (backup_idx, Some((probe_idx, probe))) => {
                let probe_timing = routing.model(probe_idx).permit_timing(bytes);
                let reservations = self
                    .try_acquire_copy(&replicas[probe_idx], bytes, probe_timing)
                    .into_permit()
                    .and_then(|probe_permit| {
                        // Reserve backup capacity as standby so it does not age or go overdue
                        // while the probe runs; `ReplicaOperation::execute` attaches the selected
                        // replica's timing fresh if the backup actually starts.
                        match self.try_reserve_backup_copy(&replicas[backup_idx], bytes) {
                            TryAcquireCopy::Acquired(permit) => Some((
                                probe_permit,
                                Some(BackupPermit {
                                    replica_idx: backup_idx,
                                    permit,
                                }),
                            )),
                            // The read would queue on the full winner anyway, so probe the idle
                            // peer now and queue on fallback only if the probe fails.
                            TryAcquireCopy::ReplicaFull => Some((probe_permit, None)),
                            TryAcquireCopy::GlobalFull => None,
                        }
                    });
                if let Some((admission, backup)) = reservations {
                    return (
                        CopyAttempt {
                            index: probe_idx,
                            model: routing.model(probe_idx).clone(),
                            is_primary: true,
                            has_escape_peers: (0..replicas.len()).any(|peer| {
                                peer != probe_idx && routing.worth_escaping_to(peer, remaining)
                            }),
                            #[cfg(test)]
                            kind: AttemptKind::Primary,
                            probe: Some(probe),
                            permits: Some(AttemptPermits {
                                admission,
                                credit: None,
                            }),
                        },
                        backup,
                    );
                }
                backup_idx
            }
            (winner, None) => winner,
        };

        // When per-replica limits are configured, claim immediate capacity on the best healthy
        // feasible replica whose latency beats queuing on the full primary so simultaneous bursts
        // spill across comparable peers without routing to a much slower one. Stop immediately if
        // global admission is full, since all replicas share the global pool.
        let mut permits = None;
        if let Some(replica_admission) = &self.replica_admission
            && !routing.deprioritized(index)
            && routing.feasible(index, remaining)
        {
            let mut visited = VisitedReplicas::new(replicas.len());
            let mut candidate = Some(index);
            while let Some(current) = candidate {
                visited.insert(current);
                let timing = routing.model(current).permit_timing(bytes);
                match self.try_acquire_copy(&replicas[current], bytes, timing) {
                    TryAcquireCopy::Acquired(admission) => {
                        index = current;
                        permits = Some(AttemptPermits {
                            admission,
                            credit: None,
                        });
                        break;
                    }
                    TryAcquireCopy::ReplicaFull => {
                        candidate = if replicas.len() > 1 {
                            let full_headroom = replica_admission.headroom(&replicas[index], bytes);
                            routing.best(
                                |i| {
                                    !visited.contains(i)
                                        && !routing.deprioritized(i)
                                        && routing.feasible(i, remaining)
                                        && routing.should_spill(i, index, full_headroom)
                                },
                                remaining,
                            )
                        } else {
                            None
                        };
                    }
                    TryAcquireCopy::GlobalFull => break,
                }
            }
        }

        (
            CopyAttempt {
                index,
                model: routing.model(index).clone(),
                is_primary: true,
                has_escape_peers: (0..replicas.len())
                    .any(|peer| peer != index && routing.worth_escaping_to(peer, remaining)),
                #[cfg(test)]
                kind: AttemptKind::Primary,
                probe: None,
                permits,
            },
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use proptest::{
        collection, option, prop_assert, prop_assert_eq, prop_oneof, proptest,
        strategy::{Just, Strategy},
    };

    use super::{DownloadError, ReplicaStates, priority};
    use crate::types::ReplicaName;

    #[derive(Debug, Clone)]
    enum ErrorSpec {
        NoSuchKey,
        RangeNotSatisfied(Option<u64>),
        AdmissionTimeout,
        Timeout(u8),
        InvalidObjectState(u8),
        InvalidResponse(u8),
        BodyStreaming(u8),
        Overloaded(u8),
        ObjectTooLarge(u8),
        Unknown(u8),
    }

    impl ErrorSpec {
        fn tier(&self) -> u8 {
            match self {
                Self::NoSuchKey => 0,
                Self::RangeNotSatisfied(_) => 1,
                Self::AdmissionTimeout => 2,
                Self::Timeout(_) => 3,
                Self::InvalidObjectState(_)
                | Self::InvalidResponse(_)
                | Self::BodyStreaming(_)
                | Self::Overloaded(_)
                | Self::ObjectTooLarge(_)
                | Self::Unknown(_) => 4,
            }
        }

        fn settles_replica(&self) -> bool {
            matches!(
                self,
                Self::NoSuchKey
                    | Self::RangeNotSatisfied(_)
                    | Self::InvalidObjectState(_)
                    | Self::ObjectTooLarge(_)
            )
        }

        fn into_error(self) -> DownloadError {
            match self {
                Self::NoSuchKey => DownloadError::NoSuchKey,
                Self::RangeNotSatisfied(object_size) => DownloadError::RangeNotSatisfied {
                    requested: 32..64,
                    object_size,
                },
                Self::AdmissionTimeout => DownloadError::AdmissionTimeout,
                Self::Timeout(id) => DownloadError::Timeout {
                    replica: ReplicaName::new(format!("r{id}")).unwrap(),
                    timeout: Duration::from_millis(50 + u64::from(id)),
                },
                Self::InvalidObjectState(id) => DownloadError::InvalidObjectState(format!("s{id}")),
                Self::InvalidResponse(id) => DownloadError::InvalidResponse(format!("r{id}")),
                Self::BodyStreaming(id) => DownloadError::BodyStreaming(format!("b{id}")),
                Self::Overloaded(id) => DownloadError::Overloaded(format!("o{id}")),
                Self::ObjectTooLarge(id) => DownloadError::ObjectTooLarge {
                    object_size: 2 + u64::from(id),
                    max_object_size: 1,
                },
                Self::Unknown(id) => DownloadError::Unknown(format!("u{id}")),
            }
        }
    }

    fn arb_error_spec() -> impl Strategy<Value = ErrorSpec> {
        prop_oneof![
            Just(ErrorSpec::NoSuchKey),
            option::of(0u64..=32).prop_map(ErrorSpec::RangeNotSatisfied),
            Just(ErrorSpec::AdmissionTimeout),
            (0u8..8).prop_map(ErrorSpec::Timeout),
            (0u8..8).prop_map(ErrorSpec::InvalidObjectState),
            (0u8..8).prop_map(ErrorSpec::InvalidResponse),
            (0u8..8).prop_map(ErrorSpec::BodyStreaming),
            (0u8..8).prop_map(ErrorSpec::Overloaded),
            (0u8..8).prop_map(ErrorSpec::ObjectTooLarge),
            (0u8..8).prop_map(ErrorSpec::Unknown),
        ]
    }

    #[test]
    fn replica_error_priority_order() {
        let tiers = [
            vec![DownloadError::NoSuchKey],
            vec![DownloadError::RangeNotSatisfied {
                requested: 0..4,
                object_size: Some(0),
            }],
            vec![DownloadError::AdmissionTimeout],
            vec![DownloadError::Timeout {
                replica: ReplicaName::new("peer").unwrap(),
                timeout: Duration::from_millis(50),
            }],
            vec![
                DownloadError::UnknownReplica,
                DownloadError::InvalidObjectState("archived".to_owned()),
                DownloadError::InvalidResponse("bad".to_owned()),
                DownloadError::BodyStreaming("reset".to_owned()),
                DownloadError::Overloaded("slow down".to_owned()),
                DownloadError::Unknown("err".to_owned()),
                DownloadError::ObjectTooLarge {
                    object_size: 2,
                    max_object_size: 1,
                },
                DownloadError::AdmissionExhausted {
                    requested_bytes: 2,
                    limit_bytes: 1,
                },
                DownloadError::Conflict,
            ],
        ];
        for (tier, errors) in tiers.iter().enumerate() {
            for error in errors {
                assert_eq!(usize::from(priority(error)), tier, "{error:?}");
            }
        }
    }

    proptest! {
        #[test]
        fn replica_states_invariants(
            events in collection::vec((0usize..3, arb_error_spec()), 0..=8),
        ) {
            let replicas = ["primary", "peer", "fallback"].map(|n| ReplicaName::new(n).unwrap());
            let mut states = ReplicaStates::new(replicas.len());
            for (index, spec) in &events {
                states.record(*index, spec.clone().into_error());
            }

            let elapsed = Duration::from_millis(123);
            let normal = states.clone().into_error(&replicas, false, elapsed);
            let budget = states.into_error(&replicas, true, elapsed);

            let effective: [Option<(usize, &ErrorSpec)>; 3] = std::array::from_fn(|replica| {
                let mut replica_events = events
                    .iter()
                    .enumerate()
                    .filter(|(_, (idx, _))| *idx == replica)
                    .map(|(step, (_, spec))| (step, spec));
                let mut latest_settled = None;
                let mut best_transient: Option<(usize, &ErrorSpec)> = None;
                for (step, spec) in &mut replica_events {
                    if spec.settles_replica() {
                        latest_settled = Some((step, spec));
                    } else if latest_settled.is_none()
                        && best_transient.is_none_or(|(_, prev)| spec.tier() >= prev.tier())
                    {
                        best_transient = Some((step, spec));
                    }
                }
                latest_settled.or(best_transient)
            });

            let first_unsettled = effective
                .iter()
                .position(|entry| !entry.is_some_and(|(_, spec)| spec.settles_replica()));
            let largest_range_size = events
                .iter()
                .filter_map(|(_, spec)| match spec {
                    ErrorSpec::RangeNotSatisfied(size) => *size,
                    _ => None,
                })
                .max();
            let winner = effective
                .into_iter()
                .flatten()
                .max_by_key(|&(step, spec)| (spec.tier(), step));

            match (winner, first_unsettled) {
                (None, _) => {
                    prop_assert!(matches!(normal, DownloadError::Unknown(_)), "{normal:?}");
                    prop_assert!(matches!(budget, DownloadError::Overloaded(_)), "{budget:?}");
                }
                (Some((_, spec)), Some(idx)) if spec.tier() <= 1 => {
                    prop_assert!(
                        matches!(
                            normal,
                            DownloadError::Timeout { ref replica, timeout }
                                if replica == &replicas[idx] && timeout == elapsed
                        ),
                        "{normal:?}"
                    );
                    prop_assert!(matches!(budget, DownloadError::Overloaded(_)), "{budget:?}");
                }
                (Some((_, spec)), _) => {
                    prop_assert_eq!(priority(&normal), spec.tier());
                    let expected = match spec {
                        ErrorSpec::RangeNotSatisfied(_) => {
                            ErrorSpec::RangeNotSatisfied(largest_range_size).into_error()
                        }
                        other => other.clone().into_error(),
                    };
                    prop_assert_eq!(normal.to_string(), expected.to_string());
                    prop_assert_eq!(budget.to_string(), normal.to_string());
                }
            }
        }
    }
}
