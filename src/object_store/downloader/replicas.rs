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
        admission::{AcquireError, CopyPermit, TryAcquireCopy},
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
        DownloadError::AdmissionTimeout => 1,
        DownloadError::Timeout { .. } => 2,
        DownloadError::UnknownReplica
        | DownloadError::InvalidObjectState(_)
        | DownloadError::InvalidResponse(_)
        | DownloadError::BodyStreaming(_)
        | DownloadError::Overloaded(_)
        | DownloadError::Unknown(_)
        | DownloadError::RangeNotSatisfied { .. }
        | DownloadError::ObjectTooLarge { .. }
        | DownloadError::AdmissionExhausted { .. }
        | DownloadError::Conflict => 3,
    }
}

#[derive(Default)]
struct ReplicaState {
    tried: bool,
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

    fn into_error(self, retry_budget_exhausted: bool) -> DownloadError {
        let mut last_error = self
            .replicas
            .into_iter()
            .filter_map(|replica| replica.error)
            .max_by_key(|(sequence, error)| (priority(error), *sequence))
            .map(|(_, error)| error);
        if let Some(DownloadError::RangeNotSatisfied { object_size, .. }) = &mut last_error {
            *object_size = self.largest_object_size;
        }
        match last_error {
            None | Some(DownloadError::NoSuchKey) if retry_budget_exhausted => {
                DownloadError::Overloaded(
                    "Replica retry budget exhausted during widespread overload".to_owned(),
                )
            }
            Some(error) => error,
            None => DownloadError::Unknown("No replica could complete the read".to_owned()),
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
    primary: usize,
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
        used: usize,
        start: Instant,
        hedge: Option<Hedge>,
    ) -> DownloadOutput {
        DownloadOutput {
            piece,
            primary_replica_idx: self.primary,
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
    /// Whether a failed body was retried against its replica.
    retried: bool,
    retry_budget_exhausted: bool,
    backup_admission: Option<BackupPermit>,
}

impl Followups<'_> {
    fn started(&mut self, index: usize) {
        self.states.replicas[index].tried = true;
    }

    fn failed(&mut self, index: usize, error: DownloadError) {
        let replica = &mut self.states.replicas[index];
        replica.body_failed |= error.should_retry_same_replica();
        self.states.record(index, error);
    }

    fn into_error(self) -> DownloadError {
        self.states.into_error(self.retry_budget_exhausted)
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

    fn select_replica(
        &self,
        routing: &RoutingSnapshot,
        trigger: Trigger,
        idle: bool,
        now: Instant,
        remaining: Duration,
        excluded: &VisitedReplicas,
    ) -> Option<usize> {
        let untried =
            |index: usize| !self.states.replicas[index].tried && !excluded.contains(index);
        match trigger {
            Trigger::Rescue(rescue) => (!excluded.contains(rescue.index)
                && routing.feasible(rescue.index, rescue.budget))
            .then_some(rescue.index),
            Trigger::Hedge(_) => routing
                .best(
                    |index| {
                        untried(index)
                            && !routing.overloaded(index)
                            && routing.feasible(index, remaining)
                            && routing.has_headroom(index)
                    },
                    remaining,
                )
                .or_else(|| {
                    let primary = self.request.primary;
                    (!excluded.contains(primary)
                        && !routing.overloaded(primary)
                        && routing.has_headroom(primary)
                        && self.has_time(routing, primary, now))
                    .then_some(primary)
                }),
            Trigger::Fallback => routing.best(untried, remaining).or_else(|| {
                if self.retried || !idle {
                    return None;
                }
                routing.best(
                    |index| {
                        let replica = &self.states.replicas[index];
                        !excluded.contains(index)
                            && replica.body_failed
                            && !replica.settled()
                            && self.has_time(routing, index, now)
                    },
                    remaining,
                )
            }),
        }
    }

    /// Selects a follow-up replica and, when immediate admission is required, claims capacity
    /// while skipping replicas whose per-replica budget is full.
    fn select_and_admit(
        &mut self,
        routing: &RoutingSnapshot,
        trigger: Trigger,
        idle: bool,
        now: Instant,
        remaining: Duration,
        overloaded: bool,
    ) -> Option<(usize, bool, Option<CopyPermit>)> {
        let early = matches!(trigger, Trigger::Hedge(_));
        let scheduler = self.request.scheduler;
        let mut excluded = VisitedReplicas::new(self.request.download.replicas.len());
        let mut denied_overloaded = None;
        loop {
            let Some(index) =
                self.select_replica(routing, trigger, idle, now, remaining, &excluded)
            else {
                if let Some(denied) = denied_overloaded {
                    self.states.record(denied, DownloadError::AdmissionTimeout);
                }
                return None;
            };
            let retrying = !early && self.states.replicas[index].tried;
            if let Some(backup) = &mut self.backup_admission {
                if scheduler.replica_admission.is_none() || backup.replica_idx == index {
                    backup.replica_idx = index;
                    return Some((index, retrying, None));
                }
                if let Some(replica_admission) = &scheduler.replica_admission {
                    if let Some(new_replica) = replica_admission
                        .try_acquire(&self.request.download.replicas[index], self.request.bytes)
                    {
                        backup.permit.swap_replica(Some(new_replica));
                        backup.replica_idx = index;
                        return Some((index, retrying, None));
                    }
                    if early || retrying || overloaded {
                        if overloaded && !retrying && matches!(trigger, Trigger::Fallback) {
                            denied_overloaded.get_or_insert(index);
                        }
                        excluded.insert(index);
                        continue;
                    }
                    // Normal fallback to a replica whose per-replica budget is full: drop the
                    // backup permit before queueing so we never hold global memory while waiting.
                    self.backup_admission = None;
                    return Some((index, retrying, None));
                }
            }
            // Hedges, retries, and overload copies never queue for admission, so a copy
            // cannot spend a credit and then run out of time before it starts.
            if !(early || retrying || overloaded) {
                return Some((index, retrying, None));
            }
            match scheduler
                .try_acquire_copy(&self.request.download.replicas[index], self.request.bytes)
            {
                TryAcquireCopy::Acquired(permit) => return Some((index, retrying, Some(permit))),
                TryAcquireCopy::ReplicaFull => {
                    if overloaded && !retrying && matches!(trigger, Trigger::Fallback) {
                        denied_overloaded.get_or_insert(index);
                    }
                    excluded.insert(index);
                }
                TryAcquireCopy::GlobalFull => {
                    if overloaded && !retrying && matches!(trigger, Trigger::Fallback) {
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
        {
            return None;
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
        let (index, retrying, admission) =
            self.select_and_admit(&routing, trigger, idle, now, remaining, overloaded)?;
        let credit = if let Trigger::Hedge(phase) = trigger {
            Some(AttemptCredit::Hedge(
                phase,
                scheduler
                    .attempt_budget
                    .try_hedge(&self.request.download.replicas[index])?,
            ))
        } else if overloaded || retrying {
            let Some(permit) = scheduler.attempt_budget.try_retry() else {
                self.retry_budget_exhausted |= overloaded;
                return None;
            };
            Some(AttemptCredit::Retry(permit))
        } else {
            None
        };
        let admission = admission.or_else(|| {
            self.backup_admission
                .take_if(|backup| backup.replica_idx == index)
                .map(|backup| backup.permit)
        });
        self.retried |= retrying;
        let permits = admission.map(|admission| AttemptPermits { admission, credit });
        self.started(index);
        Some(CopyAttempt {
            index,
            model: routing.model(index).clone(),
            is_primary: false,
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
    fn try_acquire_copy(&self, replica: &ReplicaName, bytes: u64) -> TryAcquireCopy {
        let replica_permit = if let Some(replica_admission) = &self.replica_admission {
            let Some(permit) = replica_admission.try_acquire(replica, bytes) else {
                return TryAcquireCopy::ReplicaFull;
            };
            Some(permit)
        } else {
            None
        };
        let Some(global) = self.shared.admission.try_acquire(self.priority, bytes) else {
            drop(replica_permit);
            return TryAcquireCopy::GlobalFull;
        };
        TryAcquireCopy::Acquired(CopyPermit::new(global, replica_permit))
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
        let primary = primary_copy.index;
        let replica_count = download.replicas.len();
        let request = ReplicaRequest {
            scheduler: self,
            download,
            bytes,
            read,
            download_deadline: deadline,
            primary,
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
            retried: false,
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
            let trigger = select! {
                biased;
                Completion { index, is_primary, is_hedge, result } = next_completion(&mut active) => {
                    let (error, replica_admission_timeout) = match result {
                        Ok(piece) => {
                            let hedge = request.started_hedge.get().map(|&(phase, replica)| Hedge {
                                phase,
                                same_replica: replica == primary,
                                won: is_hedge,
                            });
                            return Ok(request.output(piece, index, start, hedge));
                        }
                        Err(AcquireError::ReplicaTimeout) => (DownloadError::AdmissionTimeout, true),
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
                && let Some(copy) = followups.next(trigger, active.is_empty())
            {
                if matches!(trigger, Trigger::Hedge(_)) {
                    hedge.disarm();
                }
                active.push((copy.index, Box::pin(request.attempt(copy))));
            }
        }
        Err(followups.into_error())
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
                let reservations = self
                    .try_acquire_copy(&replicas[probe_idx], bytes)
                    .into_permit()
                    .and_then(|probe_permit| {
                        self.try_acquire_copy(&replicas[backup_idx], bytes)
                            .into_permit()
                            .map(|backup_permit| {
                                (
                                    probe_permit,
                                    BackupPermit {
                                        replica_idx: backup_idx,
                                        permit: backup_permit,
                                    },
                                )
                            })
                    });
                if let Some((admission, backup)) = reservations {
                    return (
                        CopyAttempt {
                            index: probe_idx,
                            model: routing.model(probe_idx).clone(),
                            is_primary: true,
                            #[cfg(test)]
                            kind: AttemptKind::Primary,
                            probe: Some(probe),
                            permits: Some(AttemptPermits {
                                admission,
                                credit: None,
                            }),
                        },
                        Some(backup),
                    );
                }
                backup_idx
            }
            (winner, None) => winner,
        };

        // When per-replica limits are configured, claim immediate capacity on the best healthy
        // feasible replica with headroom so simultaneous bursts spill across peers instead of
        // piling onto one replica. Stop immediately if global admission is full, since all
        // replicas share the global pool.
        let mut permits = None;
        if self.replica_admission.is_some()
            && !routing.deprioritized(index)
            && routing.feasible(index, remaining)
        {
            let mut visited = VisitedReplicas::new(replicas.len());
            let mut candidate = Some(index);
            while let Some(current) = candidate {
                visited.insert(current);
                match self.try_acquire_copy(&replicas[current], bytes) {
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
                            routing.best(
                                |i| {
                                    !visited.contains(i)
                                        && !routing.deprioritized(i)
                                        && routing.feasible(i, remaining)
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
    use std::{mem::discriminant, time::Duration};

    use itertools::Itertools;

    use super::{DownloadError, ReplicaStates};
    use crate::types::ReplicaName;

    fn timeout(replica: &str) -> DownloadError {
        DownloadError::Timeout {
            replica: ReplicaName::new(replica).unwrap(),
            timeout: Duration::from_millis(50),
        }
    }

    fn backend_errors() -> [DownloadError; 5] {
        [
            DownloadError::InvalidObjectState("archived object".to_owned()),
            DownloadError::InvalidResponse("invalid content range".to_owned()),
            DownloadError::BodyStreaming("connection reset".to_owned()),
            DownloadError::Overloaded("slow down".to_owned()),
            DownloadError::Unknown("service failure".to_owned()),
        ]
    }

    fn assert_replica_errors(
        errors: impl IntoIterator<Item = (usize, DownloadError)>,
        expected: &DownloadError,
    ) {
        let mut fallback_errors = ReplicaStates::new(3);
        for (index, error) in errors {
            fallback_errors.record(index, error);
        }
        let actual = fallback_errors.into_error(false);
        assert_eq!(discriminant(&actual), discriminant(expected), "{actual:?}");
        assert_eq!(actual.to_string(), expected.to_string());
    }

    /// Records each error from its own replica.
    fn assert_accumulated_error(
        errors: impl IntoIterator<Item = DownloadError>,
        expected: &DownloadError,
    ) {
        assert_replica_errors(errors.into_iter().enumerate(), expected);
    }

    fn assert_preferred_in_either_order(preferred: &DownloadError, other: &DownloadError) {
        assert_accumulated_error([preferred.clone(), other.clone()], preferred);
        assert_accumulated_error([other.clone(), preferred.clone()], preferred);
    }

    #[test]
    fn partial_misses_do_not_mask_other_replica_errors() {
        for error in backend_errors()
            .into_iter()
            .chain([DownloadError::AdmissionTimeout, timeout("peer")])
        {
            assert_preferred_in_either_order(&error, &DownloadError::NoSuchKey);
        }
    }

    #[test]
    fn backend_errors_survive_timeout_and_admission_failures() {
        for error in backend_errors() {
            for fallback in [DownloadError::AdmissionTimeout, timeout("peer")] {
                assert_preferred_in_either_order(&error, &fallback);
            }
        }
    }

    #[test]
    fn an_error_its_replica_would_repeat_replaces_that_replicas_other_errors() {
        let overloaded = DownloadError::Overloaded("slow down".to_owned());
        for (errors, expected) in [
            (
                vec![(0, overloaded.clone()), (0, DownloadError::NoSuchKey)],
                &DownloadError::NoSuchKey,
            ),
            (
                vec![(0, DownloadError::NoSuchKey), (0, timeout("primary"))],
                &DownloadError::NoSuchKey,
            ),
            (
                vec![
                    (1, overloaded.clone()),
                    (0, timeout("primary")),
                    (0, DownloadError::NoSuchKey),
                ],
                &overloaded,
            ),
        ] {
            assert_replica_errors(errors, expected);
        }
    }

    #[test]
    fn download_timeout_survives_admission_failure() {
        assert_preferred_in_either_order(&timeout("peer"), &DownloadError::AdmissionTimeout);
    }

    #[test]
    fn equally_relevant_errors_preserve_the_latest_diagnostic() {
        let primary = DownloadError::BodyStreaming("primary connection reset".to_owned());
        for fallback in [
            DownloadError::BodyStreaming("fallback stream truncated".to_owned()),
            DownloadError::Overloaded("fallback throttled".to_owned()),
        ] {
            assert_accumulated_error([primary.clone(), fallback.clone()], &fallback);
        }
        let fallback = timeout("fallback");
        assert_accumulated_error([timeout("primary"), fallback.clone()], &fallback);
    }

    fn range_error(object_size: Option<u64>) -> DownloadError {
        DownloadError::RangeNotSatisfied {
            requested: 32..64,
            object_size,
        }
    }

    #[test]
    fn unsatisfied_ranges_preserve_the_largest_known_size_in_any_order() {
        for sizes in [
            [Some(17), Some(4), Some(0)],
            [Some(17), None, Some(0)],
            [Some(0), None, None],
            [None, None, None],
        ] {
            let expected = range_error(sizes.into_iter().flatten().max());
            for ordering in sizes.into_iter().permutations(sizes.len()) {
                assert_accumulated_error(ordering.into_iter().map(range_error), &expected);
            }
        }
    }

    #[test]
    fn range_sizes_survive_intervening_backend_errors() {
        for backend_error in backend_errors() {
            for size in [Some(0), Some(4), None] {
                assert_accumulated_error(
                    [
                        range_error(Some(17)),
                        backend_error.clone(),
                        range_error(size),
                    ],
                    &range_error(Some(17)),
                );
            }
        }
    }

    #[test]
    fn range_size_evidence_preserves_error_precedence() {
        for backend_error in backend_errors() {
            assert_accumulated_error(
                [
                    range_error(Some(17)),
                    range_error(Some(0)),
                    backend_error.clone(),
                ],
                &backend_error,
            );
        }
        for error in [
            DownloadError::NoSuchKey,
            DownloadError::AdmissionTimeout,
            timeout("peer"),
        ] {
            assert_preferred_in_either_order(&range_error(Some(17)), &error);
        }
    }
}
