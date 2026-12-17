use std::{collections::HashMap, sync::Arc};

use parking_lot::Mutex;

use crate::types::ReplicaName;

const ATTEMPT_COST: u32 = 100;
const MAX_HEDGES: u16 = 16;
const MAX_CREDITS: u32 = MAX_HEDGES as u32 * ATTEMPT_COST;
const MAX_REPLICA_HEDGES: u16 = 2;

#[derive(Debug)]
struct BudgetState {
    hedge_credits: u32,
    retry_credits: u32,
    active_hedges: u16,
    active_by_replica: HashMap<ReplicaName, u16>,
}

#[derive(Debug, Clone)]
pub(super) struct AttemptBudget {
    state: Arc<Mutex<BudgetState>>,
    hedge_credit: u8,
}

impl AttemptBudget {
    pub fn new(hedge_credit: u8) -> Self {
        Self {
            state: Arc::new(Mutex::new(BudgetState {
                hedge_credits: ATTEMPT_COST,
                retry_credits: ATTEMPT_COST,
                active_hedges: 0,
                active_by_replica: HashMap::new(),
            })),
            hedge_credit,
        }
    }

    pub fn with_hedge_budget(&self, hedge_credit: u8) -> Self {
        Self {
            state: self.state.clone(),
            hedge_credit,
        }
    }

    pub fn observe_success(&self) {
        let mut state = self.state.lock();
        state.hedge_credits = (state.hedge_credits + u32::from(self.hedge_credit)).min(MAX_CREDITS);
        state.retry_credits = (state.retry_credits + 10).min(MAX_CREDITS);
    }

    pub fn try_hedge(&self, replica: &ReplicaName) -> Option<HedgePermit> {
        if self.hedge_credit == 0 {
            return None;
        }
        let mut state = self.state.lock();
        if state.active_hedges >= MAX_HEDGES || state.hedge_credits < ATTEMPT_COST {
            return None;
        }
        let budget = state.active_by_replica.entry(replica.clone()).or_default();
        if *budget >= MAX_REPLICA_HEDGES {
            return None;
        }
        *budget += 1;
        state.active_hedges += 1;
        state.hedge_credits -= ATTEMPT_COST;
        Some(HedgePermit {
            state: self.state.clone(),
            replica: replica.clone(),
            started: false,
        })
    }

    pub fn try_retry(&self) -> Option<RetryPermit> {
        let mut state = self.state.lock();
        if state.retry_credits < ATTEMPT_COST {
            return None;
        }
        state.retry_credits -= ATTEMPT_COST;
        Some(RetryPermit {
            state: self.state.clone(),
            started: false,
        })
    }
}

/// Refunds the hedge credit if dropped before [`Self::start`]; keeps the active hedge slot until
/// dropped.
#[must_use]
pub(super) struct HedgePermit {
    state: Arc<Mutex<BudgetState>>,
    replica: ReplicaName,
    started: bool,
}

impl HedgePermit {
    pub fn start(mut self) -> Self {
        self.started = true;
        self
    }
}

impl Drop for HedgePermit {
    fn drop(&mut self) {
        let mut state = self.state.lock();
        state.active_hedges -= 1;
        if let Some(budget) = state.active_by_replica.get_mut(&self.replica) {
            *budget -= 1;
            if *budget == 0 {
                state.active_by_replica.remove(&self.replica);
            }
        }
        if !self.started {
            state.hedge_credits = (state.hedge_credits + ATTEMPT_COST).min(MAX_CREDITS);
        }
    }
}

/// Refunds the retry credit if dropped before [`Self::start`].
#[must_use]
pub(super) struct RetryPermit {
    state: Arc<Mutex<BudgetState>>,
    started: bool,
}

impl RetryPermit {
    pub fn start(mut self) {
        self.started = true;
    }
}

impl Drop for RetryPermit {
    fn drop(&mut self) {
        if !self.started {
            let mut state = self.state.lock();
            state.retry_credits = (state.retry_credits + ATTEMPT_COST).min(MAX_CREDITS);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AttemptBudget;
    use crate::types::ReplicaName;

    #[test]
    fn concurrency_caps_apply_even_when_more_successes_replenish_credits() {
        for names in [
            (0..17).map(|index| format!("replica-{index}")).collect(),
            vec!["bucket".to_owned(); 3],
        ] {
            let budget = AttemptBudget::new(100);
            let replicas: Vec<_> = names
                .into_iter()
                .map(|name| ReplicaName::new(name).unwrap())
                .collect();
            let (next, initial) = replicas.split_last().unwrap();
            let mut permits = Vec::new();
            for replica in initial {
                budget.observe_success();
                permits.push(budget.try_hedge(replica).unwrap().start());
            }
            budget.observe_success();
            assert!(budget.try_hedge(next).is_none());
            drop(permits.pop());
            assert!(budget.try_hedge(next).is_some());
        }
    }

    #[test]
    fn disabling_hedges_preserves_overload_retries() {
        let replica = ReplicaName::new("bucket").unwrap();
        let budget = AttemptBudget::new(0);
        budget.try_retry().unwrap().start();
        assert!(budget.try_retry().is_none());
        for _ in 0..10 {
            budget.observe_success();
        }
        assert!(budget.try_hedge(&replica).is_none());
        budget.try_retry().unwrap().start();
        assert!(budget.try_retry().is_none());
    }

    #[test]
    fn clones_share_credits_but_hedges_and_retries_keep_separate_allowances() {
        let budget = AttemptBudget::new(5);
        let first = ReplicaName::new("first").unwrap();
        let second = ReplicaName::new("second").unwrap();
        drop(budget.try_hedge(&first).unwrap().start());
        assert!(budget.clone().try_hedge(&second).is_none());
        budget.clone().try_retry().unwrap().start();
        assert!(budget.try_retry().is_none());
        for _ in 0..10 {
            budget.observe_success();
        }
        assert!(budget.try_hedge(&first).is_none());
        budget.try_retry().unwrap().start();
        assert!(budget.try_retry().is_none());
        for _ in 0..9 {
            budget.observe_success();
        }
        assert!(budget.try_hedge(&first).is_none());
        budget.observe_success();
        drop(budget.clone().try_hedge(&second).unwrap().start());
        budget.try_retry().unwrap().start();
        assert!(budget.try_hedge(&first).is_none());
        assert!(budget.try_retry().is_none());
    }

    #[test]
    fn unstarted_permits_refund_credits_up_to_cap() {
        let replica = ReplicaName::new("bucket").unwrap();
        let budget = AttemptBudget::new(10);
        for _ in 0..160 {
            budget.observe_success();
        }
        let hedge = budget.try_hedge(&replica).unwrap();
        let retry = budget.try_retry().unwrap();
        // Nine successes bring each budget from 1500 to 1590, so dropping the unstarted permits
        // fails if either the refund (1590) or the MAX_CREDITS cap (1690) is missing.
        for _ in 0..9 {
            budget.observe_success();
        }
        drop(hedge);
        drop(retry);
        let state = budget.state.lock();
        assert_eq!(state.hedge_credits, super::MAX_CREDITS);
        assert_eq!(state.retry_credits, super::MAX_CREDITS);
        assert_eq!(state.active_hedges, 0);
        assert!(state.active_by_replica.is_empty());
    }

    #[test]
    fn hedge_budget_override_shares_caps_and_uses_its_own_earn_rate() {
        let replica = ReplicaName::new("bucket").unwrap();
        let disabled = AttemptBudget::new(0);
        let enabled = disabled.with_hedge_budget(100);

        assert!(disabled.try_hedge(&replica).is_none());
        let first = enabled.try_hedge(&replica).unwrap().start();
        enabled.observe_success();
        let second = enabled.try_hedge(&replica).unwrap().start();
        enabled.observe_success();
        assert!(
            enabled.try_hedge(&replica).is_none(),
            "per-replica active hedge cap must remain shared"
        );
        drop((first, second));

        // Draining the stored credit leaves disabled unable to replenish it.
        drop(enabled.try_hedge(&replica).unwrap().start());
        assert!(enabled.try_hedge(&replica).is_none());
        for _ in 0..10 {
            disabled.observe_success();
        }
        assert!(enabled.try_hedge(&replica).is_none());
        // Retry credits are still shared across both views.
        disabled.try_retry().unwrap().start();
        enabled.try_retry().unwrap().start();
        assert!(disabled.try_retry().is_none());
    }
}
