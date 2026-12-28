use std::{sync::Arc, time::Duration};

use cachey_common::{Priority, Stats};
use dashmap::DashMap;
use tokio::time::Instant;

use crate::endpoints::{Endpoint, Endpoints, rendezvous_hash};

/// Normalized load ratio (`actual / target`) at which gradual weighted rendezvous shedding begins.
/// At `0.80`, `High` (`0.95` default target) starts shedding at `0.76`, just above the `0.75`
/// default normal-priority memory partition so idle-`High` nodes with a full normal partition
/// remain unweighted.
const SOFT_LOAD_RATIO: f64 = 0.80;
/// Power-law exponent controlling weight elasticity (`|d ln w / d ln rho| <= WEIGHT_EXPONENT`)
/// uniformly across both network throughput and response-memory utilization.
const WEIGHT_EXPONENT: f64 = 4.0;
/// Minimum reachable endpoint weight under heavy overload (keeps log-weight finite and allows fast
/// recovery once pressure subsides).
pub(crate) const MIN_WEIGHT: f64 = 0.05;
/// EWMA time constant (seconds) for log-weight damping across `/stats` polls.
const DAMPING_TAU_SECS: f64 = 30.0;
/// Hard ceiling on per-poll EWMA step (`1 / (1 + WEIGHT_EXPONENT)`), ensuring even delayed polls
/// or slow poll intervals stay strictly overdamped.
const MAX_DAMPING_ALPHA: f64 = 1.0 / (1.0 + WEIGHT_EXPONENT);
/// Log-weight snap threshold when recovering toward `0.0` (weight `1.0`, within ~1% of unweighted).
const RECOVERY_SNAP_LOG_EPSILON: f64 = 0.01;

/// Soft per-endpoint load targets used for gradual weighted-rendezvous routing based on `/stats`.
///
/// Each reachable endpoint receives a routing weight in `[0.05, 1.0]` derived from its worst
/// normalized load across per-direction network throughput (`max(ingress, egress) / network_bps`)
/// and priority-specific response memory utilization. Below `80%` of a configured target, the
/// target weight stays `1.0`; above `80%`, it tapers via a damped power law so skewed endpoints
/// shed only a deterministic subset of keys to their next rendezvous peer while uniformly loaded
/// endpoints fall back identically to pure rendezvous hashing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadBounds {
    /// Optional soft per-direction 10s network throughput target (`max(ingress, egress)`) per
    /// endpoint in bytes/sec (default: `None`, no throughput target).
    pub network_bps: Option<f64>,
    /// Soft response-memory utilization target for normal-priority profiles (default: `0.80`).
    pub normal_response_memory_utilization: f64,
    /// Soft response-memory utilization target for high-priority profiles (default: `0.95`).
    pub high_response_memory_utilization: f64,
    /// Maximum age of a `/stats` sample before optimistically assuming an endpoint is healthy and
    /// unweighted (default: `20 s`).
    pub stats_freshness: Duration,
    /// Interval between `/stats` polling rounds (default: `5 s`).
    pub stats_poll_interval: Duration,
}

impl Default for LoadBounds {
    fn default() -> Self {
        Self {
            network_bps: None,
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: 0.95,
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(5),
        }
    }
}

fn sanitize_non_negative(value: f64) -> f64 {
    if value.is_nan() || value <= 0.0 {
        0.0
    } else {
        value
    }
}

fn power_law_log_weight(ratio: f64) -> f64 {
    if ratio <= SOFT_LOAD_RATIO {
        return 0.0;
    }
    let min_log_weight = MIN_WEIGHT.ln();
    if !ratio.is_finite() {
        return min_log_weight;
    }
    (-WEIGHT_EXPONENT * (ratio / SOFT_LOAD_RATIO).ln()).max(min_log_weight)
}

impl LoadBounds {
    pub(crate) fn validate(self, stats_timeout: Duration) -> Result<(), &'static str> {
        if let Some(network_bps) = self.network_bps
            && (!network_bps.is_finite() || network_bps <= 0.0)
        {
            return Err("network_bps must be finite and positive");
        }
        if !self.normal_response_memory_utilization.is_finite()
            || self.normal_response_memory_utilization <= 0.0
            || self.normal_response_memory_utilization > 1.0
        {
            return Err("normal_response_memory_utilization must be in (0.0, 1.0]");
        }
        if !self.high_response_memory_utilization.is_finite()
            || self.high_response_memory_utilization <= 0.0
            || self.high_response_memory_utilization > 1.0
        {
            return Err("high_response_memory_utilization must be in (0.0, 1.0]");
        }
        if self.stats_freshness.is_zero() {
            return Err("stats_freshness must be positive");
        }
        if self.stats_poll_interval.is_zero() {
            return Err("stats_poll_interval must be positive");
        }
        let now = Instant::now();
        if now.checked_add(self.stats_poll_interval).is_none()
            || now.checked_add(self.stats_freshness).is_none()
        {
            return Err("stats intervals exceed the clock's supported range");
        }
        if self.stats_freshness < self.stats_poll_interval.saturating_add(stats_timeout) {
            return Err("stats_freshness must be at least stats_poll_interval + stats timeout");
        }
        Ok(())
    }

    fn target_log_weight(&self, stats: &Stats, priority: Priority) -> f64 {
        let network_ratio = self.network_bps.map_or(0.0, |limit| {
            let peak_direction = sanitize_non_negative(stats.ingress_throughput_10s_bps)
                .max(sanitize_non_negative(stats.egress_throughput_10s_bps));
            peak_direction / limit
        });

        let (raw_util, target) = match priority {
            Priority::Normal => (
                stats.response_memory_utilization.normal,
                self.normal_response_memory_utilization,
            ),
            Priority::High => (
                stats.response_memory_utilization.high,
                self.high_response_memory_utilization,
            ),
        };
        let memory_ratio = sanitize_non_negative(raw_util).min(1.0) / target;

        power_law_log_weight(network_ratio.max(memory_ratio))
    }

    fn damping_alpha(dt: Duration) -> f64 {
        if dt.is_zero() {
            return 0.0;
        }
        (-(-dt.as_secs_f64() / DAMPING_TAU_SECS).exp_m1()).min(MAX_DAMPING_ALPHA)
    }
}

/// Maps a uniform `u64` hash monotonically into an `Exp(1)` variate in `(0, ~36.74)` using the
/// top 52 bits so both endpoints `2^-53` and `1 - 2^-53` stay exact in IEEE-754 `f64`.
fn exp_unit(hash: u64) -> f64 {
    const SCALE: f64 = 1.0 / ((1u64 << 52) as f64);
    let u = ((hash >> 12) as f64 + 0.5) * SCALE;
    -(-u).ln_1p()
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct LoadSample {
    checked_at: Instant,
    recorded_at: Instant,
    weights: [f64; Priority::COUNT],
    memory_saturated: [bool; Priority::COUNT],
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum EndpointRouting {
    Reachable(f64),
    MemorySaturated(f64),
    Failed,
}

#[derive(Debug)]
struct EndpointState {
    /// Timestamp when the latest `/stats` poll started (or failure was observed), used to prevent
    /// an older slow poll from overwriting a newer observation.
    checked_at: Instant,
    /// Timestamp when the latest status was recorded (at poll completion), used for freshness
    /// expiry so a slow or timed-out poll starts fresh when recorded.
    recorded_at: Instant,
    failed: bool,
    /// Most recent damped weights, preserved across transient failures so an overloaded endpoint
    /// does not snap back toward weight `1.0` after one failed probe or transport error.
    last_sample: Option<LoadSample>,
}

/// Damped weighted-rendezvous router backed by per-endpoint `/stats` load state.
#[derive(Debug, Clone)]
pub(crate) struct EndpointRouter {
    states: Arc<DashMap<Endpoint, EndpointState>>,
    bounds: LoadBounds,
}

impl EndpointRouter {
    pub(crate) fn new(bounds: LoadBounds) -> Self {
        Self {
            states: Arc::new(DashMap::new()),
            bounds,
        }
    }

    pub(crate) const fn poll_interval(&self) -> Duration {
        self.bounds.stats_poll_interval
    }

    pub(crate) fn retain_endpoints(&self, endpoints: &Endpoints) {
        self.states
            .retain(|endpoint, _state| endpoints.contains(endpoint));
    }

    fn routing_at(&self, endpoint: &Endpoint, priority: Priority, now: Instant) -> EndpointRouting {
        let Some(state) = self.states.get(endpoint) else {
            return EndpointRouting::Reachable(1.0);
        };
        if now.saturating_duration_since(state.recorded_at) > self.bounds.stats_freshness {
            return EndpointRouting::Reachable(1.0);
        }
        if state.failed {
            return EndpointRouting::Failed;
        }
        match state.last_sample {
            Some(sample) => {
                let idx = priority.index();
                let weight = sample.weights[idx];
                if sample.memory_saturated[idx] {
                    EndpointRouting::MemorySaturated(weight)
                } else {
                    EndpointRouting::Reachable(weight)
                }
            }
            None => EndpointRouting::Reachable(1.0),
        }
    }

    #[cfg(test)]
    pub(crate) fn routing(&self, endpoint: &Endpoint, priority: Priority) -> EndpointRouting {
        self.routing_at(endpoint, priority, Instant::now())
    }

    #[cfg(test)]
    pub(crate) fn oldest_record_age(&self) -> Option<Duration> {
        let now = Instant::now();
        self.states
            .iter()
            .map(|entry| now.saturating_duration_since(entry.recorded_at))
            .max()
    }

    /// Selects the highest-preference endpoint in a single zero-allocation pass over `endpoints`
    /// using damped weighted rendezvous hashing: reachable endpoints strictly beat failed
    /// endpoints and compete by `exp_unit(hash) / weight` (with raw `hash` tie-breaking), reducing
    /// identically to pure unweighted rendezvous hashing whenever all reachable weights are equal.
    /// On failover retries (`exclude.is_some()`), endpoints reporting full response-memory
    /// saturation for `priority` rank behind reachable peers that still have headroom.
    pub(crate) fn select(
        &self,
        endpoints: &Endpoints,
        kind: &str,
        object: &str,
        exclude: Option<&Endpoint>,
        priority: Priority,
    ) -> Option<Endpoint> {
        let now = Instant::now();
        let is_retry = exclude.is_some();
        // Tuple: (tier, score, hash, unit_weight, endpoint).
        // tier 0: reachable (with memory headroom on retry)
        // tier 1: memory-saturated on retry
        // tier 2: failed
        let mut best: Option<(u8, f64, u64, bool, &Endpoint)> = None;
        for endpoint in endpoints.iter() {
            if exclude == Some(endpoint) {
                continue;
            }
            let hash = rendezvous_hash(kind, object, endpoint);
            // Because weights are in (0, 1.0], once a tier-0 winner has weight 1.0 no candidate
            // with hash >= best_hash can win, skipping both exp_unit and the DashMap lookup.
            if let Some((0, _, best_hash, true, _)) = best
                && hash >= best_hash
            {
                continue;
            }
            let unit = exp_unit(hash);
            // Even when the tier-0 winner is weighted (< 1.0), any candidate with unit > best_score
            // (or equal score and hash >= best_hash) has unit / weight >= unit and cannot win.
            if let Some((0, best_score, best_hash, _, _)) = best
                && (unit > best_score || (unit.total_cmp(&best_score).is_eq() && hash >= best_hash))
            {
                continue;
            }
            let (tier, score, unit_weight) = match self.routing_at(endpoint, priority, now) {
                EndpointRouting::Reachable(weight) => (0u8, unit / weight, weight >= 1.0),
                EndpointRouting::MemorySaturated(weight) => {
                    (u8::from(is_retry), unit / weight, weight >= 1.0)
                }
                EndpointRouting::Failed => (2u8, 0.0, false),
            };
            let better = match best {
                None => true,
                Some((best_tier, best_score, best_hash, _, _)) => tier
                    .cmp(&best_tier)
                    .then_with(|| score.total_cmp(&best_score))
                    .then_with(|| hash.cmp(&best_hash))
                    .is_lt(),
            };
            if better {
                best = Some((tier, score, hash, unit_weight, endpoint));
            }
        }
        best.map(|(_, _, _, _, endpoint)| endpoint.clone())
    }

    fn usable_baseline(
        &self,
        previous_state: Option<&EndpointState>,
        checked_at: Instant,
        recorded_at: Instant,
        preserve_across_failure: bool,
    ) -> Option<LoadSample> {
        let state = previous_state?;
        let sample = state.last_sample?;
        if checked_at.saturating_duration_since(state.recorded_at) > self.bounds.stats_freshness {
            return None;
        }
        let max_sample_age = if preserve_across_failure || state.failed {
            self.bounds.stats_freshness.saturating_mul(2)
        } else {
            self.bounds.stats_freshness
        };
        (recorded_at.saturating_duration_since(sample.recorded_at) <= max_sample_age)
            .then_some(sample)
    }

    fn damp_sample(
        &self,
        previous_state: Option<&EndpointState>,
        checked_at: Instant,
        recorded_at: Instant,
        stats: &Stats,
    ) -> LoadSample {
        let (previous_weights, dt) =
            match self.usable_baseline(previous_state, checked_at, recorded_at, false) {
                Some(sample) => (
                    sample.weights,
                    checked_at.saturating_duration_since(sample.checked_at),
                ),
                None => ([1.0; Priority::COUNT], self.bounds.stats_poll_interval),
            };
        let alpha = LoadBounds::damping_alpha(dt);
        let min_log_weight = MIN_WEIGHT.ln();
        let mut weights = [1.0; Priority::COUNT];
        let mut memory_saturated = [false; Priority::COUNT];
        for priority in Priority::ALL {
            let idx = priority.index();
            let raw_util = match priority {
                Priority::Normal => stats.response_memory_utilization.normal,
                Priority::High => stats.response_memory_utilization.high,
            };
            memory_saturated[idx] = sanitize_non_negative(raw_util) >= 1.0;
            let previous_log_weight = previous_weights[idx].ln();
            let target = self.bounds.target_log_weight(stats, priority);
            let mut damped_log_weight =
                previous_log_weight + alpha * (target - previous_log_weight);
            if target == 0.0 && damped_log_weight > -RECOVERY_SNAP_LOG_EPSILON {
                damped_log_weight = 0.0;
            }
            damped_log_weight = damped_log_weight.clamp(min_log_weight, 0.0);
            weights[idx] = if damped_log_weight == 0.0 {
                1.0
            } else {
                damped_log_weight.exp().clamp(MIN_WEIGHT, 1.0)
            };
        }
        LoadSample {
            checked_at,
            recorded_at,
            weights,
            memory_saturated,
        }
    }

    pub(crate) fn record_poll(
        &self,
        endpoint: Endpoint,
        checked_at: Instant,
        recorded_at: Instant,
        stats: Option<Stats>,
    ) {
        let build_state = |previous_state: Option<&EndpointState>| {
            let (failed, last_sample) = if let Some(stats) = stats {
                (
                    false,
                    Some(self.damp_sample(previous_state, checked_at, recorded_at, &stats)),
                )
            } else {
                (
                    true,
                    self.usable_baseline(previous_state, checked_at, recorded_at, true),
                )
            };
            EndpointState {
                checked_at,
                recorded_at,
                failed,
                last_sample,
            }
        };
        match self.states.entry(endpoint) {
            dashmap::Entry::Occupied(mut entry) => {
                if entry.get().checked_at <= checked_at {
                    let next = build_state(Some(entry.get()));
                    entry.insert(next);
                }
            }
            dashmap::Entry::Vacant(entry) => {
                entry.insert(build_state(None));
            }
        }
    }

    pub(crate) fn mark_failed(&self, endpoint: Endpoint) {
        let now = Instant::now();
        self.record_poll(endpoint, now, now, None);
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, time::Duration};

    use cachey_common::{Priority, ResponseMemoryUtilization, Stats};
    use proptest::{collection, prop_assert_eq, proptest};
    use rstest::rstest;
    use tokio::time::{Instant, advance};

    use super::{
        EndpointRouter, EndpointRouting, EndpointState, LoadBounds, LoadSample, MAX_DAMPING_ALPHA,
        MIN_WEIGHT, exp_unit,
    };
    use crate::endpoints::{Endpoint, Endpoints, rendezvous_hash};

    struct TwoNodeFixture {
        ep_a: Endpoint,
        ep_b: Endpoint,
        endpoints: Endpoints,
        keys: Vec<String>,
        pure_a: Vec<bool>,
        demands: Vec<f64>,
    }

    fn two_node_fixture(prefix: &str, demand_a: f64, demand_b: f64) -> TwoNodeFixture {
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone()].into_iter().collect();
        let keys: Vec<String> = (0..1000).map(|i| format!("{prefix}-{i}")).collect();
        let pure_a: Vec<bool> = keys
            .iter()
            .map(|k| endpoints.rendezvous_hash_sorted("chunks", k)[0] == ep_a)
            .collect();
        let count_a = pure_a.iter().filter(|&&is_a| is_a).count() as f64;
        let count_b = (keys.len() as f64) - count_a;
        let demands = pure_a
            .iter()
            .map(|&is_a| {
                if is_a {
                    demand_a / count_a
                } else {
                    demand_b / count_b
                }
            })
            .collect();
        TwoNodeFixture {
            ep_a,
            ep_b,
            endpoints,
            keys,
            pure_a,
            demands,
        }
    }

    #[test]
    fn exp_unit_handles_bucket_boundaries_and_extremes() {
        let e0 = exp_unit(0);
        let e_same_bucket = exp_unit(4095);
        let e_next_bucket = exp_unit(4096);
        let e_prev_max = exp_unit(u64::MAX - 4096);
        let e_max = exp_unit(u64::MAX);
        for v in [e0, e_same_bucket, e_next_bucket, e_prev_max, e_max] {
            assert!(v.is_finite() && v > 0.0, "non-positive/non-finite: {v}");
        }
        assert!(e0.total_cmp(&e_same_bucket).is_eq());
        assert!(e_same_bucket < e_next_bucket);
        assert!(e_next_bucket < e_prev_max);
        assert!(e_prev_max < e_max);
    }

    #[test]
    fn weighted_selection_matches_pure_rendezvous_at_equal_non_unit_weights_and_splits_unequal_weights()
     {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            ..LoadBounds::default()
        };
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let ep_c: Endpoint = "10.0.0.3:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone(), ep_c.clone()]
            .into_iter()
            .collect();

        let router = EndpointRouter::new(bounds);
        let now = Instant::now();
        let overloaded = Stats {
            egress_throughput_10s_bps: 150.0,
            ..Stats::default()
        };
        for ep in [&ep_a, &ep_b, &ep_c] {
            router.record_poll(ep.clone(), now, now, Some(overloaded));
        }
        let EndpointRouting::Reachable(w_eq) = router.routing(&ep_a, Priority::Normal) else {
            panic!("expected reachable weight");
        };
        assert!(w_eq < 1.0 && w_eq > MIN_WEIGHT);
        for i in 0..256 {
            let key = format!("eq-{i}");
            let expected = endpoints.rendezvous_hash_sorted("chunks", &key)[0].clone();
            assert_eq!(
                router
                    .select(&endpoints, "chunks", &key, None, Priority::Normal)
                    .unwrap(),
                expected
            );
        }

        // Known unequal weights: ep_a = 0.5, ep_b = 1.0 => ep_a should own ~1/3 of keys.
        let pair: Endpoints = [ep_a.clone(), ep_b.clone()].into_iter().collect();
        let skewed = EndpointRouter::new(bounds);
        for (ep, weight) in [(&ep_a, 0.5), (&ep_b, 1.0)] {
            skewed.states.insert(
                ep.clone(),
                EndpointState {
                    checked_at: now,
                    recorded_at: now,
                    failed: false,
                    last_sample: Some(LoadSample {
                        checked_at: now,
                        recorded_at: now,
                        weights: [weight; Priority::COUNT],
                        memory_saturated: [false; Priority::COUNT],
                    }),
                },
            );
        }
        let owned_a = (0..3000)
            .filter(|i| {
                skewed
                    .select(
                        &pair,
                        "chunks",
                        &format!("share-{i}"),
                        None,
                        Priority::Normal,
                    )
                    .as_ref()
                    == Some(&ep_a)
            })
            .count();
        assert!(
            (900..=1100).contains(&owned_a),
            "expected ~1000/3000 keys on weight-0.5 node, got {owned_a}"
        );
    }

    proptest! {
        #[test]
        fn exp_unit_is_monotonic_finite_and_positive(a in proptest::arbitrary::any::<u64>(), b in proptest::arbitrary::any::<u64>()) {
            let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
            let (e_lo, e_hi) = (exp_unit(lo), exp_unit(hi));
            proptest::prop_assert!(e_lo.is_finite() && e_lo > 0.0);
            proptest::prop_assert!(e_hi.is_finite() && e_hi > 0.0);
            proptest::prop_assert!(e_lo <= e_hi);
            if (lo >> 12) < (hi >> 12) {
                proptest::prop_assert!(e_lo < e_hi);
            }
        }

        #[test]
        fn select_matches_sorted_reference_and_equal_weight_pure_rendezvous(
            states in collection::vec((0u8..5, 0u16..=220, 0u8..=100, 1u8..=3), 0..=8),
            kind in "[a-z0-9-]{1,12}",
            key in "[a-z0-9-]{1,16}",
            excl_idx in 0usize..10,
            high_priority in proptest::arbitrary::any::<bool>(),
            cap_network in proptest::arbitrary::any::<bool>(),
        ) {
            let priority = if high_priority { Priority::High } else { Priority::Normal };
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            rt.block_on(async {
                let bounds = LoadBounds {
                    network_bps: cap_network.then_some(100.0),
                    normal_response_memory_utilization: 0.80,
                    high_response_memory_utilization: 0.95,
                    stats_freshness: Duration::from_secs(10),
                    stats_poll_interval: Duration::from_secs(5),
                };
                let router = EndpointRouter::new(bounds);
                let endpoints: Endpoints = (0..states.len())
                    .map(|i| Endpoint::new(format!("10.0.0.{}:443", i + 1)).unwrap())
                    .collect();
                let t0 = Instant::now();
                let t1 = t0 + Duration::from_secs(12);
                for (ep, &(mode, bps, mem_pct, polls)) in endpoints.iter().zip(&states) {
                    match mode {
                        0 => {}
                        1 => {
                            router.record_poll(
                                ep.clone(),
                                t0,
                                t0,
                                Some(Stats {
                                    egress_throughput_10s_bps: 200.0,
                                    ..Stats::default()
                                }),
                            );
                        }
                        2 => router.record_poll(ep.clone(), t1, t1, None),
                        3 => {
                            let sample = Stats {
                                response_memory_utilization: ResponseMemoryUtilization {
                                    normal: 1.0,
                                    high: 1.0,
                                },
                                ..Stats::default()
                            };
                            for p in 0..polls {
                                let ts = t1 + Duration::from_secs(u64::from(p) * 2);
                                router.record_poll(ep.clone(), ts, ts, Some(sample));
                            }
                        }
                        _ => {
                            let sample = Stats {
                                ingress_throughput_10s_bps: f64::from(bps),
                                egress_throughput_10s_bps: f64::from(bps / 2),
                                response_memory_utilization: ResponseMemoryUtilization {
                                    normal: f64::from(mem_pct) / 100.0,
                                    high: f64::from(mem_pct) / 100.0,
                                },
                            };
                            for p in 0..polls {
                                let ts = t1 + Duration::from_secs(u64::from(p) * 2);
                                router.record_poll(ep.clone(), ts, ts, Some(sample));
                            }
                        }
                    }
                }
                advance(Duration::from_secs(16)).await;

                let exclude = endpoints.iter().nth(excl_idx);
                let is_retry = exclude.is_some();
                let expected = endpoints
                    .iter()
                    .filter(|ep| exclude != Some(*ep))
                    .min_by(|a, b| {
                        let key_of = |ep: &Endpoint| {
                            let hash = rendezvous_hash(&kind, &key, ep);
                            let u = ((hash >> 12) as f64 + 0.5) / ((1u64 << 52) as f64);
                            let score_unit = -(1.0 - u).ln();
                            match router.routing(ep, priority) {
                                EndpointRouting::Reachable(weight) => {
                                    (0u8, score_unit / weight, hash)
                                }
                                EndpointRouting::MemorySaturated(weight) => {
                                    (u8::from(is_retry), score_unit / weight, hash)
                                }
                                EndpointRouting::Failed => (2u8, 0.0, hash),
                            }
                        };
                        let (ta, sa, ha) = key_of(a);
                        let (tb, sb, hb) = key_of(b);
                        ta.cmp(&tb)
                            .then_with(|| sa.total_cmp(&sb))
                            .then_with(|| ha.cmp(&hb))
                    })
                    .cloned();
                let selected = router.select(&endpoints, &kind, &key, exclude, priority);
                prop_assert_eq!(&selected, &expected);

                let active_routings: Vec<EndpointRouting> = endpoints
                    .iter()
                    .filter(|ep| exclude != Some(*ep))
                    .map(|ep| router.routing(ep, priority))
                    .collect();
                if let Some(&first) = active_routings.first()
                    && active_routings.iter().all(|&r| r == first)
                {
                    let pure = endpoints
                        .rendezvous_hash_sorted(&kind, &key)
                        .into_iter()
                        .find(|ep| exclude != Some(ep));
                    prop_assert_eq!(selected, pure);
                }
                Ok(())
            })?;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn router_preserves_load_history_across_transient_and_missed_round_failures() {
        let ep: Endpoint = "10.0.0.1:443".parse().unwrap();
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(5),
            ..LoadBounds::default()
        };
        let router = EndpointRouter::new(bounds);
        let saturated = Stats {
            egress_throughput_10s_bps: 500.0,
            response_memory_utilization: ResponseMemoryUtilization {
                normal: 1.0,
                high: 1.0,
            },
            ..Stats::default()
        };

        let record_now = |stats| {
            let now = Instant::now();
            router.record_poll(ep.clone(), now, now, stats);
        };
        for step in 0..10 {
            if step > 0 {
                advance(bounds.stats_poll_interval).await;
            }
            record_now(Some(saturated));
        }
        let reachable_weight = |priority| match router.routing(&ep, priority) {
            EndpointRouting::Reachable(weight) | EndpointRouting::MemorySaturated(weight) => weight,
            EndpointRouting::Failed => panic!("expected reachable for {priority:?}"),
        };
        let previous_normal_weight = reachable_weight(Priority::Normal);
        let previous_high_weight = reachable_weight(Priority::High);
        assert!(previous_normal_weight < 0.25 && previous_high_weight < 0.25);

        // Transient failure must reject older outstanding polls and preserve load history so an
        // overloaded recovery does not snap back toward 1.0.
        let older_poll_start = Instant::now();
        advance(Duration::from_secs(3)).await;
        router.mark_failed(ep.clone());
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );
        router.record_poll(
            ep.clone(),
            older_poll_start,
            Instant::now(),
            Some(Stats::default()),
        );
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );

        advance(Duration::from_secs(2)).await;
        record_now(Some(saturated));
        for (priority, previous_weight) in [
            (Priority::Normal, previous_normal_weight),
            (Priority::High, previous_high_weight),
        ] {
            let weight = reachable_weight(priority);
            assert!(
                weight <= previous_weight + 1e-9,
                "{priority:?}: weight jumped from {previous_weight} to {weight} after transient failure"
            );
        }

        // A timed-out probe in a 16s large-pool round starts within freshness (t=16.01s) and
        // finishes slightly after freshness (t=20.01s), then recovers overloaded at t=32.02s.
        // Continuity checks checked_at, so the overloaded baseline is preserved rather than reset.
        let weight_before_missed_round = reachable_weight(Priority::Normal);
        advance(Duration::from_millis(16_010)).await;
        let timed_out_checked_at = Instant::now();
        advance(Duration::from_secs(4)).await;
        router.record_poll(ep.clone(), timed_out_checked_at, Instant::now(), None);
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );
        advance(Duration::from_millis(12_010)).await;
        record_now(Some(saturated));
        let weight_after_missed_round = reachable_weight(Priority::Normal);
        assert!(
            weight_after_missed_round <= weight_before_missed_round + 1e-9,
            "weight jumped from {weight_before_missed_round} to {weight_after_missed_round} after missed round"
        );

        // An extended failure streak past 2 * stats_freshness still expires genuinely old history.
        for _ in 0..2 {
            advance(Duration::from_secs(15)).await;
            record_now(None);
        }
        advance(Duration::from_secs(15)).await;
        record_now(Some(Stats::default()));
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn router_caps_delayed_poll_alpha_and_expires_stale_state() {
        let ep: Endpoint = "10.0.0.1:443".parse().unwrap();
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            stats_freshness: Duration::from_secs(20),
            stats_poll_interval: Duration::from_secs(5),
            ..LoadBounds::default()
        };
        let router = EndpointRouter::new(bounds);
        let saturated = Stats {
            egress_throughput_10s_bps: 500.0,
            ..Stats::default()
        };

        for step in 0..4 {
            if step > 0 {
                advance(bounds.stats_poll_interval).await;
            }
            let now = Instant::now();
            router.record_poll(ep.clone(), now, now, Some(saturated));
        }

        // A delayed poll just before stats_freshness expiry must still obey MAX_DAMPING_ALPHA.
        let EndpointRouting::Reachable(before_delayed) = router.routing(&ep, Priority::Normal)
        else {
            panic!("expected reachable");
        };
        advance(Duration::from_secs(19)).await;
        let delayed_at = Instant::now();
        router.record_poll(ep.clone(), delayed_at, delayed_at, Some(Stats::default()));
        let EndpointRouting::Reachable(after_delayed) = router.routing(&ep, Priority::Normal)
        else {
            panic!("expected reachable");
        };
        let expected_after_delayed = (before_delayed.ln() * (1.0 - MAX_DAMPING_ALPHA)).exp();
        assert!(
            (after_delayed - expected_after_delayed).abs() < 1e-9,
            "delayed poll stepped to {after_delayed}, expected {expected_after_delayed}"
        );

        // Expiry past stats_freshness discards stale overload history and reverts Failed to 1.0.
        advance(Duration::from_secs(21)).await;
        let fresh_at = Instant::now();
        router.record_poll(ep.clone(), fresh_at, fresh_at, Some(Stats::default()));
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
        router.mark_failed(ep.clone());
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Failed
        );
        advance(Duration::from_secs(21)).await;
        assert_eq!(
            router.routing(&ep, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[rstest]
    #[case::per_direction_below_soft(60.0, 60.0, 0.0, Priority::Normal, 0.95, 1.0)]
    #[case::normal_full_partition_does_not_shed_high(0.0, 0.0, 0.75, Priority::High, 0.95, 1.0)]
    #[case::ingress_at_target(100.0, 10.0, 0.0, Priority::Normal, 0.95, 0.80_f64.powi(4))]
    #[case::egress_at_target(10.0, 100.0, 0.0, Priority::Normal, 0.95, 0.80_f64.powi(4))]
    #[case::high_uses_high_memory_target(0.0, 0.0, 0.95, Priority::High, 0.95, 0.80_f64.powi(4))]
    #[case::worst_of_network_and_memory_not_sum(
        100.0,
        0.0,
        0.80,
        Priority::Normal,
        0.95,
        0.80_f64.powi(4)
    )]
    #[case::memory_full_normal(0.0, 0.0, 1.0, Priority::Normal, 0.95, (0.80_f64 * 0.80).powi(4))]
    #[case::memory_full_high(0.0, 0.0, 1.0, Priority::High, 0.95, (0.80_f64 * 0.95).powi(4))]
    #[case::memory_full_unit_cap_continuous(0.0, 0.0, 1.0, Priority::High, 1.0, 0.80_f64.powi(4))]
    #[case::nan_and_negative_sanitized(f64::NAN, -50.0, f64::NAN, Priority::Normal, 0.95, 1.0)]
    #[case::infinite_throughput_clamps(0.0, f64::INFINITY, 0.0, Priority::Normal, 0.95, MIN_WEIGHT)]
    fn target_weight_handles_per_direction_bounds_memory_and_non_finite_stats(
        #[case] ingress: f64,
        #[case] egress: f64,
        #[case] mem_util: f64,
        #[case] priority: Priority,
        #[case] high_cap: f64,
        #[case] expected_weight: f64,
    ) {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            normal_response_memory_utilization: 0.80,
            high_response_memory_utilization: high_cap,
            ..LoadBounds::default()
        };
        let stats = Stats {
            ingress_throughput_10s_bps: ingress,
            egress_throughput_10s_bps: egress,
            response_memory_utilization: ResponseMemoryUtilization {
                normal: mem_util,
                high: mem_util,
            },
        };
        let actual = bounds.target_log_weight(&stats, priority).exp();
        assert!(
            (actual - expected_weight).abs() < 1e-9,
            "expected {expected_weight}, got {actual}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn weighted_routing_sheds_unidirectionally_nests_spills_and_recovers_to_pure_rendezvous()
    {
        let bounds = LoadBounds {
            network_bps: Some(100.0),
            ..LoadBounds::default()
        };
        let router = EndpointRouter::new(bounds);
        let ep_a: Endpoint = "10.0.0.1:443".parse().unwrap();
        let ep_b: Endpoint = "10.0.0.2:443".parse().unwrap();
        let ep_c: Endpoint = "10.0.0.3:443".parse().unwrap();
        let endpoints: Endpoints = [ep_a.clone(), ep_b.clone(), ep_c.clone()]
            .into_iter()
            .collect();
        let keys: Vec<String> = (0..300).map(|i| format!("obj-{i}")).collect();
        let pure: Vec<Vec<Endpoint>> = keys
            .iter()
            .map(|k| endpoints.rendezvous_hash_sorted("chunks", k))
            .collect();

        let mut prev_spilled = HashSet::new();
        for step in 0..6 {
            if step > 0 {
                advance(bounds.stats_poll_interval).await;
            }
            let now = Instant::now();
            router.record_poll(
                ep_a.clone(),
                now,
                now,
                Some(Stats {
                    egress_throughput_10s_bps: 150.0,
                    ..Stats::default()
                }),
            );
            router.record_poll(ep_b.clone(), now, now, Some(Stats::default()));
            router.record_poll(ep_c.clone(), now, now, Some(Stats::default()));

            let mut spilled = HashSet::new();
            for (i, key) in keys.iter().enumerate() {
                let selected = router
                    .select(&endpoints, "chunks", key, None, Priority::Normal)
                    .unwrap();
                if pure[i][0] == ep_a {
                    if selected != ep_a {
                        assert_eq!(selected, pure[i][1]);
                        spilled.insert(i);
                    }
                } else {
                    assert_eq!(selected, pure[i][0]);
                }
            }
            assert!(prev_spilled.is_subset(&spilled));
            prev_spilled = spilled;
        }
        assert!(!prev_spilled.is_empty() && prev_spilled.len() < keys.len() / 2);

        for _ in 0..45 {
            advance(bounds.stats_poll_interval).await;
            let now = Instant::now();
            for ep in [&ep_a, &ep_b, &ep_c] {
                router.record_poll(ep.clone(), now, now, Some(Stats::default()));
            }
        }
        assert_eq!(
            router.routing(&ep_a, Priority::Normal),
            EndpointRouting::Reachable(1.0)
        );
    }

    #[rstest]
    #[case::moderate_skew_5s(80.0, 40.0, 5, 75.0, 75.0, 5.0)]
    #[case::moderate_skew_10s(80.0, 40.0, 10, 75.0, 75.0, 5.0)]
    #[case::near_bound_skew_5s(78.0, 70.0, 5, 77.0, 75.0, 3.0)]
    #[case::both_overloaded_5s(95.0, 90.0, 5, 95.0, 95.0, 3.0)]
    #[tokio::test(start_paused = true)]
    async fn damped_weighted_routing_stabilizes_two_node_pool_without_oscillation(
        #[case] demand_a: f64,
        #[case] demand_b: f64,
        #[case] poll_secs: u64,
        #[case] max_allowed_a: f64,
        #[case] max_allowed_b: f64,
        #[case] max_ripple_a: f64,
    ) {
        let bounds = LoadBounds {
            network_bps: Some(75.0),
            stats_poll_interval: Duration::from_secs(poll_secs),
            stats_freshness: Duration::from_secs(poll_secs * 3),
            ..LoadBounds::default()
        };
        let router = EndpointRouter::new(bounds);
        let fixture = two_node_fixture("skew", demand_a, demand_b);

        let mut ring_a = [demand_a; 10];
        let mut ring_b = [demand_b; 10];
        let mut history_a = Vec::with_capacity(150);
        let mut history_b = Vec::with_capacity(150);

        for sec in 0..150usize {
            if sec.is_multiple_of(poll_secs as usize) {
                let now = Instant::now();
                for (ep, ring) in [(&fixture.ep_a, &ring_a), (&fixture.ep_b, &ring_b)] {
                    router.record_poll(
                        ep.clone(),
                        now,
                        now,
                        Some(Stats {
                            egress_throughput_10s_bps: ring.iter().sum::<f64>() / 10.0,
                            ..Stats::default()
                        }),
                    );
                }
            }

            let mut load_a = 0.0;
            let mut load_b = 0.0;
            for (key, &demand) in fixture.keys.iter().zip(&fixture.demands) {
                if router
                    .select(&fixture.endpoints, "chunks", key, None, Priority::Normal)
                    .as_ref()
                    == Some(&fixture.ep_a)
                {
                    load_a += demand;
                } else {
                    load_b += demand;
                }
            }
            ring_a[sec % 10] = load_a;
            ring_b[sec % 10] = load_b;
            history_a.push(load_a);
            history_b.push(load_b);
            advance(Duration::from_secs(1)).await;
        }

        let max_a = history_a[80..].iter().copied().fold(0.0_f64, f64::max);
        let min_a = history_a[80..]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        let max_b = history_b[80..].iter().copied().fold(0.0_f64, f64::max);
        assert!(max_a <= max_allowed_a, "max_a={max_a} > {max_allowed_a}");
        assert!(max_b <= max_allowed_b, "max_b={max_b} > {max_allowed_b}");
        assert!(
            max_a - min_a <= max_ripple_a,
            "ripple {} > {max_ripple_a} ({min_a}..{max_a})",
            max_a - min_a
        );
    }

    #[rstest]
    #[case::high_both_near_saturation(Priority::High, 0.98, 0.96, 0.99, 0.01, 2)]
    #[case::high_heavy_skew(Priority::High, 1.50, 0.30, 1.00, 0.02, 5)]
    #[case::normal_asymmetric(Priority::Normal, 0.95, 0.45, 0.78, 0.02, 4)]
    #[case::normal_heavy_skew(Priority::Normal, 1.40, 0.20, 0.90, 0.03, 10)]
    #[tokio::test(start_paused = true)]
    async fn damped_weighted_routing_stabilizes_response_memory_without_oscillation(
        #[case] priority: Priority,
        #[case] demand_a: f64,
        #[case] demand_b: f64,
        #[case] max_allowed_a: f64,
        #[case] max_ripple_a: f64,
        #[case] max_steady_flips_per_poll: usize,
    ) {
        let bounds = LoadBounds::default();
        let router = EndpointRouter::new(bounds);
        let fixture = two_node_fixture("mem", demand_a, demand_b);

        let mut load_a = demand_a;
        let mut load_b = demand_b;
        let mut prev_owner = fixture.pure_a;
        let mut history_a = Vec::with_capacity(40);
        let mut steady_max_flips = 0usize;

        for poll in 0..40usize {
            let now = Instant::now();
            for (ep, offered) in [(&fixture.ep_a, load_a), (&fixture.ep_b, load_b)] {
                let util = offered.min(1.0);
                let mem = match priority {
                    Priority::Normal => ResponseMemoryUtilization {
                        normal: util,
                        high: util,
                    },
                    Priority::High => ResponseMemoryUtilization {
                        normal: 0.0,
                        high: util,
                    },
                };
                router.record_poll(
                    ep.clone(),
                    now,
                    now,
                    Some(Stats {
                        response_memory_utilization: mem,
                        ..Stats::default()
                    }),
                );
            }

            let mut next_a = 0.0;
            let mut next_b = 0.0;
            let mut flips = 0usize;
            for ((key, &demand), owner_a) in fixture
                .keys
                .iter()
                .zip(&fixture.demands)
                .zip(&mut prev_owner)
            {
                let routed_a = router
                    .select(&fixture.endpoints, "chunks", key, None, priority)
                    .as_ref()
                    == Some(&fixture.ep_a);
                if routed_a != *owner_a {
                    flips += 1;
                    *owner_a = routed_a;
                }
                if routed_a {
                    next_a += demand;
                } else {
                    next_b += demand;
                }
            }
            load_a = next_a;
            load_b = next_b;
            history_a.push(load_a);
            if poll >= 20 {
                steady_max_flips = steady_max_flips.max(flips);
            }
            advance(bounds.stats_poll_interval).await;
        }

        let max_a = history_a[20..].iter().copied().fold(0.0_f64, f64::max);
        let min_a = history_a[20..]
            .iter()
            .copied()
            .fold(f64::INFINITY, f64::min);
        assert!(max_a <= max_allowed_a, "max_a={max_a} > {max_allowed_a}");
        assert!(
            max_a - min_a <= max_ripple_a,
            "ripple {} > {max_ripple_a} ({min_a}..{max_a})",
            max_a - min_a
        );
        assert!(
            steady_max_flips <= max_steady_flips_per_poll,
            "steady_max_flips={steady_max_flips} > {max_steady_flips_per_poll}"
        );
    }
}
