#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fmt,
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};

use cachey_common::Priority;
use dashmap::DashMap;
use http::uri::{Authority, Scheme};
use hyper::client::conn::http2 as hyper_h2;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use smallvec::SmallVec;
use tokio::{sync::watch, time::Instant};

use crate::{
    endpoints::{Endpoint, Endpoints},
    metrics::PoolMetrics,
    transport::{
        Connector, EmptyBody, EndpointTarget, H2Sender, HTTP2_INITIAL_MAX_SEND_STREAMS,
        TransportError, dial_h2_connection, fmt_hyper_error, h2_builder, is_per_stream_reset,
        is_retryable_h2_error,
    },
};

/// Cooldown before starting another speculative background spill dial after a dial failure.
/// Foreground dials (cold start or recovery when no `Ready` slot exists) bypass this cooldown so
/// endpoint recovery stays immediate.
const SPILL_DIAL_COOLDOWN: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestMode {
    /// Data fetch: may trigger background spill dials when warm slots are saturated.
    Fetch,
    /// Lightweight health probe (`/stats`): rides warm slots without triggering spill dials.
    Probe,
}

pub(crate) trait ResponseError {
    fn transport_error(&self) -> Option<&TransportError>;
}

impl ResponseError for () {
    fn transport_error(&self) -> Option<&TransportError> {
        None
    }
}

type SharedDialOutcome = Result<H2Sender, Arc<TransportError>>;

struct ReadyConn {
    sender: H2Sender,
    metrics: PoolMetrics,
}

impl ReadyConn {
    fn new(sender: H2Sender, metrics: PoolMetrics) -> Self {
        metrics.inc_ready_connections();
        Self { sender, metrics }
    }
}

impl Drop for ReadyConn {
    fn drop(&mut self) {
        self.metrics.dec_ready_connections();
    }
}

#[derive(Default, Clone, Copy)]
struct SlotLoad {
    in_flight_streams: usize,
    in_flight_bytes: u128,
}

impl SlotLoad {
    fn add(&mut self, bytes: usize) {
        self.in_flight_streams += 1;
        self.in_flight_bytes = self.in_flight_bytes.saturating_add(bytes as u128);
    }

    fn release(&mut self, bytes: usize) {
        debug_assert!(self.in_flight_streams > 0);
        self.in_flight_streams = self.in_flight_streams.saturating_sub(1);
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(bytes as u128);
    }
}

enum SlotState {
    Idle,
    Connecting {
        generation: u64,
        load: SlotLoad,
        rx: watch::Receiver<Option<SharedDialOutcome>>,
    },
    Ready {
        generation: u64,
        load: SlotLoad,
        opened_at: Instant,
        last_used: Instant,
        last_progress_at: Instant,
        suspect: bool,
        conn: ReadyConn,
    },
}

struct SlotEntry {
    next_generation: u64,
    state: SlotState,
}

impl SlotEntry {
    fn new() -> Self {
        Self {
            next_generation: 0,
            state: SlotState::Idle,
        }
    }

    fn load(&self) -> SlotLoad {
        match &self.state {
            SlotState::Idle => SlotLoad::default(),
            SlotState::Connecting { load, .. } | SlotState::Ready { load, .. } => *load,
        }
    }

    fn release_lease(&mut self, generation: u64, bytes: usize) {
        match &mut self.state {
            SlotState::Connecting {
                generation: g,
                load,
                ..
            } if *g == generation => {
                load.release(bytes);
            }
            SlotState::Ready {
                generation: g,
                load,
                last_used,
                ..
            } if *g == generation => {
                load.release(bytes);
                if load.in_flight_streams == 0 {
                    *last_used = Instant::now();
                }
            }
            _ => {}
        }
    }
}

/// Resets `SlotState::Connecting` back to `Idle` if a dial task unwinds or is cancelled.
struct ConnectingGuard {
    group: Weak<EndpointSlotGroup>,
    idx: usize,
    generation: u64,
    armed: bool,
}

impl ConnectingGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ConnectingGuard {
    fn drop(&mut self) {
        if self.armed
            && let Some(group) = self.group.upgrade()
        {
            group
                .state
                .lock()
                .clear_connecting(self.idx, self.generation);
        }
    }
}

async fn await_shared_dial(
    mut rx: watch::Receiver<Option<SharedDialOutcome>>,
) -> Result<H2Sender, TransportError> {
    match rx.wait_for(Option::is_some).await {
        Ok(guard) => guard
            .as_ref()
            .expect("wait_for guarantees Some")
            .clone()
            .map_err(TransportError::SharedDial),
        Err(_) => Err(TransportError::DialAborted),
    }
}

enum CheckoutHandle {
    Ready(H2Sender),
    Dialing(watch::Receiver<Option<SharedDialOutcome>>),
}

/// Holds a checked-out `(Endpoint, slot, generation)` and releases its in-flight stream and byte
/// counts on drop while that connection generation remains active in the slot.
struct SlotLease {
    group: Arc<EndpointSlotGroup>,
    idx: usize,
    generation: u64,
    bytes: usize,
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        self.group.state.lock().slots[self.idx].release_lease(self.generation, self.bytes);
    }
}

struct EndpointState {
    slots: Box<[SlotEntry]>,
    spill_cooldown_until: Option<Instant>,
}

impl EndpointState {
    fn spill_cooldown_active(&self) -> bool {
        self.spill_cooldown_until
            .is_some_and(|until| Instant::now() < until)
    }

    fn start_dial(
        &mut self,
        group: &Arc<EndpointSlotGroup>,
        idx: usize,
        dial_ctx: &Arc<DialContext>,
        initial_load: SlotLoad,
    ) -> (u64, watch::Receiver<Option<SharedDialOutcome>>) {
        dial_ctx.metrics.inc_dial();
        let slot = &mut self.slots[idx];
        slot.next_generation += 1;
        let generation = slot.next_generation;
        let (tx, rx) = watch::channel(None);
        slot.state = SlotState::Connecting {
            generation,
            load: initial_load,
            rx: rx.clone(),
        };
        EndpointSlotGroup::spawn_dial(
            Arc::downgrade(group),
            group.target.clone(),
            idx,
            generation,
            Arc::clone(dial_ctx),
            tx,
        );
        (generation, rx)
    }

    fn install_ready(
        &mut self,
        idx: usize,
        generation: u64,
        sender: H2Sender,
        metrics: PoolMetrics,
    ) -> bool {
        let slot = &mut self.slots[idx];
        if let SlotState::Connecting {
            generation: g,
            load,
            ..
        } = &slot.state
            && *g == generation
        {
            let load = *load;
            let now = Instant::now();
            slot.state = SlotState::Ready {
                generation,
                load,
                opened_at: now,
                last_used: now,
                last_progress_at: now,
                suspect: false,
                conn: ReadyConn::new(sender, metrics),
            };
            self.spill_cooldown_until = None;
            true
        } else {
            false
        }
    }

    fn clear_connecting(&mut self, idx: usize, generation: u64) {
        let slot = &mut self.slots[idx];
        if matches!(slot.state, SlotState::Connecting { generation: g, .. } if g == generation) {
            slot.state = SlotState::Idle;
        }
    }

    fn fail_dial(&mut self, idx: usize, generation: u64) {
        self.clear_connecting(idx, generation);
        self.spill_cooldown_until = Some(Instant::now() + SPILL_DIAL_COOLDOWN);
    }

    fn note_short_lived_close(&mut self, opened_at: Instant) {
        if opened_at.elapsed() < SPILL_DIAL_COOLDOWN {
            self.spill_cooldown_until = Some(Instant::now() + SPILL_DIAL_COOLDOWN);
        }
    }

    fn invalidate_ready(&mut self, idx: usize, generation: u64) -> Option<ReadyConn> {
        let slot = &mut self.slots[idx];
        if matches!(slot.state, SlotState::Ready { generation: g, .. } if g == generation)
            && let SlotState::Ready {
                opened_at, conn, ..
            } = std::mem::replace(&mut slot.state, SlotState::Idle)
        {
            self.note_short_lived_close(opened_at);
            Some(conn)
        } else {
            None
        }
    }

    fn reap_closed(&mut self) -> SmallVec<[ReadyConn; 4]> {
        let mut reaped = SmallVec::new();
        let mut any_short_lived = false;
        for slot in &mut self.slots {
            match &slot.state {
                SlotState::Ready { conn, .. } if conn.sender.is_closed() => {
                    if let SlotState::Ready {
                        opened_at, conn, ..
                    } = std::mem::replace(&mut slot.state, SlotState::Idle)
                    {
                        if opened_at.elapsed() < SPILL_DIAL_COOLDOWN {
                            any_short_lived = true;
                        }
                        reaped.push(conn);
                    }
                }
                SlotState::Connecting { rx, .. }
                    if rx.has_changed().is_err() && rx.borrow().is_none() =>
                {
                    slot.state = SlotState::Idle;
                }
                _ => {}
            }
        }
        if any_short_lived {
            self.spill_cooldown_until = Some(Instant::now() + SPILL_DIAL_COOLDOWN);
        }
        reaped
    }

    fn evict_idle(&mut self, now: Instant, max_idle: Duration) -> SmallVec<[ReadyConn; 4]> {
        let mut evicted = SmallVec::new();
        for slot in &mut self.slots {
            if matches!(
                slot.state,
                SlotState::Ready {
                    load: SlotLoad {
                        in_flight_streams: 0,
                        ..
                    },
                    last_used,
                    ..
                } if now.saturating_duration_since(last_used) >= max_idle
            ) && let SlotState::Ready { conn, .. } =
                std::mem::replace(&mut slot.state, SlotState::Idle)
            {
                evicted.push(conn);
            }
        }
        evicted
    }

    fn mark_healthy(&mut self, idx: usize, generation: u64) {
        if let SlotState::Ready {
            generation: g,
            last_progress_at,
            suspect,
            ..
        } = &mut self.slots[idx].state
            && *g == generation
        {
            *last_progress_at = Instant::now();
            *suspect = false;
        }
    }

    fn on_fetch_timeout(&mut self, idx: usize, generation: u64) -> Option<ReadyConn> {
        let should_retire = match &mut self.slots[idx].state {
            SlotState::Ready {
                generation: g,
                suspect,
                ..
            } if *g == generation => {
                if *suspect {
                    true
                } else {
                    *suspect = true;
                    false
                }
            }
            _ => false,
        };
        if should_retire
            && let SlotState::Ready { conn, .. } =
                std::mem::replace(&mut self.slots[idx].state, SlotState::Idle)
        {
            Some(conn)
        } else {
            None
        }
    }

    fn on_probe_transport_failure(
        &mut self,
        probe_started_at: Instant,
    ) -> SmallVec<[ReadyConn; 4]> {
        let mut retired = SmallVec::new();
        for slot in &mut self.slots {
            let should_retire = match &mut slot.state {
                SlotState::Ready {
                    last_progress_at,
                    suspect,
                    ..
                } if *last_progress_at <= probe_started_at => {
                    if *suspect {
                        true
                    } else {
                        *suspect = true;
                        false
                    }
                }
                _ => false,
            };
            if should_retire
                && let SlotState::Ready { conn, .. } =
                    std::mem::replace(&mut slot.state, SlotState::Idle)
            {
                retired.push(conn);
            }
        }
        retired
    }
}

struct EndpointSlotGroup {
    target: EndpointTarget,
    state: Mutex<EndpointState>,
}

impl fmt::Debug for EndpointSlotGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EndpointSlotGroup")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}

impl EndpointSlotGroup {
    fn new(endpoint: Endpoint, pool_size: usize) -> Self {
        let target = EndpointTarget::from_endpoint(endpoint);
        let slots = (0..pool_size).map(|_| SlotEntry::new()).collect();
        Self {
            target,
            state: Mutex::new(EndpointState {
                slots,
                spill_cooldown_until: None,
            }),
        }
    }

    fn spawn_dial(
        group_weak: Weak<Self>,
        target: EndpointTarget,
        idx: usize,
        generation: u64,
        dial_ctx: Arc<DialContext>,
        tx: watch::Sender<Option<SharedDialOutcome>>,
    ) {
        tokio::spawn(async move {
            let mut guard = ConnectingGuard {
                group: group_weak.clone(),
                idx,
                generation,
                armed: true,
            };
            let dial_res = tokio::time::timeout(
                dial_ctx.connect_timeout,
                dial_h2_connection(&target, &dial_ctx.connector, &dial_ctx.h2_builder),
            )
            .await
            .unwrap_or_else(|_| {
                Err(TransportError::ConnectTimeout(
                    target.endpoint.clone(),
                    dial_ctx.connect_timeout,
                ))
            });

            match dial_res {
                Ok((sender, conn)) => {
                    if let Some(group) = group_weak.upgrade() {
                        let installed = group.state.lock().install_ready(
                            idx,
                            generation,
                            sender.clone(),
                            dial_ctx.metrics.clone(),
                        );
                        guard.disarm();
                        debug_assert!(installed, "only dial task may transition out of Connecting");
                        if installed {
                            let conn_group = Arc::downgrade(&group);
                            tokio::spawn(async move {
                                let close_err = conn.await.err();
                                if let Some(group) = conn_group.upgrade() {
                                    group.invalidate_slot(idx, generation, close_err.as_ref());
                                }
                            });
                            let _ = tx.send(Some(Ok(sender)));
                        } else {
                            let _ = tx.send(Some(Err(Arc::new(TransportError::DialAborted))));
                        }
                    } else {
                        guard.disarm();
                    }
                }
                Err(err) => {
                    dial_ctx.metrics.inc_dial_failure();
                    if let Some(group) = group_weak.upgrade() {
                        group.state.lock().fail_dial(idx, generation);
                    }
                    guard.disarm();
                    tracing::warn!(
                        endpoint = %target.endpoint,
                        priority = dial_ctx.priority.as_label(),
                        slot = idx,
                        spill_cooldown = ?SPILL_DIAL_COOLDOWN,
                        %err,
                        "cachey pool dial failed"
                    );
                    let _ = tx.send(Some(Err(Arc::new(err))));
                }
            }
        });
    }

    fn invalidate_slot(&self, idx: usize, generation: u64, close_err: Option<&hyper::Error>) {
        let old_sender = self.state.lock().invalidate_ready(idx, generation);
        if let Some(sender) = old_sender {
            drop(sender);
            if let Some(err) = close_err {
                tracing::debug!(
                    endpoint = %self.target.endpoint,
                    err = %fmt_hyper_error(err),
                    "cachey HTTP/2 connection closed"
                );
            }
        }
    }

    fn mark_slot_healthy(&self, idx: usize, generation: u64) {
        self.state.lock().mark_healthy(idx, generation);
    }

    fn on_slot_fetch_timeout(&self, idx: usize, generation: u64) {
        let retired = self.state.lock().on_fetch_timeout(idx, generation);
        drop(retired);
    }

    fn evict_idle(&self, now: Instant, max_idle: Duration) {
        let evicted = self.state.lock().evict_idle(now, max_idle);
        drop(evicted);
    }
}

struct DialContext {
    priority: Priority,
    connector: Connector,
    connect_timeout: Duration,
    h2_builder: hyper_h2::Builder<TokioExecutor>,
    metrics: PoolMetrics,
}

impl fmt::Debug for DialContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DialContext")
            .field("priority", &self.priority)
            .field("connect_timeout", &self.connect_timeout)
            .finish_non_exhaustive()
    }
}

/// Configuration for one per-endpoint pack-and-spill HTTP/2 connection pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    /// Maximum HTTP/2 connections maintained per endpoint.
    pub max_conns: usize,
    /// Soft in-flight stream threshold before spilling to an additional connection slot.
    pub spill_streams: usize,
    /// Soft in-flight expected response byte threshold before spilling to an additional slot.
    pub spill_bytes: usize,
    /// HTTP/2 per-stream flow-control window size in bytes.
    pub initial_stream_window_size: u32,
    /// HTTP/2 per-connection flow-control window size in bytes.
    pub initial_connection_window_size: u32,
}

impl PoolConfig {
    /// High-priority pool preset: packs light/moderate latency-sensitive traffic onto slot `0` and
    /// warms spillover slots once a slot reaches `8` streams or `1 MiB` in flight (up to `4`
    /// connections / `64 MiB` aggregate window).
    #[must_use]
    pub const fn high_priority() -> Self {
        Self {
            max_conns: 4,
            spill_streams: 8,
            spill_bytes: 1024 * 1024,
            initial_stream_window_size: 4 * 1024 * 1024,
            initial_connection_window_size: 16 * 1024 * 1024,
        }
    }

    /// Normal-priority pool preset: packs sequential and bulk reads onto 1 connection and spills
    /// once a slot reaches `4` streams or `8 MiB` in flight (up to `4` connections / `128 MiB`
    /// aggregate window).
    #[must_use]
    pub const fn normal() -> Self {
        Self {
            max_conns: 4,
            spill_streams: 4,
            spill_bytes: 8 * 1024 * 1024,
            initial_stream_window_size: 8 * 1024 * 1024,
            initial_connection_window_size: 32 * 1024 * 1024,
        }
    }

    pub(crate) fn validate(self) -> Result<(), &'static str> {
        const MAX_H2_WINDOW_SIZE: u32 = i32::MAX as u32;
        if self.max_conns == 0 {
            return Err("pool max_conns must be positive");
        }
        if self.spill_streams == 0 {
            return Err("pool spill_streams must be positive");
        }
        if self.spill_bytes == 0 {
            return Err("pool spill_bytes must be positive");
        }
        if self.initial_stream_window_size == 0
            || self.initial_stream_window_size > MAX_H2_WINDOW_SIZE
        {
            return Err("pool initial_stream_window_size must be in 1..=i32::MAX");
        }
        if self.initial_connection_window_size == 0
            || self.initial_connection_window_size > MAX_H2_WINDOW_SIZE
        {
            return Err("pool initial_connection_window_size must be in 1..=i32::MAX");
        }
        Ok(())
    }
}

/// Elastic pack-and-spill pool of `hyper::client::conn::http2` connections keyed by [`Endpoint`].
#[derive(Debug)]
pub(crate) struct ClientPool {
    config: PoolConfig,
    dial_ctx: Arc<DialContext>,
    metrics: PoolMetrics,
    endpoints: DashMap<Endpoint, Arc<EndpointSlotGroup>>,
    #[cfg(test)]
    same_endpoint_retries: AtomicUsize,
}

impl ClientPool {
    pub(crate) fn new(
        priority: Priority,
        config: PoolConfig,
        connector: Connector,
        connect_timeout: Duration,
    ) -> Self {
        debug_assert!(config.validate().is_ok());
        let metrics = PoolMetrics::new(priority);
        let dial_ctx = Arc::new(DialContext {
            priority,
            connector,
            connect_timeout,
            h2_builder: h2_builder(
                config.initial_stream_window_size,
                config.initial_connection_window_size,
            ),
            metrics: metrics.clone(),
        });
        Self {
            config,
            dial_ctx,
            metrics,
            endpoints: DashMap::new(),
            #[cfg(test)]
            same_endpoint_retries: AtomicUsize::new(0),
        }
    }

    fn endpoint_group(&self, endpoint: &Endpoint) -> Arc<EndpointSlotGroup> {
        if let Some(group) = self.endpoints.get(endpoint) {
            return Arc::clone(&group);
        }
        match self.endpoints.entry(endpoint.clone()) {
            dashmap::Entry::Occupied(entry) => Arc::clone(entry.get()),
            dashmap::Entry::Vacant(entry) => {
                let group = Arc::new(EndpointSlotGroup::new(
                    endpoint.clone(),
                    self.config.max_conns,
                ));
                entry.insert(Arc::clone(&group));
                group
            }
        }
    }

    fn overflow_rank(&self, slot: &SlotEntry, idx: usize) -> (bool, bool, u128, usize) {
        let suspect = matches!(slot.state, SlotState::Ready { suspect: true, .. });
        let load = slot.load();
        let at_stream_limit = load.in_flight_streams >= HTTP2_INITIAL_MAX_SEND_STREAMS;
        let spill_streams = self.config.spill_streams as u128;
        let spill_bytes = self.config.spill_bytes as u128;
        let pressure = (load.in_flight_streams as u128)
            .saturating_mul(spill_bytes)
            .saturating_add(load.in_flight_bytes.saturating_mul(spill_streams));
        (suspect, at_stream_limit, pressure, idx)
    }

    fn select_slot(
        &self,
        slots: &[SlotEntry],
        allow_spill_dial: bool,
        cooldown_active: bool,
    ) -> (usize, Option<usize>) {
        let spill_bytes = self.config.spill_bytes as u128;
        let has_headroom = |load: SlotLoad| {
            load.in_flight_streams < self.config.spill_streams && load.in_flight_bytes < spill_bytes
        };
        if let Some(idx) = slots.iter().position(|slot| {
            matches!(
                slot.state,
                SlotState::Ready {
                    suspect: false,
                    load,
                    ..
                } if has_headroom(load)
            )
        }) {
            return (idx, None);
        }
        if let Some(idx) = slots.iter().position(
            |slot| matches!(slot.state, SlotState::Ready { load, .. } if has_headroom(load)),
        ) {
            return (idx, None);
        }

        let any_dialing = slots
            .iter()
            .any(|slot| matches!(slot.state, SlotState::Connecting { .. }));

        if let Some((idx, _)) = slots
            .iter()
            .enumerate()
            .filter(|(_, slot)| matches!(slot.state, SlotState::Ready { .. }))
            .min_by_key(|&(idx, slot)| self.overflow_rank(slot, idx))
        {
            let bg_dial = if allow_spill_dial && !any_dialing && !cooldown_active {
                slots
                    .iter()
                    .position(|slot| matches!(slot.state, SlotState::Idle))
            } else {
                None
            };
            return (idx, bg_dial);
        }

        if let Some((idx, _)) = slots
            .iter()
            .enumerate()
            .filter(|(_, slot)| matches!(slot.state, SlotState::Connecting { .. }))
            .min_by_key(|&(idx, slot)| self.overflow_rank(slot, idx))
        {
            return (idx, None);
        }

        (0, None)
    }

    fn acquire_slot_locked(
        &self,
        group: &Arc<EndpointSlotGroup>,
        state: &mut EndpointState,
        bytes: usize,
        allow_spill_dial: bool,
    ) -> (usize, u64, CheckoutHandle, SmallVec<[ReadyConn; 4]>) {
        let reaped = state.reap_closed();
        let (idx, bg_dial_idx) = self.select_slot(
            &state.slots,
            allow_spill_dial,
            state.spill_cooldown_active(),
        );

        if let Some(dial_idx) = bg_dial_idx {
            let _ = state.start_dial(group, dial_idx, &self.dial_ctx, SlotLoad::default());
        }
        let (generation, handle) = match &mut state.slots[idx].state {
            SlotState::Ready {
                generation,
                load,
                conn,
                ..
            } => {
                load.add(bytes);
                (*generation, CheckoutHandle::Ready(conn.sender.clone()))
            }
            SlotState::Connecting {
                generation,
                load,
                rx,
            } => {
                load.add(bytes);
                (*generation, CheckoutHandle::Dialing(rx.clone()))
            }
            SlotState::Idle => {
                let (generation, rx) = state.start_dial(
                    group,
                    idx,
                    &self.dial_ctx,
                    SlotLoad {
                        in_flight_streams: 1,
                        in_flight_bytes: bytes as u128,
                    },
                );
                (generation, CheckoutHandle::Dialing(rx))
            }
        };
        (idx, generation, handle, reaped)
    }

    fn checkout_slot(
        &self,
        endpoint: &Endpoint,
        bytes: usize,
        allow_spill_dial: bool,
    ) -> (SlotLease, CheckoutHandle) {
        let group = self.endpoint_group(endpoint);
        let (idx, generation, handle, reaped) = {
            let mut state = group.state.lock();
            self.acquire_slot_locked(&group, &mut state, bytes, allow_spill_dial)
        };
        drop(reaped);
        (
            SlotLease {
                group,
                idx,
                generation,
                bytes,
            },
            handle,
        )
    }

    fn reselect_for_retry(&self, lease: &mut SlotLease) -> CheckoutHandle {
        let (handle, reaped) = {
            let mut state = lease.group.state.lock();
            state.slots[lease.idx].release_lease(lease.generation, lease.bytes);
            let (new_idx, new_generation, handle, reaped) =
                self.acquire_slot_locked(&lease.group, &mut state, lease.bytes, false);
            lease.idx = new_idx;
            lease.generation = new_generation;
            (handle, reaped)
        };
        drop(reaped);
        handle
    }

    async fn send_on_slot(
        &self,
        lease: &mut SlotLease,
        initial: CheckoutHandle,
        sent_on_conn: &mut bool,
        build_req: impl Fn(&Authority, Scheme) -> http::Request<EmptyBody>,
    ) -> Result<http::Response<hyper::body::Incoming>, TransportError> {
        let scheme = self.dial_ctx.connector.scheme();
        let mut req = build_req(&lease.group.target.authority, scheme.clone());
        let mut next_handle = Some(initial);
        let max_retries = self.config.max_conns;
        for attempt in 0..=max_retries {
            *sent_on_conn = false;
            let handle = match next_handle.take() {
                Some(handle) => handle,
                None => self.reselect_for_retry(lease),
            };
            let (mut sender, reused) = match handle {
                CheckoutHandle::Ready(sender) => (sender, true),
                CheckoutHandle::Dialing(rx) => (await_shared_dial(rx).await?, false),
            };
            *sent_on_conn = true;
            match sender.try_send_request(req).await {
                Ok(resp) => {
                    lease.group.mark_slot_healthy(lease.idx, lease.generation);
                    return Ok(resp);
                }
                Err(mut try_err) => {
                    let retryable = try_err.message().is_some()
                        || is_retryable_h2_error(try_err.error(), reused);
                    if retryable || sender.is_closed() || !is_per_stream_reset(try_err.error()) {
                        lease.group.invalidate_slot(
                            lease.idx,
                            lease.generation,
                            Some(try_err.error()),
                        );
                    }
                    if retryable && attempt < max_retries && (reused || attempt == 0) {
                        self.metrics.inc_same_endpoint_retry();
                        #[cfg(test)]
                        self.same_endpoint_retries.fetch_add(1, Ordering::Relaxed);
                        req = match try_err.take_message() {
                            Some(req) => req,
                            None => build_req(&lease.group.target.authority, scheme.clone()),
                        };
                        continue;
                    }
                    return Err(TransportError::Hyper(try_err.into_error()));
                }
            }
        }
        unreachable!("loop returns within max_retries + 1 attempts")
    }

    /// Executes one idempotent `GET` request and response handler under a single attempt deadline
    /// while keeping the slot's load lease active across both header wait and body drain.
    ///
    /// Retries on the same endpoint up to `max_conns` times on pre-send close, stale reused-socket
    /// I/O close, or `GOAWAY(NO_ERROR)` / `RST_STREAM(REFUSED_STREAM)` so multi-connection drains
    /// recover transparently onto a fresh dial. Passes the attempt deadline into `handle_resp` so
    /// conclusive status codes (e.g. `400`/`422`) are preserved even if their diagnostic body
    /// stalls near expiry.
    pub(crate) async fn execute<T, E, Fut>(
        &self,
        endpoint: &Endpoint,
        expected_bytes: usize,
        mode: RequestMode,
        timeout: Duration,
        build_req: impl Fn(&Authority, Scheme) -> http::Request<EmptyBody>,
        handle_resp: impl FnOnce(http::Response<hyper::body::Incoming>, Option<Instant>) -> Fut,
    ) -> Result<Result<T, E>, TransportError>
    where
        E: ResponseError,
        Fut: Future<Output = Result<T, E>>,
    {
        let deadline = Instant::now().checked_add(timeout);
        let (mut lease, initial) =
            self.checkout_slot(endpoint, expected_bytes, mode == RequestMode::Fetch);
        let mut sent_on_conn = false;
        let resp = if let Ok(res) = with_deadline(
            deadline,
            self.send_on_slot(&mut lease, initial, &mut sent_on_conn, build_req),
        )
        .await
        {
            res?
        } else {
            if sent_on_conn {
                match mode {
                    RequestMode::Probe => {
                        lease
                            .group
                            .invalidate_slot(lease.idx, lease.generation, None);
                    }
                    RequestMode::Fetch => {
                        lease
                            .group
                            .on_slot_fetch_timeout(lease.idx, lease.generation);
                    }
                }
            }
            return Err(TransportError::RequestTimeout(timeout));
        };
        let outcome = handle_resp(resp, deadline).await;
        match &outcome {
            Ok(_) => {
                lease.group.mark_slot_healthy(lease.idx, lease.generation);
            }
            Err(err) => {
                if let Some(transport_err) = err.transport_error() {
                    match transport_err {
                        TransportError::RequestTimeout(_) => match mode {
                            RequestMode::Probe => {
                                lease
                                    .group
                                    .invalidate_slot(lease.idx, lease.generation, None);
                            }
                            RequestMode::Fetch => {
                                lease
                                    .group
                                    .on_slot_fetch_timeout(lease.idx, lease.generation);
                            }
                        },
                        TransportError::Hyper(hyper_err) if !is_per_stream_reset(hyper_err) => {
                            lease.group.invalidate_slot(
                                lease.idx,
                                lease.generation,
                                Some(hyper_err),
                            );
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(outcome)
    }

    pub(crate) fn retain_endpoints(&self, endpoints: &Endpoints) {
        self.endpoints
            .retain(|endpoint, _group| endpoints.contains(endpoint));
    }

    pub(crate) fn clear(&self) {
        let mut keys: SmallVec<[Endpoint; 4]> = self
            .endpoints
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        keys.sort_unstable();
        for key in keys {
            self.endpoints.remove(&key);
        }
        self.endpoints.clear();
    }

    pub(crate) fn evict_idle(&self, endpoints: &Endpoints, max_idle: Duration) {
        let now = Instant::now();
        for endpoint in endpoints.iter() {
            if let Some(group) = self.endpoints.get(endpoint) {
                group.evict_idle(now, max_idle);
            }
        }
    }

    pub(crate) fn on_probe_transport_failure(
        &self,
        endpoint: &Endpoint,
        probe_started_at: Instant,
    ) {
        let Some(group) = self.endpoints.get(endpoint) else {
            return;
        };
        let retired = group
            .state
            .lock()
            .on_probe_transport_failure(probe_started_at);
        drop(retired);
    }

    #[cfg(test)]
    pub(crate) fn ready_slot_count(&self, endpoint: &Endpoint) -> usize {
        self.endpoints.get(endpoint).map_or(0, |group| {
            group
                .state
                .lock()
                .slots
                .iter()
                .filter(|s| matches!(s.state, SlotState::Ready { .. }))
                .count()
        })
    }

    #[cfg(test)]
    pub(crate) fn in_flight_streams(&self, endpoint: &Endpoint) -> usize {
        self.endpoints.get(endpoint).map_or(0, |group| {
            group
                .state
                .lock()
                .slots
                .iter()
                .map(|s| s.load().in_flight_streams)
                .sum()
        })
    }

    #[cfg(test)]
    pub(crate) fn same_endpoint_retries(&self) -> usize {
        self.same_endpoint_retries.load(Ordering::Relaxed)
    }
}

pub(crate) async fn with_deadline<F: Future>(
    deadline: Option<Instant>,
    fut: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, fut).await,
        None => Ok(fut.await),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use cachey_common::Priority;
    use http::{
        Method, Request, StatusCode, Version,
        uri::{Authority, PathAndQuery, Scheme},
    };
    use hyper::{server::conn::http2 as server_h2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{
        net::TcpListener,
        sync::{Notify, watch},
        time::advance,
    };

    use super::{
        CheckoutHandle, ClientPool, EndpointSlotGroup, PoolConfig, RequestMode,
        SPILL_DIAL_COOLDOWN, SlotLease, SlotLoad, SlotState, await_shared_dial,
    };
    use crate::{
        TransportError, build_uri,
        endpoints::{Endpoint, Endpoints},
        test_util::{full_resp, spawn_h2, test_tls_acceptor},
        transport::{EmptyBody, StreamDialer, TlsMode, build_connector},
    };

    fn test_pool(config: PoolConfig) -> Arc<ClientPool> {
        let connector = build_connector(TlsMode::InsecureSelfSigned, StreamDialer::Tcp).unwrap();
        Arc::new(ClientPool::new(
            Priority::High,
            config,
            connector,
            Duration::from_secs(2),
        ))
    }

    fn get_path(authority: &Authority, scheme: Scheme, path: &'static str) -> Request<EmptyBody> {
        let mut req = Request::new(EmptyBody);
        *req.method_mut() = Method::GET;
        *req.version_mut() = Version::HTTP_2;
        *req.uri_mut() = build_uri(scheme, authority, PathAndQuery::from_static(path));
        req
    }

    async fn ping(pool: &ClientPool, endpoint: &Endpoint, mode: RequestMode, path: &'static str) {
        let status = pool
            .execute(
                endpoint,
                16,
                mode,
                Duration::from_secs(2),
                |auth, scheme| get_path(auth, scheme, path),
                |resp, _| async move { Ok::<_, ()>(resp.status()) },
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn cold_start_coalesces_concurrent_dials_into_one_connection() {
        let srv = spawn_h2(|_| async { full_resp(StatusCode::OK, "ok") }).await;
        let pool = test_pool(PoolConfig {
            spill_streams: 16,
            ..PoolConfig::high_priority()
        });
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let (pool, ep) = (Arc::clone(&pool), srv.endpoint.clone());
                tokio::spawn(async move { ping(&pool, &ep, RequestMode::Fetch, "/ping").await })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(
            (
                srv.accepted.load(Ordering::SeqCst),
                pool.ready_slot_count(&srv.endpoint)
            ),
            (1, 1)
        );
    }

    #[tokio::test]
    async fn pack_and_spill_warms_extra_slot_for_fetch_only_not_probe() {
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let srv = spawn_h2({
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            move |req| {
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                async move {
                    if req.uri().path() == "/hold" {
                        entered.notify_one();
                        release.notified().await;
                    }
                    full_resp(StatusCode::OK, "")
                }
            }
        })
        .await;
        let pool = test_pool(PoolConfig {
            max_conns: 3,
            spill_streams: 1,
            spill_bytes: 1024,
            ..PoolConfig::high_priority()
        });

        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/ping").await;
        assert_eq!(srv.accepted.load(Ordering::SeqCst), 1);

        let held = tokio::spawn({
            let (pool, ep) = (Arc::clone(&pool), srv.endpoint.clone());
            async move { ping(&pool, &ep, RequestMode::Fetch, "/hold").await }
        });
        entered.notified().await;

        ping(&pool, &srv.endpoint, RequestMode::Probe, "/ping").await;
        assert_eq!(srv.accepted.load(Ordering::SeqCst), 1);

        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/ping").await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool.ready_slot_count(&srv.endpoint) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("spill slot should become ready");
        assert_eq!(srv.accepted.load(Ordering::SeqCst), 2);

        release.notify_one();
        held.await.unwrap();
    }

    #[tokio::test]
    async fn same_endpoint_retries_transparently_on_stale_connection_drop() {
        let (acceptor, _) = test_tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn({
            let accepted = Arc::clone(&accepted);
            async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let _ = tcp.set_nodelay(true);
                    let conn_num = accepted.fetch_add(1, Ordering::SeqCst);
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        let drop_conn = Arc::new(Notify::new());
                        let svc = service_fn({
                            let drop_conn = Arc::clone(&drop_conn);
                            move |req: Request<hyper::body::Incoming>| {
                                let drop_conn = Arc::clone(&drop_conn);
                                async move {
                                    if conn_num == 0 && req.uri().path() == "/drop-once" {
                                        drop_conn.notify_one();
                                        std::future::pending::<()>().await;
                                    }
                                    Ok::<_, Infallible>(full_resp(StatusCode::OK, "ok"))
                                }
                            }
                        });
                        let conn = server_h2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(tls), svc);
                        tokio::select! {
                            _ = conn => {}
                            () = drop_conn.notified() => {}
                        }
                    });
                }
            }
        }));

        let pool = test_pool(PoolConfig::high_priority());
        ping(&pool, &endpoint, RequestMode::Fetch, "/ping").await;
        assert_eq!(accepted.load(Ordering::SeqCst), 1);

        // Slot 0 is healthy when checked out; conn 0 drops mid-flight on /drop-once, forcing
        // send_on_slot's same-endpoint retry path onto a fresh connection.
        ping(&pool, &endpoint, RequestMode::Fetch, "/drop-once").await;
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        assert_eq!(pool.same_endpoint_retries(), 1);
    }

    #[tokio::test]
    async fn graceful_goaway_drains_inflight_stream_and_routes_new_request_to_fresh_conn() {
        let (acceptor, _) = test_tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let (entered, release, trigger_goaway) = (
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        );
        let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn({
            let (accepted, entered, release, trigger_goaway) = (
                Arc::clone(&accepted),
                Arc::clone(&entered),
                Arc::clone(&release),
                Arc::clone(&trigger_goaway),
            );
            async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let _ = tcp.set_nodelay(true);
                    let conn_num = accepted.fetch_add(1, Ordering::SeqCst);
                    let (acceptor, entered, release, trigger_goaway) = (
                        acceptor.clone(),
                        Arc::clone(&entered),
                        Arc::clone(&release),
                        Arc::clone(&trigger_goaway),
                    );
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                            async move {
                                if req.uri().path() == "/hold" {
                                    entered.notify_one();
                                    release.notified().await;
                                }
                                Ok::<_, Infallible>(full_resp(StatusCode::OK, "ok"))
                            }
                        });
                        let conn = server_h2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(tls), svc);
                        tokio::pin!(conn);
                        if conn_num == 0 {
                            tokio::select! {
                                _ = &mut conn => return,
                                () = trigger_goaway.notified() => {
                                    conn.as_mut().graceful_shutdown();
                                }
                            }
                        }
                        let _ = conn.await;
                    });
                }
            }
        }));

        let pool = test_pool(PoolConfig {
            max_conns: 2,
            spill_streams: 1,
            spill_bytes: 1024,
            ..PoolConfig::high_priority()
        });
        let held = tokio::spawn({
            let (pool, ep) = (Arc::clone(&pool), endpoint.clone());
            async move { ping(&pool, &ep, RequestMode::Fetch, "/hold").await }
        });
        entered.notified().await;
        assert_eq!(accepted.load(Ordering::SeqCst), 1);

        // Initiate graceful GOAWAY on conn 0 while /hold is still open; probe until the GOAWAY
        // propagates and routes onto a fresh connection while /hold finishes cleanly on conn 0.
        trigger_goaway.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while accepted.load(Ordering::SeqCst) < 2 {
                ping(&pool, &endpoint, RequestMode::Probe, "/probe-goaway").await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("graceful GOAWAY should route subsequent requests to a fresh connection");
        assert_eq!(pool.in_flight_streams(&endpoint), 0);

        // Replacement slot must not inherit /hold's retired lease or trigger a premature spill.
        ping(&pool, &endpoint, RequestMode::Fetch, "/after-goaway").await;
        assert_eq!(
            (
                accepted.load(Ordering::SeqCst),
                pool.ready_slot_count(&endpoint)
            ),
            (2, 1)
        );
        release.notify_one();
        held.await.unwrap();
        assert_eq!(pool.in_flight_streams(&endpoint), 0);
    }

    #[tokio::test]
    async fn retries_across_multiple_draining_connections() {
        let (acceptor, _) = test_tls_acceptor();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let _server = tokio_util::task::AbortOnDropHandle::new(tokio::spawn({
            let (accepted, entered, release) = (
                Arc::clone(&accepted),
                Arc::clone(&entered),
                Arc::clone(&release),
            );
            async move {
                while let Ok((tcp, _)) = listener.accept().await {
                    let _ = tcp.set_nodelay(true);
                    let conn_num = accepted.fetch_add(1, Ordering::SeqCst);
                    let (acceptor, entered, release) =
                        (acceptor.clone(), Arc::clone(&entered), Arc::clone(&release));
                    tokio::spawn(async move {
                        let Ok(tls) = acceptor.accept(tcp).await else {
                            return;
                        };
                        let drop_conn = Arc::new(Notify::new());
                        let svc = service_fn({
                            let (entered, release, drop_conn) = (
                                Arc::clone(&entered),
                                Arc::clone(&release),
                                Arc::clone(&drop_conn),
                            );
                            move |req: Request<hyper::body::Incoming>| {
                                let (entered, release, drop_conn) = (
                                    Arc::clone(&entered),
                                    Arc::clone(&release),
                                    Arc::clone(&drop_conn),
                                );
                                async move {
                                    if req.uri().path() == "/hold" {
                                        entered.notify_one();
                                        release.notified().await;
                                    } else if conn_num < 2 && req.uri().path() == "/drain" {
                                        drop_conn.notify_one();
                                        std::future::pending::<()>().await;
                                    }
                                    Ok::<_, Infallible>(full_resp(StatusCode::OK, "ok"))
                                }
                            }
                        });
                        let conn = server_h2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(tls), svc);
                        tokio::select! {
                            _ = conn => {}
                            () = drop_conn.notified() => {}
                        }
                    });
                }
            }
        }));

        let pool = test_pool(PoolConfig {
            max_conns: 2,
            spill_streams: 1,
            spill_bytes: 1024,
            ..PoolConfig::high_priority()
        });
        let held = tokio::spawn({
            let (pool, ep) = (Arc::clone(&pool), endpoint.clone());
            async move { ping(&pool, &ep, RequestMode::Fetch, "/hold").await }
        });
        entered.notified().await;
        ping(&pool, &endpoint, RequestMode::Fetch, "/warm").await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while pool.ready_slot_count(&endpoint) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        release.notify_one();
        held.await.unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 2);

        ping(&pool, &endpoint, RequestMode::Fetch, "/drain").await;
        assert_eq!(accepted.load(Ordering::SeqCst), 3);
        assert_eq!(pool.same_endpoint_retries(), 2);
    }

    #[tokio::test]
    async fn abandoned_dial_during_runtime_shutdown_does_not_deadlock_or_poison_slot() {
        let pool = test_pool(PoolConfig::high_priority());
        let srv = spawn_h2(|_| async { full_resp(StatusCode::OK, "ok") }).await;
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (pool_clone, ep_clone) = (Arc::clone(&pool), srv.endpoint.clone());
        std::thread::spawn(move || {
            let dead_rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let dead_handle = dead_rt.handle().clone();
            drop(dead_rt);
            let res = dead_handle.block_on(pool_clone.execute(
                &ep_clone,
                16,
                RequestMode::Fetch,
                Duration::MAX,
                |auth, scheme| get_path(auth, scheme, "/abandoned"),
                |resp, _| async move { Ok::<_, ()>(resp.status()) },
            ));
            let _ = done_tx.send(res);
        });
        let err = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dial on shut-down runtime must not deadlock")
            .unwrap_err();
        assert!(matches!(err, TransportError::DialAborted), "{err:?}");

        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/recover").await;
        assert_eq!(srv.accepted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn evict_idle_retain_endpoints_and_spill_cooldown_behave_deterministically() {
        let srv = spawn_h2(|_| async { full_resp(StatusCode::OK, "") }).await;
        let pool = test_pool(PoolConfig::high_priority());
        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/ping").await;
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 1);

        let endpoints = Endpoints::new([srv.endpoint.clone()]);
        tokio::time::pause();
        advance(Duration::from_secs(3)).await;
        pool.evict_idle(&endpoints, Duration::from_secs(5));
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 1);

        advance(Duration::from_secs(3)).await;
        pool.evict_idle(&endpoints, Duration::from_secs(5));
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 0);

        let group = pool.endpoint_group(&srv.endpoint);
        group.state.lock().fail_dial(0, 0);
        assert!(group.state.lock().spill_cooldown_active());
        advance(SPILL_DIAL_COOLDOWN + Duration::from_millis(1)).await;
        assert!(!group.state.lock().spill_cooldown_active());

        pool.retain_endpoints(&Endpoints::default());
        assert!(!pool.endpoints.contains_key(&srv.endpoint));
    }

    fn slot_load(group: &EndpointSlotGroup, idx: usize) -> (usize, u128) {
        let load = group.state.lock().slots[idx].load();
        (load.in_flight_streams, load.in_flight_bytes)
    }

    #[tokio::test]
    async fn retiring_ready_slot_isolates_replacement_load_and_last_used() {
        let srv = spawn_h2(|_| async { full_resp(StatusCode::OK, "ok") }).await;
        let pool = test_pool(PoolConfig {
            max_conns: 2,
            spill_streams: 2,
            spill_bytes: 1024,
            ..PoolConfig::high_priority()
        });
        let group = pool.endpoint_group(&srv.endpoint);
        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/warm").await;

        let (stale_a, h_a) = pool.checkout_slot(&srv.endpoint, 2048, false);
        let (stale_b, h_b) = pool.checkout_slot(&srv.endpoint, 2048, false);
        let (mut retried, h_r) = pool.checkout_slot(&srv.endpoint, 64, false);
        drop((h_a, h_b, h_r));
        assert_eq!(
            (stale_a.generation, stale_b.generation, retried.generation),
            (1, 1, 1)
        );

        let retired = group.state.lock().invalidate_ready(0, 1);
        assert!(retired.is_some());
        drop(retired);
        assert_eq!(slot_load(&group, 0), (0, 0));

        let CheckoutHandle::Dialing(rx) = pool.reselect_for_retry(&mut retried) else {
            panic!("expected reselect_for_retry to dial generation 2");
        };
        assert_eq!((retried.idx, retried.generation), (0, 2));
        assert_eq!(slot_load(&group, 0), (1, 64));
        let _sender = await_shared_dial(rx).await.unwrap();
        assert_eq!(slot_load(&group, 0), (1, 64));
        assert!(!group.state.lock().spill_cooldown_active());

        let (fresh, h_fresh) = pool.checkout_slot(&srv.endpoint, 64, true);
        drop(h_fresh);
        assert_eq!((fresh.idx, fresh.generation), (0, 2));
        assert_eq!(slot_load(&group, 0), (2, 128));
        assert!(matches!(group.state.lock().slots[1].state, SlotState::Idle));
        assert_eq!(srv.accepted.load(Ordering::SeqCst), 2);

        drop(stale_a);
        assert_eq!(slot_load(&group, 0), (2, 128));

        drop((retried, fresh));
        let SlotState::Ready {
            generation: 2,
            load:
                SlotLoad {
                    in_flight_streams: 0,
                    in_flight_bytes: 0,
                },
            last_used: last_used_before,
            ..
        } = group.state.lock().slots[0].state
        else {
            panic!("expected slot 0 to be idle Ready at generation 2");
        };

        tokio::time::pause();
        advance(Duration::from_secs(4)).await;
        drop(stale_b);
        assert!(matches!(
            group.state.lock().slots[0].state,
            SlotState::Ready {
                generation: 2,
                load: SlotLoad {
                    in_flight_streams: 0,
                    in_flight_bytes: 0,
                },
                last_used,
                ..
            } if last_used == last_used_before
        ));

        advance(Duration::from_secs(1)).await;
        pool.evict_idle(
            &Endpoints::new([srv.endpoint.clone()]),
            Duration::from_secs(5),
        );
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 0);
    }

    #[tokio::test]
    async fn connecting_slot_failure_and_reap_reset_load_for_next_generation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
        let _stall = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((tcp, _)) = listener.accept().await {
                held.push(tcp);
            }
        }));

        let pool = test_pool(PoolConfig {
            max_conns: 2,
            spill_streams: 2,
            spill_bytes: 1024,
            ..PoolConfig::high_priority()
        });
        let group = pool.endpoint_group(&endpoint);

        let (stale_1, _h1) = pool.checkout_slot(&endpoint, 2048, true);
        let (stale_2, _h2) = pool.checkout_slot(&endpoint, 1024, true);
        let (cancelled, _h3) = pool.checkout_slot(&endpoint, 512, true);
        assert_eq!((stale_1.generation, stale_2.generation), (1, 1));
        assert_eq!(slot_load(&group, 0), (3, 3584));

        drop(cancelled);
        assert_eq!(slot_load(&group, 0), (2, 3072));

        group.state.lock().fail_dial(0, 1);
        assert_eq!(slot_load(&group, 0), (0, 0));

        let (gen2, _h4) = pool.checkout_slot(&endpoint, 64, true);
        assert_eq!(gen2.generation, 2);
        drop((stale_1, stale_2));
        assert_eq!(slot_load(&group, 0), (1, 64));

        group.state.lock().clear_connecting(0, 2);
        drop(gen2);
        assert_eq!(slot_load(&group, 0), (0, 0));

        // Abandoned Connecting (dial sender dropped) resets load on reap_closed.
        let stale_abandoned = {
            let mut state = group.state.lock();
            let slot = &mut state.slots[0];
            slot.next_generation += 1;
            let generation = slot.next_generation;
            let (tx, rx) = watch::channel(None);
            drop(tx);
            slot.state = SlotState::Connecting {
                generation,
                load: SlotLoad {
                    in_flight_streams: 1,
                    in_flight_bytes: 4096,
                },
                rx,
            };
            SlotLease {
                group: Arc::clone(&group),
                idx: 0,
                generation,
                bytes: 4096,
            }
        };
        assert!(group.state.lock().reap_closed().is_empty());
        assert_eq!(slot_load(&group, 0), (0, 0));

        let (gen4, _h5) = pool.checkout_slot(&endpoint, 128, true);
        assert_eq!(gen4.generation, 4);
        drop(stale_abandoned);
        assert_eq!(slot_load(&group, 0), (1, 128));
        drop(gen4);
        assert_eq!(slot_load(&group, 0), (0, 0));
    }
}
