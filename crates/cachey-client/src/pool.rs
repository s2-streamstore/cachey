#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    fmt,
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};

use dashmap::DashMap;
use http::uri::Authority;
use hyper::client::conn::http2 as hyper_h2;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use smallvec::SmallVec;
use tokio::{sync::watch, time::Instant};
use tokio_rustls::TlsConnector;

use crate::{
    endpoints::{Endpoint, Endpoints},
    metrics::PoolMetrics,
    transport::{
        EmptyBody, EndpointTarget, H2Sender, HTTP2_INITIAL_MAX_SEND_STREAMS, TransportError,
        dial_h2_connection, fmt_hyper_error, h2_builder, is_per_stream_reset,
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

type SharedDialOutcome = Result<(u64, H2Sender), Arc<TransportError>>;

enum SlotState {
    Idle,
    Connecting {
        generation: u64,
        rx: watch::Receiver<Option<SharedDialOutcome>>,
    },
    Ready {
        generation: u64,
        opened_at: Instant,
        sender: H2Sender,
    },
}

struct SlotEntry {
    next_generation: u64,
    in_flight_streams: usize,
    in_flight_bytes: u128,
    last_used: Instant,
    state: SlotState,
}

impl SlotEntry {
    fn new() -> Self {
        Self {
            next_generation: 0,
            in_flight_streams: 0,
            in_flight_bytes: 0,
            last_used: Instant::now(),
            state: SlotState::Idle,
        }
    }

    fn add_lease(&mut self, bytes: usize) {
        self.in_flight_streams += 1;
        self.in_flight_bytes = self.in_flight_bytes.saturating_add(bytes as u128);
    }

    fn release_lease(&mut self, bytes: usize) {
        self.in_flight_streams -= 1;
        self.in_flight_bytes = self.in_flight_bytes.saturating_sub(bytes as u128);
        self.last_used = Instant::now();
    }
}

/// Resets `SlotState::Connecting` back to `Idle` if a dial task unwinds or is cancelled.
struct ConnectingGuard {
    group: Weak<EndpointSlotGroup>,
    idx: usize,
    generation: u64,
    armed: bool,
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
) -> Result<(u64, H2Sender), TransportError> {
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
    Ready { generation: u64, sender: H2Sender },
    Dialing(watch::Receiver<Option<SharedDialOutcome>>),
}

/// Holds a checked-out `(Endpoint, slot)` and releases its in-flight stream and byte counts
/// on drop so cancelled or aborted requests never leak load accounting.
struct SlotLease {
    group: Arc<EndpointSlotGroup>,
    idx: usize,
    bytes: usize,
}

impl Drop for SlotLease {
    fn drop(&mut self) {
        self.group.state.lock().slots[self.idx].release_lease(self.bytes);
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
    ) -> watch::Receiver<Option<SharedDialOutcome>> {
        dial_ctx.metrics.inc_dial();
        let slot = &mut self.slots[idx];
        slot.next_generation += 1;
        let generation = slot.next_generation;
        let (tx, rx) = watch::channel(None);
        slot.state = SlotState::Connecting {
            generation,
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
        rx
    }

    fn install_ready(&mut self, idx: usize, generation: u64, sender: H2Sender) -> bool {
        let slot = &mut self.slots[idx];
        if matches!(slot.state, SlotState::Connecting { generation: g, .. } if g == generation) {
            let now = Instant::now();
            slot.last_used = now;
            slot.state = SlotState::Ready {
                generation,
                opened_at: now,
                sender,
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

    fn invalidate_ready(&mut self, idx: usize, generation: u64) -> Option<H2Sender> {
        let slot = &mut self.slots[idx];
        if matches!(slot.state, SlotState::Ready { generation: g, .. } if g == generation)
            && let SlotState::Ready {
                opened_at, sender, ..
            } = std::mem::replace(&mut slot.state, SlotState::Idle)
        {
            self.note_short_lived_close(opened_at);
            Some(sender)
        } else {
            None
        }
    }

    fn reap_closed(&mut self) -> SmallVec<[H2Sender; 4]> {
        let mut reaped = SmallVec::new();
        let mut any_short_lived = false;
        for slot in &mut self.slots {
            if matches!(&slot.state, SlotState::Ready { sender, .. } if sender.is_closed())
                && let SlotState::Ready {
                    opened_at, sender, ..
                } = std::mem::replace(&mut slot.state, SlotState::Idle)
            {
                if opened_at.elapsed() < SPILL_DIAL_COOLDOWN {
                    any_short_lived = true;
                }
                reaped.push(sender);
            }
        }
        if any_short_lived {
            self.spill_cooldown_until = Some(Instant::now() + SPILL_DIAL_COOLDOWN);
        }
        reaped
    }

    fn evict_idle(&mut self, now: Instant, max_idle: Duration) -> (SmallVec<[H2Sender; 4]>, usize) {
        let mut evicted = SmallVec::new();
        let mut ready = 0usize;
        for slot in &mut self.slots {
            if !matches!(slot.state, SlotState::Ready { .. }) {
                continue;
            }
            if slot.in_flight_streams == 0
                && now.saturating_duration_since(slot.last_used) >= max_idle
            {
                if let SlotState::Ready { sender, .. } =
                    std::mem::replace(&mut slot.state, SlotState::Idle)
                {
                    evicted.push(sender);
                }
            } else {
                ready += 1;
            }
        }
        (evicted, ready)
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
                dial_h2_connection(&target, &dial_ctx.tls, &dial_ctx.h2_builder),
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
                        let installed =
                            group
                                .state
                                .lock()
                                .install_ready(idx, generation, sender.clone());
                        guard.armed = false;
                        debug_assert!(installed, "only dial task may transition out of Connecting");
                        if installed {
                            let conn_group = Arc::downgrade(&group);
                            tokio::spawn(async move {
                                let close_err = conn.await.err();
                                if let Some(group) = conn_group.upgrade() {
                                    group.invalidate_slot(idx, generation, close_err.as_ref());
                                }
                            });
                            let _ = tx.send(Some(Ok((generation, sender))));
                        } else {
                            let _ = tx.send(Some(Err(Arc::new(TransportError::DialAborted))));
                        }
                    } else {
                        guard.armed = false;
                    }
                }
                Err(err) => {
                    dial_ctx.metrics.inc_dial_failure();
                    if let Some(group) = group_weak.upgrade() {
                        group.state.lock().fail_dial(idx, generation);
                    }
                    guard.armed = false;
                    tracing::warn!(
                        endpoint = %target.endpoint,
                        pool = dial_ctx.pool_name,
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

    fn evict_idle(&self, now: Instant, max_idle: Duration) -> usize {
        let (evicted, ready) = self.state.lock().evict_idle(now, max_idle);
        drop(evicted);
        ready
    }
}

struct DialContext {
    pool_name: &'static str,
    tls: TlsConnector,
    connect_timeout: Duration,
    h2_builder: hyper_h2::Builder<TokioExecutor>,
    metrics: PoolMetrics,
}

impl fmt::Debug for DialContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DialContext")
            .field("pool_name", &self.pool_name)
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
    /// Low-latency pool preset: packs light/moderate traffic onto slot `0` and warms spillover
    /// slots once a slot reaches `8` streams or `1 MiB` in flight (up to `4` connections / `64 MiB`
    /// aggregate window).
    #[must_use]
    pub const fn low_latency() -> Self {
        Self {
            max_conns: 4,
            spill_streams: 8,
            spill_bytes: 1024 * 1024,
            initial_stream_window_size: 4 * 1024 * 1024,
            initial_connection_window_size: 16 * 1024 * 1024,
        }
    }

    /// Bulk / standard-latency pool preset: packs sequential reads onto 1 connection and spills
    /// once a slot reaches `4` streams or `8 MiB` in flight (up to `4` connections / `128 MiB`
    /// aggregate window).
    #[must_use]
    pub const fn bulk() -> Self {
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
        pool_name: &'static str,
        config: PoolConfig,
        tls: TlsConnector,
        connect_timeout: Duration,
    ) -> Self {
        debug_assert!(config.validate().is_ok());
        let metrics = PoolMetrics::new(pool_name);
        let dial_ctx = Arc::new(DialContext {
            pool_name,
            tls,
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

    fn overflow_rank(&self, slot: &SlotEntry, idx: usize) -> (bool, u128, usize) {
        let at_stream_limit = slot.in_flight_streams >= HTTP2_INITIAL_MAX_SEND_STREAMS;
        let spill_streams = self.config.spill_streams as u128;
        let spill_bytes = self.config.spill_bytes as u128;
        let pressure = (slot.in_flight_streams as u128)
            .saturating_mul(spill_bytes)
            .saturating_add(slot.in_flight_bytes.saturating_mul(spill_streams));
        (at_stream_limit, pressure, idx)
    }

    fn select_slot(
        &self,
        slots: &[SlotEntry],
        allow_spill_dial: bool,
        cooldown_active: bool,
    ) -> (usize, Option<usize>) {
        let spill_bytes = self.config.spill_bytes as u128;
        if let Some(idx) = slots.iter().position(|slot| {
            matches!(slot.state, SlotState::Ready { .. })
                && slot.in_flight_streams < self.config.spill_streams
                && slot.in_flight_bytes < spill_bytes
        }) {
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
        allow_spill_dial: bool,
    ) -> (usize, CheckoutHandle, SmallVec<[H2Sender; 4]>) {
        let reaped = state.reap_closed();
        let (idx, bg_dial_idx) = self.select_slot(
            &state.slots,
            allow_spill_dial,
            state.spill_cooldown_active(),
        );

        if let Some(dial_idx) = bg_dial_idx {
            let _ = state.start_dial(group, dial_idx, &self.dial_ctx);
        }
        let handle = match &state.slots[idx].state {
            SlotState::Ready {
                generation, sender, ..
            } => CheckoutHandle::Ready {
                generation: *generation,
                sender: sender.clone(),
            },
            SlotState::Connecting { rx, .. } => CheckoutHandle::Dialing(rx.clone()),
            SlotState::Idle => {
                CheckoutHandle::Dialing(state.start_dial(group, idx, &self.dial_ctx))
            }
        };
        (idx, handle, reaped)
    }

    fn checkout_slot(
        &self,
        endpoint: &Endpoint,
        bytes: usize,
        allow_spill_dial: bool,
    ) -> (SlotLease, CheckoutHandle) {
        let group = self.endpoint_group(endpoint);
        let (idx, handle, reaped) = {
            let mut state = group.state.lock();
            let (idx, handle, reaped) =
                self.acquire_slot_locked(&group, &mut state, allow_spill_dial);
            state.slots[idx].add_lease(bytes);
            (idx, handle, reaped)
        };
        drop(reaped);
        (SlotLease { group, idx, bytes }, handle)
    }

    fn reselect_for_retry(&self, lease: &mut SlotLease) -> CheckoutHandle {
        let (handle, reaped) = {
            let mut state = lease.group.state.lock();
            state.slots[lease.idx].release_lease(lease.bytes);
            let (new_idx, handle, reaped) =
                self.acquire_slot_locked(&lease.group, &mut state, false);
            state.slots[new_idx].add_lease(lease.bytes);
            lease.idx = new_idx;
            (handle, reaped)
        };
        drop(reaped);
        handle
    }

    async fn send_on_slot(
        &self,
        lease: &mut SlotLease,
        initial: CheckoutHandle,
        build_req: impl Fn(&Authority) -> http::Request<EmptyBody>,
    ) -> Result<http::Response<hyper::body::Incoming>, TransportError> {
        let mut req = build_req(&lease.group.target.authority);
        let mut next_handle = Some(initial);
        for attempt in 0..2 {
            let handle = match next_handle.take() {
                Some(handle) => handle,
                None => self.reselect_for_retry(lease),
            };
            let (generation, mut sender, reused) = match handle {
                CheckoutHandle::Ready { generation, sender } => (generation, sender, true),
                CheckoutHandle::Dialing(rx) => {
                    let (generation, sender) = await_shared_dial(rx).await?;
                    (generation, sender, false)
                }
            };
            match sender.try_send_request(req).await {
                Ok(resp) => return Ok(resp),
                Err(mut try_err) => {
                    let retryable = try_err.message().is_some()
                        || is_retryable_h2_error(try_err.error(), reused);
                    if retryable || sender.is_closed() || !is_per_stream_reset(try_err.error()) {
                        lease
                            .group
                            .invalidate_slot(lease.idx, generation, Some(try_err.error()));
                    }
                    if attempt == 0 && retryable {
                        self.metrics.inc_same_endpoint_retry();
                        #[cfg(test)]
                        self.same_endpoint_retries.fetch_add(1, Ordering::Relaxed);
                        req = match try_err.take_message() {
                            Some(req) => req,
                            None => build_req(&lease.group.target.authority),
                        };
                        continue;
                    }
                    return Err(TransportError::Hyper(try_err.into_error()));
                }
            }
        }
        unreachable!("loop returns within two attempts")
    }

    /// Executes one idempotent `GET` request and response handler under a single timeout while
    /// keeping the slot's load lease active across both header wait and body drain.
    ///
    /// Retries once on the same endpoint on pre-send close, stale reused-socket I/O close, or
    /// `GOAWAY(NO_ERROR)` / `RST_STREAM(REFUSED_STREAM)`.
    pub(crate) async fn execute<T, E, Fut>(
        &self,
        endpoint: &Endpoint,
        expected_bytes: usize,
        mode: RequestMode,
        timeout: Duration,
        build_req: impl Fn(&Authority) -> http::Request<EmptyBody>,
        handle_resp: impl FnOnce(http::Response<hyper::body::Incoming>) -> Fut,
    ) -> Result<Result<T, E>, TransportError>
    where
        Fut: Future<Output = Result<T, E>>,
    {
        let (mut lease, initial) =
            self.checkout_slot(endpoint, expected_bytes, mode == RequestMode::Fetch);
        tokio::time::timeout(timeout, async {
            let resp = self.send_on_slot(&mut lease, initial, build_req).await?;
            Ok(handle_resp(resp).await)
        })
        .await
        .unwrap_or_else(|_| Err(TransportError::RequestTimeout(timeout)))
    }

    pub(crate) fn retain_endpoints(&self, endpoints: &Endpoints) {
        self.endpoints
            .retain(|endpoint, _group| endpoints.contains(endpoint));
    }

    pub(crate) fn evict_idle(&self, max_idle: Duration) {
        let now = Instant::now();
        let mut ready = 0usize;
        for entry in &self.endpoints {
            ready += entry.value().evict_idle(now, max_idle);
        }
        self.metrics.set_ready_connections(ready);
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
                .map(|s| s.in_flight_streams)
                .sum()
        })
    }

    #[cfg(test)]
    pub(crate) fn same_endpoint_retries(&self) -> usize {
        self.same_endpoint_retries.load(Ordering::Relaxed)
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

    use http::{Method, Request, StatusCode, Version, uri::PathAndQuery};
    use hyper::{server::conn::http2 as server_h2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{net::TcpListener, sync::Notify, time::advance};

    use super::{ClientPool, PoolConfig, RequestMode, SPILL_DIAL_COOLDOWN};
    use crate::{
        build_uri,
        endpoints::{Endpoint, Endpoints},
        test_util::{full_resp, spawn_h2, test_tls_acceptor},
        transport::{EmptyBody, TlsMode, build_tls_connector},
    };

    fn test_pool(config: PoolConfig) -> Arc<ClientPool> {
        let tls = build_tls_connector(TlsMode::InsecureSelfSigned).unwrap();
        Arc::new(ClientPool::new("test", config, tls, Duration::from_secs(2)))
    }

    fn get_path(authority: &http::uri::Authority, path: &'static str) -> Request<EmptyBody> {
        let mut req = Request::new(EmptyBody);
        *req.method_mut() = Method::GET;
        *req.version_mut() = Version::HTTP_2;
        *req.uri_mut() = build_uri(authority, PathAndQuery::from_static(path));
        req
    }

    async fn ping(pool: &ClientPool, endpoint: &Endpoint, mode: RequestMode, path: &'static str) {
        let status = pool
            .execute(
                endpoint,
                16,
                mode,
                Duration::from_secs(2),
                |auth| get_path(auth, path),
                |resp| async move { Ok::<_, ()>(resp.status()) },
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
            ..PoolConfig::low_latency()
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
            ..PoolConfig::low_latency()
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

        let pool = test_pool(PoolConfig::low_latency());
        ping(&pool, &endpoint, RequestMode::Fetch, "/ping").await;
        assert_eq!(accepted.load(Ordering::SeqCst), 1);

        // Slot 0 is healthy when checked out; conn 0 drops mid-flight on /drop-once, forcing
        // send_on_slot's same-endpoint retry path onto a fresh connection.
        ping(&pool, &endpoint, RequestMode::Fetch, "/drop-once").await;
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        assert_eq!(pool.same_endpoint_retries(), 1);
    }

    #[tokio::test]
    async fn evict_idle_retain_endpoints_and_spill_cooldown_behave_deterministically() {
        let srv = spawn_h2(|_| async { full_resp(StatusCode::OK, "") }).await;
        let pool = test_pool(PoolConfig::low_latency());
        ping(&pool, &srv.endpoint, RequestMode::Fetch, "/ping").await;
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 1);

        tokio::time::pause();
        advance(Duration::from_secs(3)).await;
        pool.evict_idle(Duration::from_secs(5));
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 1);

        advance(Duration::from_secs(3)).await;
        pool.evict_idle(Duration::from_secs(5));
        assert_eq!(pool.ready_slot_count(&srv.endpoint), 0);

        let group = pool.endpoint_group(&srv.endpoint);
        group.state.lock().fail_dial(0, 0);
        assert!(group.state.lock().spill_cooldown_active());
        advance(SPILL_DIAL_COOLDOWN + Duration::from_millis(1)).await;
        assert!(!group.state.lock().spill_cooldown_active());

        pool.retain_endpoints(&Endpoints::default());
        assert!(!pool.endpoints.contains_key(&srv.endpoint));
    }
}
