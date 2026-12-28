# Embedding Cachey with named storage clients

A backend is a storage client configured by the server and registered under a name. The bundled server provides one client, `s3`, using the AWS SDK for Rust. An embedding application can register more clients of the same type with different endpoints, credentials or regions.

## Registering an additional S3-compatible endpoint

For example, configure a second `aws_sdk_s3::Client` with the endpoint and credentials for Cloudflare R2. Pass that client to Cachey under the name `r2`. The SDK client already implements [`Backend`](../server/src/object_store/downloader.rs).

```rust
use cachey::{server, service::RegisteredBackend};

async fn serve(r2: aws_sdk_s3::Client) -> eyre::Result<()> {
    server::run([RegisteredBackend::new("r2", r2)]).await
}
```

[`server::run`](../server/src/server.rs) parses the server's command-line options and registers the default AWS SDK client as `s3`. Pass only additional clients to this entry point.

To customize `s3`, share one `aws_sdk_s3::Client` across registrations, or omit AWS S3 altogether, use [`server::run_with_backends`](../server/src/server.rs), which serves only the clients you pass without loading AWS defaults:

```rust
use cachey::{
    server,
    service::{CacheTier, Priority, RegisteredBackend},
};

async fn serve(s3_client: aws_sdk_s3::Client) -> eyre::Result<()> {
    let standard = RegisteredBackend::new("s3", s3_client.clone());
    let express = RegisteredBackend::new("s3_express", s3_client)
        .with_cache_tier(CacheTier::MemoryOnly)
        .with_priority(Priority::High);
    server::run_with_backends([standard, express]).await
}
```

Include `RegisteredBackend::new("s3", client)` if requests omitting `C0-Backend` should succeed; otherwise they return HTTP 400 even on cache hits.

To build your own router, put **all** clients in `ServiceConfig::backends` and call `CacheyService::new(config, server_handle)`, or use `CacheyService::from_config(config)` (with optional `.with_connection_counter(...)`) when serving `into_router()` on a custom listener. Embedders that do not need the standalone binary, AWS S3 backend, `axum-server` listener, or built-in Prometheus exporter can depend on `cachey` with `default-features = false` (enabling only `s3`, `server`, `prometheus`, `bin`, or `mimalloc` as needed).

Register at least one client. Names must be unique and match `[a-z][a-z0-9_]{0,63}`. For example, `r2` and `archive_west` are valid.

## Selecting a client

```http
GET /fetch/photos/2026/12/image.jpg HTTP/1.1
Range: bytes=0-4095
C0-Backend: r2
C0-Replica: photos-west
C0-Replica: photos-east
```

Here `photos` is the cache namespace. The `r2` name selects the configured client for a cache miss. Cachey considers the buckets `photos-west` and `photos-east` in preference order. All retries, hedges and fallbacks for a fill use the selected client. The request supplies a registered name, and the server controls the endpoint.

Without replica headers, the replica name defaults to `kind`.

Omitting `C0-Backend` selects `s3`. Unknown, empty or repeated selectors return HTTP 400 before cache lookup. Upgrade all servers before sending `C0-Backend`. Older servers ignore the header and may send the read to S3.

A kind identifies an immutable object key space across replicas and backends. Changing that key space while running requires a new kind or a server restart.

Within the same `Priority`, requests for the same kind, object, range, and optional `C0-Checksum` share cached memory entries and in-flight fills across clients; priorities keep separate memory partitions and in-flight fills, while disk-backed entries are shared on disk by `(kind, object, range, checksum)`. Use separate kinds if two backends can return different bytes for the same key, or if they differ in `Priority` or `CacheTier`. The caller starting a fill selects the storage client, replica preferences, settings, and prepared request state; all coalesced waiters share the result, including failures. `C0-Status` identifies the replica that supplied the bytes.

## Implementing a custom client

To add another storage system, implement `Backend` on your client or a local wrapper around it. Cachey selects a replica for each attempt and handles admission, deadlines, hedging and cancellation. Implement `async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError>` to handle one attempt.

- Set `Backend::Replica` to the handle a read needs, such as `Arc<Client>`. Implement `resolve_replica` to return a handle for each known name. Cachey resolves each distinct name once per request before cache lookup. Returning `None` rejects the entire request with HTTP 400, even on a cache hit.
- Every page, retry and hedge borrows the selected handle as `request.replica`. The original `request.replica_name` identifies the replica in metrics and `C0-Status`. If the name alone is enough, use `type Replica = ()` and return `Some(())` for accepted names. S3 uses the name as the bucket without checking bucket existence.
- Set `Backend::Config` to `()` for a store without overrides. Otherwise, implement `parse_config`. Cachey parses an explicit `C0-Config` once before lookup or uses the registration's default settings when absent. All pages, retries and hedges borrow the same settings.
- Set `Backend::Request` to per-request parsed state (or `()` if none is needed) and implement `prepare_request`. Cachey calls it once before cache lookup with the object key, requested byte range, `C0-Object-Size`, `C0-Checksum`, `C0-Exact`, and resolved `Backend::Config`. Returning `Err(...)` rejects the request with HTTP 400 (`ServiceError::InvalidRequest`) even on a cache hit, and the returned state is borrowed as `request.prepared` across every page, retry, and hedge.
- In `read`, fetch `request.range` (start inclusive, end exclusive) from the selected replica and return `ObjectPiece::new(mtime, data, object_size)` with verified bytes clipped at EOF, the full object size, and the modification time in Unix seconds. Respect `request.deadline` and cancel work when Cachey drops the future. `request.is_hedge` marks early hedges, which S3 limits to one SDK attempt.
- `request.object_size` forwards `C0-Object-Size` when provided by the caller, and `request.checksum` forwards `C0-Checksum` (`Option<Checksum>`) for whole-object single-page validation. When `C0-Checksum` is set, Cachey validates size and range metadata before caching or serving (returning `DownloadError::Conflict` on mismatch, or `DownloadError::ObjectTooLarge` with HTTP 422 if the object exceeds `PAGE_SIZE`). Backends can also inspect `request.checksum` and `request.object_size` to reject mismatches early with `DownloadError::Conflict` before transferring a full body (coalesced waiters share the resulting 409), or return `DownloadError::ObjectTooLarge` when an unsized object exceeds `PAGE_SIZE`.
- When `C0-Checksum` is requested, Cachey hashes `ObjectPiece::data` unless the backend attaches a matching-algorithm digest via `.with_verified_checksum(Some(checksum))`, in which case Cachey trusts that assertion (rejecting mismatches with `DownloadError::Conflict`). Set `verified_checksum` only when the backend has actually verified `data` against the checksum, not merely observed an unverified header.
- Cachey charges the length of `ObjectPiece::data` against its memory budget. If a small slice would retain a much larger allocation, copy just the requested bytes with `Bytes::copy_from_slice`.
- For streaming reads, call `request.received_headers(body_bytes)` with the validated response length before reading the body. This lets Cachey hedge a slow body transfer. Cachey rejects a length mismatch and can try another replica. Streaming reads may also report body bytes incrementally via `request.received_bytes(chunk.len())` so `/stats` and `/metrics` ingress throughput captures slow transfers, timeouts, and cancelled hedges without double-counting completed pieces.
- For buffered reads, omit `received_headers` and `received_bytes`. Cachey uses the full read latency for first-byte and request estimates, leaving the streaming body estimate unchanged, and records `ObjectPiece::data.len()` automatically upon return.
- Return `DownloadError::NoSuchKey` for a missing copy to allow fallback. The first verified response wins. A `DownloadError::Conflict` observed before then ends the read and produces HTTP 409 if the response has not started.
- To customize error classification on an existing `Backend` (such as `aws_sdk_s3::Client`) without duplicating its implementation, wrap it with `cachey::object_store::MapError::new(backend, |err| ...)`, which delegates replica resolution, config parsing, request preparation, and read attempts while preserving Cachey's deadline, hedge flag, and latency timeline. The mapped error determines fallback, replica settling, retry, health, and final precedence; errors raised by Cachey outside `Backend::read` are not mapped.

Direct callers of `Downloader::download` (for `Backend<Request = ()>`) or `Downloader::download_with_request` get one replica resolution per distinct name, returning `DownloadError::UnknownReplica` before starting a read if any name is unknown. Direct `Downloader` calls do not run `Backend::parse_config` or `Backend::prepare_request`; pass pre-built `Backend::Config` and `Backend::Request` values (for example via `PrepareRequest::new`) or use `CacheyService`.

## Sharing health and metrics

Each registered client tracks replica health, latency estimates and metrics across all kinds that use it. All registrations and downloader clones in a service share admission limits, throughput accounting and the [hedge and retry budgets](replica-reads.md#attempt-budgets).

To tighten timeouts, change hedging, cap per-replica concurrency/bytes, keep entries RAM-only, or assign high admission priority for a specific client without affecting `s3` or other clients, configure `RegisteredBackend` before starting the service:

```rust
use std::time::Duration;

use cachey::{
    object_store::ReplicaLimits,
    server,
    service::{CacheTier, Priority, RegisteredBackend},
};

async fn serve(local: impl cachey::object_store::Backend) -> eyre::Result<()> {
    // `server::run` registers the default `s3` client (`Priority::Normal`, `CacheTier::MemoryAndDisk`).
    let low_latency = RegisteredBackend::new("local", local)
        .with_replica_timeout(Duration::from_millis(250))
        .with_download_timeout(Duration::from_secs(2))
        .with_replica_locality_margin(Duration::from_millis(10))
        .with_replica_limits(ReplicaLimits {
            max_inflight_requests: Some(64),
            max_inflight_bytes: Some(128 * 1024 * 1024),
            per_request_overhead_bytes: 1024 * 1024,
        })
        .with_cache_tier(CacheTier::MemoryOnly)
        .with_priority(Priority::High);
    server::run([low_latency]).await
}
```

- `with_replica_locality_margin(Duration)` overrides the minimum latency penalty (`max(latency / 2, margin)`, default `3 ms` via `DEFAULT_REPLICA_LOCALITY_MARGIN`) applied to non-preferred replicas (after the first) during primary routing, admission spillover, and peer recovery probing. Raise it for stricter AZ stickiness on low-latency stores or set `Duration::ZERO` for pure 1.5× routing; errors, overload, infeasibility, deadline rescues, and sustained local queues still fail over promptly.
- `with_replica_limits(ReplicaLimits)` caps active copies and reserved bytes (expected body bytes plus `per_request_overhead_bytes`) per replica independently of the shared global `DownloadLimits`. Queueing runs before replica deadlines, latency observation, and hedging start, and saturated replicas steer bursts to healthy feasible peers with headroom. Note: paged reads omitting `C0-Object-Size` are admitted at `PAGE_SIZE` (16 MiB), so backends setting `max_inflight_bytes < PAGE_SIZE + per_request_overhead_bytes` must require a bounded `C0-Object-Size` in `prepare_request`.

- `with_cache_tier(CacheTier::MemoryOnly)` keeps reads in memory only: misses skip disk and evicted entries are dropped. Set this for low-latency or short-lived backends such as S3 Express.
- `with_priority(Priority::High)` gives the client an isolated memory partition (`--high-priority-memory-percent`, default `60%` when both priorities are registered) and reserved download/response headroom (`--high-priority-reserve-percent`, default `25%`), allowing `High` to burst into idle normal admission capacity and wake ahead of normal waiters.
- `Priority` and `CacheTier` are orthogonal: both priorities support `MemoryAndDisk` and `MemoryOnly`. When both use disk, disk capacity is shared while disk read queueing favors `Priority::High`. Backends with different `Priority` or `CacheTier` settings should use distinct object `kind`s.

Unset timeout and hedge overrides inherit `ServiceConfig::download_limits` (including CLI flags passed to `server::run`). Invalid overrides are rejected by `CacheyService::new`.

Replica metrics include both `backend` and `replica` labels, so clients with identically named replicas report separate series. The limit of two active hedges per replica name applies across clients.

### Backend metrics

Cachey records all server, replica, cache, and process metrics through the process-wide `metrics` (`0.24`) facade and exports them on `/metrics` via a single Prometheus exporter (multiple `CacheyService` instances in the same process share exported series). Custom backends can record metrics directly with `metrics::counter!`, `metrics::gauge!`, and `metrics::histogram!`, and they appear alongside Cachey's metrics automatically.

`server::run` and `server::run_with_backends` lazily install the default Prometheus recorder if none is pre-installed. If a backend needs custom histogram buckets (or binds metric handles when constructed), configure and install Cachey's exporter via `cachey::metrics::builder()` before constructing clients or calling `server::run` / `server::run_with_backends`:

```rust
use cachey::{server, service::RegisteredBackend};

async fn serve(r2: aws_sdk_s3::Client) -> eyre::Result<()> {
    cachey::metrics::builder()
        .with_histogram_buckets("r2_operation_duration_seconds", [0.001, 0.01, 0.1, 1.0])
        .install()?;
    let backend = RegisteredBackend::new("r2", r2);
    server::run([backend]).await
}
```

Use `.with_histograms(...)` to register any iterator of `(metric_name, buckets)` pairs (such as `HISTOGRAMS.iter().copied()` or mapped backend histogram specs) in bulk.

Callers constructing `CacheyService::new` directly (without `server::run` / `server::run_with_backends`) do not get an implicit global recorder; either call `cachey::metrics::builder().install()?` at startup so `/metrics` and `CacheyService::metrics_text()` render metrics, or install your own `metrics` recorder, apply `cachey::metrics::HISTOGRAMS`, call `cachey::metrics::describe()` once after installing it, and call `CacheyService::observe_metrics()` before each scrape (and with the `mimalloc` feature, call `cachey::metrics::encode_mimalloc()` to append process-wide `mimalloc_*` series).
