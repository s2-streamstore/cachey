# Embedding Cachey with named storage clients

A backend is a storage client configured by the server and registered under a name. The bundled server provides one client, `s3`, using the AWS SDK for Rust. An embedding application can register more clients of the same type with different endpoints, credentials or regions.

## Registering an additional S3-compatible endpoint

For example, configure a second `aws_sdk_s3::Client` with the endpoint and credentials for Cloudflare R2. Pass that client to Cachey under the name `r2`. The SDK client already implements [`Backend`](../src/object_store/downloader.rs).

```rust
use cachey::{server, service::RegisteredBackend};

async fn serve(r2: aws_sdk_s3::Client) -> eyre::Result<()> {
    server::run([RegisteredBackend::new("r2", r2)]).await
}
```

[`server::run`](../src/server.rs) parses the server's command-line options and registers the default AWS SDK client as `s3`. Pass only additional clients to this entry point.

To customize `s3` (for example, changing its timeouts, cache tier, or priority), share a single `aws_sdk_s3::Client` across multiple backend registrations, or omit AWS S3 altogether, use [`server::run_with_backends`](../src/server.rs). It parses the same CLI flags without loading AWS defaults or auto-registering `s3`:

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

Include `RegisteredBackend::new("s3", client)` if you want requests that omit `C0-Backend` to succeed; without an `s3` registration, those requests return HTTP 400 even on cache hits.

To build your own router, put **all** clients in `ServiceConfig::backends` and call `CacheyService::new(config, server_handle)`.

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

A kind identifies an immutable object key space across replicas and backend implementations. Changing that key space requires a new kind or restarting the server (the ephemeral disk cache is cleared automatically on exit).

Within the same `Priority`, requests for the same kind, object, and cache range share cached RAM bytes and in-flight fills across clients; when both priorities use `CacheTier::MemoryAndDisk`, they share the disk cache index by `(kind, object, range)` while keeping RAM partitions and singleflight tables separate. Use separate kinds if two endpoints can return different bytes for the same key. The caller starting a fill selects the storage client, replica preferences, and settings; all coalesced waiters share the result, including failures. `C0-Status` identifies the replica that supplied the bytes.

## Implementing a custom client

To add another storage system, implement `Backend` on your client or a local wrapper around it. Cachey selects a replica for each attempt and handles admission, deadlines, hedging and cancellation. Implement `async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError>` to handle one attempt.

- Set `Backend::Replica` to the handle a read needs, such as `Arc<Client>`. Implement `resolve_replica` to return a handle for each known name. Cachey resolves each distinct name once per request before cache lookup. Returning `None` rejects the entire request with HTTP 400, even on a cache hit.
- Every page, retry and hedge borrows the selected handle as `request.replica`. The original `request.replica_name` identifies the replica in metrics and `C0-Status`. If the name alone is enough, use `type Replica = ()` and return `Some(())` for accepted names. S3 uses the name as the bucket without checking bucket existence.
- Set `Backend::Config` to `()` for a store without overrides. Otherwise, implement `parse_config`. Cachey parses an explicit `C0-Config` once before lookup or uses the registration's default settings when absent. All pages, retries and hedges borrow the same settings.
- In `read`, fetch `request.range` (start inclusive, end exclusive) from the selected replica. Return verified bytes clipped at EOF, the full object size and the modification time in Unix seconds. Respect `request.deadline` and cancel work when Cachey drops the future. `request.is_hedge` marks early hedges, which S3 limits to one SDK attempt.
- Cachey charges the length of `ObjectPiece::data` against its memory budget. If a small slice would retain a much larger allocation, copy just the requested bytes with `Bytes::copy_from_slice`.
- For streaming reads, call `request.received_headers(body_bytes)` with the validated response length before reading the body. This lets Cachey hedge a slow body transfer. Cachey rejects a length mismatch and can try another replica.
- For buffered reads, omit the call. Cachey uses the full read latency for first-byte and request estimates, leaving the streaming body estimate unchanged.
- Return `DownloadError::NoSuchKey` for a missing copy to allow fallback. The first verified response wins. A `DownloadError::Conflict` observed before then ends the read and produces HTTP 409 if the response has not started.

Direct callers of `Downloader::download` also get one resolution per distinct name. If any name is unknown, the call returns `DownloadError::UnknownReplica` before starting a read.

## Sharing health and metrics

Each registered client tracks replica health, latency estimates and metrics across all kinds that use it. All registrations and downloader clones in a service share admission limits, throughput accounting and the [hedge and retry budgets](replica-reads.md#attempt-budgets).

To tighten timeouts, change hedging, keep entries RAM-only, or assign high admission priority for a specific client without affecting `s3` or other clients, configure `RegisteredBackend` before starting the service:

```rust
use std::time::Duration;

use cachey::{
    server,
    service::{CacheTier, Priority, RegisteredBackend},
};

async fn serve(local: impl cachey::object_store::Backend) -> eyre::Result<()> {
    // `server::run` registers the default `s3` client (`Priority::Normal`, `CacheTier::MemoryAndDisk`).
    let low_latency = RegisteredBackend::new("local", local)
        .with_replica_timeout(Duration::from_millis(250))
        .with_download_timeout(Duration::from_secs(2))
        .with_cache_tier(CacheTier::MemoryOnly)
        .with_priority(Priority::High);
    server::run([low_latency]).await
}
```

- `with_cache_tier(CacheTier::MemoryOnly)` keeps the client's reads in RAM only: misses skip disk lookup and evicted entries are dropped instead of written to the disk cache. Low-latency or short-lived backends (for example, S3 Express) should explicitly set `CacheTier::MemoryOnly`.
- `with_priority(Priority::High)` gives the client a statically isolated RAM cache partition (`--high-priority-memory-percent`, default `25%` of `--memory` when both priority classes are registered) and caps `Priority::Normal` download and response budgets at `100% - high_priority_reserve_percent` (`--high-priority-reserve-percent`, default `25%`) while allowing `High` to burst into idle normal admission capacity and wake ahead of normal waiters.
- `Priority` and `CacheTier` are orthogonal: both `Priority::Normal` and `Priority::High` support `CacheTier::MemoryAndDisk` and `CacheTier::MemoryOnly`. When all `Priority::High` backends use `CacheTier::MemoryOnly`, the `High` partition holds no disk handle and stays completely off disk. When both priorities use `CacheTier::MemoryAndDisk`, the ephemeral NVMe ring capacity is shared while disk read queueing reserves queue slots for and drains `Priority::High` ahead of `Priority::Normal`.
- Backends with different `Priority` or `CacheTier` settings should use distinct object `kind`s: `Normal` and `High` use separate RAM partitions and singleflight tables, while backends within the same priority coalesce in-flight fetches and inherit the leader's cache tier.

Unset timeout and hedge overrides inherit `ServiceConfig::download_limits` (including CLI flags passed to `server::run`). Invalid overrides are rejected by `CacheyService::new`.

Replica metrics include both `backend` and `replica` labels, so clients with identically named replicas report separate series. The limit of two active hedges per replica name applies across clients.

### Backend metrics

Call `RegisteredBackend::metrics_registry()` to get a Prometheus registry for that client. Cachey creates it on first use and prefixes metric names with `cachey_backend_<name>_`. For example, a counter named `sdk_retries_total` registered on `r2` appears as `cachey_backend_r2_sdk_retries_total`.

```rust
use cachey::{server, service::RegisteredBackend};

async fn serve(r2: aws_sdk_s3::Client, retries: prometheus::IntCounter) -> eyre::Result<()> {
    let backend = RegisteredBackend::new("r2", r2);
    backend.metrics_registry()?.register(Box::new(retries))?;
    server::run([backend]).await
}
```

For a custom metrics handler, call `CacheyService::metrics_text()` to get the same Prometheus text as `/metrics`. Each scrape gathers the default registry, this service's replica metrics, each backend registry in registration order, and this service's memory/disk cache metrics. Cachey gathers each registry once, regardless of how many kinds use the client. If two metric families have the same exported name, Cachey warns and keeps the first.
