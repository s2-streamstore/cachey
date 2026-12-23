# Cachey

High-performance read-through cache for object storage.

- Simple HTTP API – `/fetch` requires a `Range` header with start and end offsets
- Hybrid memory + encrypted ephemeral disk cache, with optional [TTL](docs/ttl-and-disk-encryption.md)
- Designed for caching immutable blobs
- Supports S3-compatible storage out of the box and [custom backends in Rust](docs/backends.md#implementing-a-custom-client)
- Fixed page size (16 MiB) – maps requested byte range to page-aligned lookups
- Exact-range mode for small reads of large objects – caches just the requested range
- Coalesces concurrent requests for the same cache entry
- [Reads replicas across multiple buckets](docs/replica-reads.md) with latency-aware routing and hedging

[Motivating context](https://www.reddit.com/r/databasedevelopment/comments/1nh1goo/cachey_a_readthrough_cache_for_s3)

## Workspace crates

- [`server/`](server/Cargo.toml) (`cachey`) — read-through cache server binary and embeddable Rust library
- [`client/`](client/Cargo.toml) (`cachey-client`) — lightweight HTTP/2 client (TLS 1.3 or plaintext `h2c`) with pack-and-spill pooling and `/stats`-driven routing
- [`common/`](common/Cargo.toml) (`cachey-common`) — shared wire-protocol constants, `C0-*` headers, validated types, and `/stats` schemas

## API

### Fetching data

#### Request

```
HEAD|GET /fetch/{kind}/{object}
```
- `kind` (up to 64 bytes) identifies the cache namespace. If you omit the replica headers, Cachey also uses `kind` as the S3 bucket name.
- `object` is the S3 object key.

Cachey keys entries by kind, object, byte range, and optional `C0-Checksum`. Every replica must return the same bytes for a given key. Cached entries do not persist across restarts; if you replace objects under existing keys while running, use a new kind or restart the server.

| Header | Required | Description |
|--------|----------|-------------|
| `Range` | yes | Byte range in format `bytes={first}-{last}` |
| `C0-Backend` | no | Name of the configured storage client. Defaults to `s3`, the only client in the bundled server |
| `C0-Replica` | no | S3 bucket name, repeated in preference order |
| `C0-Config` | no | S3 request overrides |
| `C0-Object-Size` | no | Size of the object in bytes |
| `C0-Checksum` | no | Expected whole-object checksum (`crc64nvme:<16-lowercase-hex>`) |
| `C0-Exact` | no | `true` to fetch and cache exactly the requested range, up to 16 MiB |

#### Choosing replicas

- Send one `C0-Replica` header per bucket, preferred bucket first. Cachey also considers health and latency.
- Replica names must be 1–64 printable ASCII characters and cannot contain semicolons. If `kind` doesn't meet these rules, specify the bucket with `C0-Replica`.
- Unknown or repeated `C0-Backend` values, invalid replica names and malformed `C0-Config` values return HTTP 400 before cache lookup. Cache hits do not check whether a bucket exists.
- Concurrent reads of the same cache entry share one fill. The first request selects the storage client, replica order and overrides. All waiters share the result, including failures.

#### Range and size options

`C0-Object-Size` behavior:
- A page of a small object is admitted and timed at its own size, though the whole page is still requested
- Admission trusts the size, so one that understates the object lets a read hold more than it reserved
- A range starting at or past the size returns 416 without contacting a bucket
- A bucket reporting a different size returns 409, or 416 for a range past the object's actual end; other readers of the entry are unaffected unless `C0-Checksum` is also set

`C0-Exact` behavior:
- The range is downloaded and cached as one entry instead of as the 16 MiB pages it spans
- Only a request for the same range hits that entry, so use it when an object's ranges are always read whole

`C0-Checksum` behavior:
- Accepts `<algorithm>:<digest>` (currently `crc64nvme:<16-lowercase-hex>`) and verifies the complete object before caching or serving
- Single-page objects only (at most 16 MiB): returns 400 for invalid combinations with `Range`, `C0-Object-Size`, or sub-range `C0-Exact`, and 422 if an unsized object exceeds 16 MiB
- Mismatches return 409 without caching or falling back; entries are keyed by checksum so validated and unvalidated reads stay isolated

See [replica reads](docs/replica-reads.md) for selection, fallback, hedging, and download limits.

#### S3 request overrides

`C0-Config` accepts space-separated key-value pairs. The settings apply to every page of the request.
- `ct=<ms>` Connect timeout (in case an existing connection could not be reused)
- `rt=<ms>` Read timeout (time-to-first-byte)
- `ot=<ms>` Operation timeout (across retries)
- `oat=<ms>` Operation attempt timeout
- `ma=<num>` Maximum attempts for each bucket's primary SDK operation (1–16)
- `ib=<ms>` Initial backoff duration
- `mb=<ms>` Maximum backoff duration
- `fps=<bool>` Force path-style addressing

The server's download deadlines bound SDK overrides. Early hedges use one SDK attempt.

#### Example Request

```http
GET /fetch/prod-videos/movie-2024.mp4 HTTP/1.1
Range: bytes=1048576-18874367
C0-Replica: us-west-videos
C0-Replica: us-east-videos-backup
C0-Config: ct=1000 oat=1500 ma=5 ib=10 mb=100
```

#### Response

The service maps requests to 16 MiB page-aligned ranges, or with `C0-Exact` to the exact range, and the response has standard HTTP semantics (`206 Partial Content`, `404 Not Found` etc.)

| Header | Description |
|--------|-------------|
| `Content-Range` | Actual byte range served |
| `Content-Length` | Number of bytes in response |
| `Last-Modified` | Timestamp from first cache entry |
| `Content-Type` | Always `application/octet-stream` |
| `C0-Status` | Status for first cache entry |

`C0-Status` uses the format `{first}-{last}; {replica}; {cached_at}`.
- Byte range and the name of the replica that served it
- `cached_at` is Unix timestamp with 0 implying a cache miss
- The first entry's status is sent as a header over both HTTP/1.1 and HTTP/2
- GET responses spanning several pages include later pages' statuses as trailers over HTTP/2 only

Use HTTP/2 when you need each page's status for a multi-page read. HTTP/1.1 responses
include `Content-Length` and only the first entry's status.

#### Example Response

```http
HTTP/1.1 206 Partial Content
Content-Range: bytes 1048576-18874367/52428800
Content-Length: 17825792
Content-Type: application/octet-stream
C0-Status: 1048576-16777215; us-west-videos; 1704067200

<data>
```

### Monitoring

`GET /stats` returns throughput and per-priority response-memory utilization ratios as JSON for load balancing and health checking.

`GET /metrics` returns a more comprehensive set of metrics in Prometheus text format.

## Command line

[Docker images](https://github.com/s2-streamstore/cachey/pkgs/container/cachey) are available.

```
Usage: server [OPTIONS]

Options:
      --memory <MEMORY>
          Maximum memory to use for cache (e.g., "512MiB", "2GB", "1.5GiB") [default: 4GiB]
      --high-priority-memory-percent <HIGH_PRIORITY_MEMORY_PERCENT>
          Percentage of cache memory partitioned for high-priority backends when both priority classes are registered (1-99) [default: 60]
      --disk-path <DISK_PATH>
          Directory for ephemeral disk cache storage (cleared automatically on exit)
      --disk-capacity <DISK_CAPACITY>
          Maximum disk cache capacity as a percentage of available space or byte size (e.g., "80%", "100GiB") [default: 80%]
      --disk-index-memory <DISK_INDEX_MEMORY>
          Maximum memory for the in-RAM disk cache index, separate from --memory (e.g., "256MiB") [default: 4% of --memory]
      --ttl <TTL>
          Maximum retention time for cached entries (e.g., "24h", "1d", "30m", "90s"; minimum 1s), disabled by default
      --replica-timeout-ms <REPLICA_TIMEOUT_MS>
          Maximum time for a download's copies to one replica, from first admission through body validation, in milliseconds [default: 5000]
      --download-timeout-ms <DOWNLOAD_TIMEOUT_MS>
          Maximum download time including fallback, in milliseconds [default: 10000]
      --hedge-budget-percent <HEDGE_BUDGET_PERCENT>
          Hedge allowance per successful download, as a percentage (0 disables early hedging) [default: 5]
      --max-download-memory <MAX_DOWNLOAD_MEMORY>
          Body memory reserved by active downloads, separate from the cache [default: 1GiB]
      --max-response-memory <MAX_RESPONSE_MEMORY>
          Body memory reserved by active HTTP responses, separate from the cache [default: same as --max-download-memory]
      --high-priority-reserve-percent <HIGH_PRIORITY_RESERVE_PERCENT>
          Percentage of download and response admission capacity reserved for high-priority backends when both priority classes are registered (0-99) [default: 25]
      --tls-self
          Use a self-signed certificate for TLS
      --tls-cert <TLS_CERT>
          Path to the TLS certificate file (e.g., cert.pem) Must be used together with --tls-key
      --tls-key <TLS_KEY>
          Path to the private key file (e.g., key.pem) Must be used together with --tls-cert
      --port <PORT>
          Port to listen on [default: 443 if HTTPS configured, otherwise 80 for HTTP]
  -h, --help
          Print help
  -V, --version
          Print version
```

## Development

- [justfile](./justfile) contains commands for [just](https://just.systems/man/en/) doing things
- [AGENTS.md](./AGENTS.md) and symlinks for your favorite coding buddies
- [Replica simulation harness](docs/simulation/README.md)
- [Embedding Cachey with named storage clients in Rust](docs/backends.md)

Use Cargo dependency commands so that the three-day publication cooldown applies:

```bash
cargo add -p <package> <crate>
cargo update
cargo update -p <crate>
cargo remove -p <package> <crate>
cargo generate-lockfile
```

All dependency versions live in `[workspace.dependencies]` in the root `Cargo.toml`. After adding a new crate or bumping a requirement with `cargo add`, move the resolved version requirement into `[workspace.dependencies]` and inherit it with `{ workspace = true }` in the member manifest (keeping crate-specific `features` and `optional` in the member manifest).

Use `--locked` with normal build, check, test, run, document, fetch, and metadata commands. The pull request dependency gate verifies each proposed lockfile change before Rust build jobs start.
