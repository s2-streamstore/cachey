# Replica read simulation

The harness runs the downloader against a simulated [backend](../backends.md)
using paused Tokio time. Fixtures with `sdk_attempts > 1` route through the
real S3 client so the SDK handles retries and backoff. Both paths share the
same simulated replicas, queues, and faults.

## Running

Regression checks run with the normal test suite:

```sh
cargo test --locked --lib object_store::simulation
```

Run the full campaign:

```sh
CACHEY_SIM_OUTPUT=/tmp/cachey-simulation.json \
  cargo test --locked --lib object_store::simulation::campaign -- --ignored --nocapture
```

| Environment variable | Value / default |
|----------------------|-----------------|
| `CACHEY_SIM_OUTPUT` | Required output JSON path |
| `CACHEY_SIM_FIXTURES` | Optional path to a JSON fixture file overriding `replica_reads.json` (relative paths resolve from `server/`) |
| `CACHEY_SIM_SCENARIOS` | Comma-separated fixture names; default all |
| `CACHEY_SIM_SEEDS` | Comma-separated seeds; default `7,42,2026` |
| `CACHEY_SIM_RATE_MULTIPLIERS` | Comma-separated positive integer load multipliers; default `1` |
| `CACHEY_SIM_REQUEST_LIMIT` | Override global active-copy limit |
| `CACHEY_SIM_NATIVE_RESERVOIR` | `1` uses production sampling for all latency histograms |
| `CACHEY_SIM_TRACE` | `1` includes every read, admitted copy, and wire attempt |

[Fixtures](../../server/tests/scenarios/replica_reads.json) inherit omitted fields from
[model defaults](../../server/src/object_store/simulation/model.rs). Reports include the
resolved configuration, seed, sampling mode, Git revision, and dirty-tree flag.

## Reading a report

`instant_sheds` and `late_admission_timeouts` split `errors.admission_timeout`
into reads rejected without waiting in an admission queue versus reads whose
waiter actually timed out in an admission queue.
`admission_wait` summarizes queue delay (`first_copy.start_us - read.started_us`,
measured from actual wake time after `sleep_until`) across admitted reads. `outside_fault_window_failures` complements
`fault_window_failures` so post-fault poisoning stands out without tracing.
`peak_copies_by_replica` and `peak_bytes_by_replica` track and assert per-replica
admission limits, while `primary_by_replica` alongside `wins_by_replica` shows
initial routing vs winning replicas. Dual-priority fixtures (`high_priority_ppm > 0`)
also emit a `by_priority` breakdown.

`overlapping_reads` counts reads that had multiple admitted copies in flight
at once, including failed and cancelled reads. A queued copy or a sequential
retry alone doesn't count. `hedges` follows `cachey_hedges_total` and counts
early hedges of successful reads by phase, target, and outcome.

`attempts_by_kind` accounts for each wire attempt once. The first attempt of
each copy is a `primary`, `early_hedge`, `deadline_rescue`, `fallback` to another
replica after an error, or `body_retry` on the same replica. Further attempts
within that SDK call count as `sdk_retry`. A win goes to the attempt that
returned the winning response. Attempts sum to `transport_attempts` and wins
sum to `completed`. `sdk_invocations` is zero for direct reads.

`service_us` measures time occupying a server slot, excluding queueing.
`cancelled_service_us` counts all service time of cancelled attempts.
`post_read_service_us` counts only work after the read ended. These two
subsets can overlap. With tracing enabled, `transports[].copy` indexes
`copies` so even concurrent requests to the same replica can be told apart.

## Model

Replicas have limited service slots and queues. Queue overflow signals overload
(`SlowDown` on S3). Cancellation can leave work running for a configurable delay.

A replica's `hot_cache` models S3 Standard's cache: an object is cold once its age in
milliseconds times its size in MiB exceeds `hot_mib_ms`, and a cold read adds
`cold_headers_ms` before headers. Every copy of a cold read waits for the first
copy's fetch, so a hedge gets headers no sooner. Fixtures with such replicas set
`object_ages`, sampled log-uniformly per read.

Fixtures cover errors, missing objects, stalls, overload, cancellation, recovery,
per-replica limits (`replica_max_requests`, `replica_max_bytes`,
`replica_per_request_overhead_bytes`), partial caller cancellations
(`cancel_probability_ppm`), dual-priority admission (`high_priority_reserve_percent`,
`high_priority_ppm`), and periodic or conditioned-Poisson (`arrival_pattern`) arrivals.
Warmup reads establish latency history; zero warmup tests cold starts. Admission
reservations are independent of response size.

Seeds control faults, jitter, and recovery probes. Each phase includes its
size-dependent cost and jitter before rounding to the nearest millisecond.
SDK retries use deterministic backoff. By default, histograms keep every
observation until it ages out.
Production sampling is unseeded, so repeat runs when comparing small differences.

## Fixtures

With `delivery: "streaming"` (the default), the backend reports headers before
transferring the body. With `delivery: "buffered"`, the downloader sees only
the completed range. Both modes model processing and transfer time, including
stalls and partial work on cancellation. The SDK path requires streaming.

| Profile | Replicas | Processing | Transfer |
|---------|----------|----------------|---------------|
| S3 Standard | one bucket in the region | 25 ms | 11 ms per MiB |
| S3 Standard, cold objects | one bucket in the region, objects 1 s to 1 h old | 27 ms, plus 80 ms when cold | 6 ms per MiB |
| S3 Standard, cross-region | the local bucket and replicas in two other regions | 25, 85, 165 ms | 11 ms per MiB |
| S3 Express One Zone | a directory bucket per AZ, the first local | 3, 4, 5 ms | 4 ms per MiB |
| Buffered reads | one replica per AZ, the first local, objects up to 4 MiB | 1, 2, 2 ms plus 0.5 ms per MiB | 0.25 ms per MiB |

The synthetic buffered profile gives a local 4 MiB read 3 ms of processing
and 1 ms of transfer before jitter. Cachey sees a single 4 ms read.

Exact-range fixtures read sizes log-uniformly from 1 KiB to each profile's largest
response, starting cold. A sparse Express fixture reads once per second. Admission
burst fixtures send groups of simultaneous reads to one replica through eight
admission slots. The cold-object fixtures read 16 KiB to 16 MiB log-uniformly, one
with 1% of reads stalling before headers and 1% slowed.

Measured in us-east-1 from EC2 in 2026, S3 Standard's first byte took about 30 ms
for a warm object and 100–120 ms for a cold one, at any size. An object stayed warm
while its age times its size was under about 50 MiB·s: 16 MiB cooled within 5 s and
256 KiB within 120 s, while 16 KiB stayed warm past 10 minutes. Reading it again
warmed it. A second copy sent within 10 ms of a cold read was just as cold, and later
copies finished no sooner than the first. S3 Express One Zone took 5–8 ms at every
size and age.

## Interpreting results

Compare revisions with the same fixtures and settings. Check completion first,
then latency and extra backend work:

- Count every arrival, including admission failures and cancellations.
- Compare successful-read latency and all-arrival latency, including size breakdowns.
- Check wire attempts and service time, including work after a read ends.

Millisecond timers favor responses over hedges on the same tick.

See the [reference results](REFERENCE.md) for pinned comparisons.
