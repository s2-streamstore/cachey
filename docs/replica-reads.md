# Replica reads

Cachey chooses a replica for each read within the selected backend. On S3, a replica name identifies a bucket. Each backend tracks replica health and latency independently.

## Replica selection and recovery

### Ranking order

Cachey compares replicas in this order.

1. **Feasibility** depends on whether the predicted request p99 at the requested size fits within both the remaining download time and `replica_timeout`. Replicas without measurements count as feasible.
2. **Health** favors healthy replicas. Among deprioritized replicas, the lower `error_rate` wins.
3. **Routing latency** favors the lowest effective latency estimate after a locality penalty of `max(latency / 2, replica_locality_margin)` for peers after the first replica (default `replica_locality_margin` is `5 ms` via [`DEFAULT_REPLICA_LOCALITY_MARGIN`](../server/src/object_store/config.rs), which preserves pure 1.5× routing above 10 ms while preventing low-millisecond jitter from drifting reads cross-AZ; backends can override it via `RegisteredBackend::with_replica_locality_margin`, including `Duration::ZERO` for pure 1.5×). When [`ReplicaLimits`](../server/src/object_store/config.rs) is configured and a replica is at capacity, Cachey adds its [spill wait estimate](#queueing-policy)—or `max(raw_latency × (waiting + 1) / max(active, 1), oldest_waiter_age)` before timing is observed—so microbursts stay local while sustained queues and stalled replicas spill promptly to comparable peers without routing to a much slower replica. Ties (including cold starts) favor immediate headroom and shorter queue depth.
4. **Client order** breaks ties.

All supplied replicas remain eligible for fallback.

### Routing latency and stall detection

The estimate depends on the requested size and the replica's read history.

- **Measured replicas** use the request model's median at that size, scaled by a recent moving average and a cancellation excess.
  - The moving average tracks the last 32 successful reads (at sizes within the model's observed range) relative to the model's *current* median at each read's size. It reacts to latency shifts before the next model refit without double-counting shifts the model has already absorbed.
  - Below the smallest observed size, the model uses the first band's median. Above the largest size, it extends the last segment if latency grows measurably with size. Otherwise it uses the last band's median. Reads outside the observed range leave the moving average unchanged. A peer cannot outrank the first replica on latency alone at those sizes.
- **Unmeasured replicas** start with a latency estimate of zero. Canceled copies raise the estimate until the first successful read. Before applying locality preference, Cachey gives unmeasured peers a latency floor equal to the first replica's estimate.

Cancellations and stalls can shift traffic away from a slowing replica before timeouts accumulate.

- **Canceled copies** at observed sizes raise the replica's cancellation excess toward the fraction by which elapsed time exceeded the scaled median. This keeps a slow large read's effect on small reads proportional. The excess decays with a 5-second half-life and eases on each normal success. Cancellations outside observed sizes have no effect. The first completed measurement resets the moving average, excess, and unmeasured latency.
- **Stalls** count when a copy reaches 4× its [timeout allowance](#timeout-allowance), which Cachey refines once headers announce the body length. When at least three copies on a replica are overdue, Cachey orders them by when they became overdue and uses the third copy's elapsed time as a floor for routing latency.

### Health and recovery probes

- **Failures** immediately deprioritize a replica and reset its recovery progress. These include backend errors, overload responses, and timeouts that outlast the copy's [timeout allowance](#timeout-allowance). Missing objects (`404`), unsatisfied ranges (`416`), invalid object state, cancellation, admission failures, and early timeouts leave health unchanged.
- **Recovery** requires 20 successful reads started after the latest failure.
- **Probes** can run when the selected primary is healthy and feasible. Cachey may probe a different replica that is deprioritized or has had no outcome for 30 seconds. Its 24–36 second backoff must have elapsed and it must have no active probe or copy. The first replica is always eligible under those conditions. Other replicas must also have a locality-adjusted median that could beat the current choice.
- **Probe safety** requires two immediate admission permits, one for the probe and one for a backup. If global capacity for either is unavailable, Cachey skips the probe and uses the healthy primary; when per-replica limits (`ReplicaLimits`) are enabled and only the healthy winner's per-replica budget is full, Cachey may still probe an idle peer without a pre-reserved backup (queueing on fallback only if the probe fails). Probes disable early hedges. A successful probe clears cancellation excess and can lower the moving average immediately. It raises the average at the normal rate and preserves existing latency history.

## Latency model

Each replica tracks the following size-aware latency models.

| Model | Measured interval | Keyed by |
|---|---|---|
| **First byte** | Request start through validated headers or buffered completion (including SDK retries) | Requested bytes |
| **Body** | Validated headers through end of body | Announced response bytes |
| **Request** | Request start through validated body (including SDK retries) | Requested bytes |

Some backends buffer a range before returning it, so first-byte latency can grow with the requested size. Page reads request a full page, while exact reads (`C0-Exact`) request only their range. When `C0-Object-Size` is provided, admission and the models count a read at the bytes the object holds within the range (what it will actually receive). Without it, page-read models reflect whatever response sizes pages return.

### Fitting and interpolation

- **Bands and medians:** observations are grouped into size bands 4× apart. Each band becomes a point at its weighted median size and weighted median latency, made nondecreasing across bands via pool-adjacent-violators (weighted mean). Predictions have a 1 ms floor.
- **Between and below bands:** medians interpolate linearly between adjacent band points and stay flat below the first band.
- **Above the last band:** medians extrapolate only where latency grows measurably with size, following the last segment's slope capped by both proportionality to size and the slope between the last band's lower and upper size halves. A lone band uses its halves, or—for the body model without split halves—a proportional transfer cost from 1 ms at zero bytes.
- **Tails (p95 and p99):** each band computes p95 and p99 from its own samples only, as quantiles of each sample's ratio to `max(interpolated_median(sample_size), band_median)`, multiplied by the band median. This prevents large sizes within a band, steps below it, or stalls in another band from inflating a band's tail. Tails interpolate linearly between bands and keep a constant ratio to the median beyond the last band.

Band quantiles are used instead of a single line because real object stores are not purely linear in size. For example, S3 Standard serves warm objects from cache (~30 ms first byte) while `age × size` stays under ~50 MiB·s and adds ~80 ms once cold regardless of size. Because small objects stay warm longer, the median steps up where cold reads become the majority; fitting one line across that step predicts seconds for 16 MiB reads, whereas band quantiles follow the step.

### Decay, sampling, training, and refits

- **Decay** has a 15-second half-life in model time. Model time advances by at most 150 ms per observation, so a half-life spans at least 100 observations under light traffic and idle replicas retain their history.
- **Retention** is capped at 1,024 samples per model. Unbiased priority sampling splits capacity evenly across active size bands. Samples expire when their weight drops below 0.4% of a new observation.
- **Training** uses the full latency of a validated buffered read for both the first-byte and request models. Only validated reads with reported headers train the body model. Unfinished copies that received headers train only the first-byte model. Other unfinished copies train none of the models, keeping canceled stalls from inflating the p99 used to detect them.
- **Refits** run at most once per second, or sooner when observation counts double. Each routing decision refits at most one replica on the 1-second cadence, choosing the one that has waited longest. Fitting 1,024 samples takes tens of microseconds under the replica's lock.

### Sparse-size behavior

Rarely read sizes have few samples and usually err toward hedging late: a lone slow read sets its band's median and tail until more reads arrive or it ages out, and sizes past the largest retained sample can be overstated if the last band sits just above a warm-to-cold step with a single size. Conversely, a band with only a few healthy reads has tails close to its median and can fire hedges on healthy reads (bounded by the hedge budget), including at cold start or in bands where 1%–5% of reads are cold (warm p95, cold p99).

## Deadlines, hedging, rescues, and retries

A download fetches one cache entry (a full page or an exact range). Its `download_timeout` covers admission, SDK retries, and body validation. Up to **3 copies** may run concurrently per download; the first validated response wins and cancels the rest.

Copies to the same replica share a single **replica deadline** starting at that replica's first admission (`min(replica_timeout, remaining_download_time)`), and its expiry counts against replica health at most once. Conclusive per-replica errors (`404` missing object, `416` unsatisfied range, or invalid object state) immediately cancel all remaining copies to that replica, releasing their admission capacity.

### Copy types

- **Early hedges:** at most one early hedge is launched per download, timed from the primary's request start (first-byte model at requested size) and then from header arrival (body model at announced size). If the header hedge is blocked by admission or budget, the body phase can still fire.
  - Delay is `min(p99, 1.25 × p95, 5 × median)`. Following p95 avoids hedging a bimodal slow mode above 5% of reads (such as S3 Standard cold objects, where a second copy waits on the same backend fetch), while the 5× median cap still rescues stalls above 5% of reads (cold reads are ~4× warm). Health, rescue, and retry decisions use uncapped p99.
  - Early hedges skip overloaded replicas, never wait for admission, and prefer an untried feasible peer. They can hedge against the primary replica if more than its [timeout allowance](#timeout-allowance) remains on the replica deadline. S3 limits early hedges to one SDK attempt.
- **Deadline rescues:** at download start, untried feasible replicas are given staggered launch delays (consuming up to two-thirds of `download_timeout`, plus a grace-timed backup when probing) so a stalled primary does not exhaust the download deadline. Non-overloaded rescues are pulled earlier when needed to finish before the deadline; overloaded rescues keep their staggered time. Each scheduled rescue carries its schedule-time feasibility budget (`download_timeout - after` when scheduled healthy, or `download_timeout` when scheduled overloaded) and re-checks fresh feasibility against that budget when its timer fires.
- **Fallbacks** go to the best untried replica after a retryable error, even if the replica was historically infeasible. Once all copies finish and no untried replica remains, Cachey may retry a `BodyStreaming` failure once on a failed replica with more than its [timeout allowance](#timeout-allowance) left. The retry needs immediate admission.

### Timeout allowance

The timeout allowance determines when a timeout counts against replica health, when a copy stalls (4× the allowance), how long to queue for admission, and whether a later copy to the same replica has enough time left.

- Each reached phase allows its uncapped p99, or half of `min(replica_share, replica_timeout)` when unmeasured (where `replica_share = download_timeout / replica_count`).
- Before both phases are measured, the request model's p99 at `max(requested_bytes, announced_body_bytes)`—falling back to `requested_bytes` if the larger size is beyond the model's reach—is a floor.
- Once both `first_byte` and `body` tails are measured, if `body.tail <= request.tail` (at `max(requested_bytes, announced_body_bytes)`), their sum is capped at `max(request.tail, first_byte.tail)`. This keeps anticorrelated or independent phase tails aligned with `request.tail` and `replica_timeout` and lets small announced bodies on page reads tighten below `request.tail`, while rare or extrapolated large bodies (`body.tail > request.tail`) preserve the full `first_byte.tail + body.tail` sum.

### Attempt budgets

Hedges and retries use separate budgets shared across all registered clients and their `Downloader` clones.

- **Hedges** start with one credit. Each successful download earns a fraction of a credit set by `--hedge-budget-percent` (or `RegisteredBackend::with_hedge_budget_percent` for a specific client). The default 5% earns one hedge per 20 successes. Cachey stores up to 16 credits and allows at most 16 active hedges globally and two per replica name across backends. Setting `--hedge-budget-percent 0` (or overriding a backend to `0`) disables early hedging while keeping fallback and deadline rescue active.
- **Retries** start with one credit and earn one per 10 successful downloads, up to 16 stored. Same-replica body retries and extra copies launched while all replicas are overloaded consume a credit.

## Limits and admission

| Server option | Default |
|---|---|
| `--replica-timeout-ms` | 5,000 ms per replica, per download |
| `--download-timeout-ms` | 10,000 ms per download |
| `--max-download-memory` | 1 GiB of reserved body bytes |
| `--max-response-memory` | Same as `--max-download-memory` (1 GiB by default) |
| `--high-priority-reserve-percent` | 25% reserved for `Priority::High` backends when both priority classes are registered |
| `--hedge-budget-percent` | 5% |

Rust callers configure service defaults and shared admission limits through `DownloadLimits` and `ResponseLimits`, and can configure per-backend overrides via `RegisteredBackend::with_replica_timeout`, `RegisteredBackend::with_download_timeout`, `RegisteredBackend::with_hedge_budget_percent`, `RegisteredBackend::with_replica_locality_margin`, `RegisteredBackend::with_replica_limits`, `RegisteredBackend::with_cache_tier`, and `RegisteredBackend::with_priority`.

### Capacity reservations

Each active copy reserves its expected bytes—16 MiB for a page read, or an exact range's length, clamped to `C0-Object-Size` when provided—separate from cache capacity and total process memory. By default, 64 full 16 MiB pages fit. Active copies are also capped at 1,024, so reads under 1 MiB reach the request cap before the memory cap. Admission trusts `C0-Object-Size`, so an understated size lets a read hold up to the rest of its range beyond its reservation.

When both `Priority::Normal` and `Priority::High` backends are registered, `Normal` downloads and HTTP responses are capped at `100% - high_priority_reserve_percent` of each budget while `High` requests can use up to `100%` (guaranteeing unstealable headroom for `High` while letting it burst into idle `Normal` capacity). Waiter queues and download wait-time estimators are tracked per priority, `High` waiters wake before `Normal`, and while any `High` waiter is queued, `Normal` yields (including fast-failing `Normal` single-page response misses with HTTP `503` so clients retry another pod rather than launching new backend downloads). When only one priority class is registered, it gets `100%` of capacity.

Active HTTP `GET` responses separately reserve body bytes under `--max-response-memory` until their frames finish writing or are cancelled, including responses backed by cached entries. Concurrent readers of the same entry share one reservation, small sub-range slices copy out instead of holding a full page, and multi-page streams reuse a per-stream reservation across pages. When response memory is exhausted, requests fail with HTTP `503` immediately or after waiting up to the response admission timeout (1 s in the CLI, or `ResponseLimits::admission_timeout` in Rust). `HEAD` requests and Rust `CacheyService::get` callers do not reserve response memory.

### Queueing policy

- **Immediate admission** is required for early hedges, body retries, and copies launched while all replicas are overloaded. They need a free permit or a recovery probe's reserved backup permit. Dropping a copy before it starts refunds its budget credit.
- **Strict FIFO queueing** serves waiters in arrival order per priority (`High` before `Normal`), preventing starvation of full 16 MiB page reads. Under same-priority byte saturation, smaller reads wait or shed behind queued pages; backends that need isolation from bulk page traffic should use `Priority::High`.
- **Wait estimation** observes active permits and waiter age directly rather than historical departures, so clustered waiter cancellations and timeouts cannot distort predictions.
  - Active measured copies carry the request model's observed median latency as their expected hold and its early-hedge delay as their overdue threshold (tolerating bimodal warm/cold reads without reacting to occasional prior blips). Pre-reserved standby permits (recovery backups and pre-credit immediate reservations) do not age until the fetch starts, while queued grants contribute live throughput immediately upon handoff and refresh their timing when execution starts. Unmeasured copies fall back to a per-priority moving average of completed unmeasured holds, or to the front waiter's age before any completion.
  - Expired front waiters are evicted eagerly so they never consume capacity or pin live waits, while retaining the longest timed-out wait since the last grant, completion, or clearing of overdue permits so eager eviction cannot hide an ongoing stall.
  - While healthy active permits remain on the bottleneck resource, predicted wait evaluates the shared cap and—for `Normal` requests—`Normal`'s reserve cap independently and takes their max, estimating request-slot waits from healthy request throughput and byte waits as the larger of healthy byte throughput and walking healthy permits in expected completion order (falling back to healthy byte throughput past the current wave). Whenever any active permit is overdue, predicted wait is floored at the current queue stall age (the larger of the front waiter's age and the retained timed-out wait).
  - When every active permit on the bottleneck resource is overdue, behavior splits by the cost of a false positive:
    - **Spill** (replica routing and per-replica queueing while another untried or requeue-eligible peer remains feasible) predicts the maximum of the oldest overdue permit's age, the queue stall age, and the nominal backlog wait, shifting traffic to healthy peers even with zero completions.
    - **Hard shedding** (the shared global queue and the final per-replica wait) predicts the larger of the queue stall age and the nominal backlog wait rather than shedding immediately, so recoverable sub-patience blips complete while—once active permits carry timing—sustained outages shed arrivals immediately once a waiter times out (before any model or baseline hold is observed, arrivals queue until their deadline).
  - Live healthy throughput recovers as soon as stalled permits finish. If repeated blips push more than 5% of recent reads into the tail, the request model's overdue threshold stays elevated (up to `5× median`) until healthy reads age them out.
- **Deadlines and standing queues:** copies can wait until `download_deadline - min(timeout_allowance, replica_timeout)`.
  - On the global queue, a queue younger than **100 ms** absorbs bursts up to that deadline. Once a queue ahead of an arrival has stood for **100 ms** or longer (or carries a retained timed-out wait of at least **100 ms** while overdue permits remain), new arrivals cap their wait at `max(min(timeout_allowance, replica_timeout), 100 ms)`. Any arrival whose predicted wait reaches its latest start time fails immediately with `AdmissionTimeout`.
  - Global admission failures end the attempt because all replicas share the global queue. If an untried fallback during widespread overload cannot get immediate admission, Cachey records `AdmissionTimeout` on that replica so an earlier `404` or `416` from another replica cannot surface a false miss or unsatisfied-range error.
- **Per-replica admission (`ReplicaLimits`)** acquires global and per-replica capacity without holding either while queued on the other, using FIFO queueing on the replica queue (falling back to global admission when global capacity is the bottleneck) without the 100 ms standing-queue truncation. While untried or requeue-eligible peers remain feasible, waits are capped at `max(allowance, 100 ms)` under the spill policy. If all feasible peers escape that pass, Cachey requeues once on the best replica by effective latency for up to `min(latest_start, max(allowance, 1 s))` under the hard-shedding policy. After a final wait times out, fallback admits only replicas with immediate capacity (recording `AdmissionTimeout` on any skipped untried replica). Per-replica `AdmissionTimeout` allows fallback with neutral health impact.

## Errors

- **S3 error classification** uses HTTP status and service error codes. HTTP `429`/`503` or `SlowDown`, `ServiceUnavailable`, and throttling codes signal overload (marking the replica overloaded for 1 second). Bare `404` or `416` responses without a more specific error code (for example, empty or non-XML bodies from S3-compatible stores or proxies) are treated as missing objects or unsatisfied ranges. On `416` / `InvalidRange`, Cachey extracts the object size from `Content-Range`, or infers `0` when `Content-Range` is absent on HTTP `416` for ranges starting at byte `0`.
- **HTTP responses** use `503` for admission timeouts and overload, `422` for objects or requests exceeding size/admission byte limits (`object_too_large` / `admission_exhausted`), `504` for timeouts, and `409` for conflicting object metadata or checksum mismatches detected before streaming starts.
- **Precedence:** backend errors take precedence over timeouts, admission failures, unsatisfied ranges, and missing objects. If unsettled replicas remain when retry budget or the download deadline runs out, partial `404` or `416` responses surface `503` or `504` instead of a conclusive miss or range error. Once response streaming to the client has started, errors terminate the body.
- **Ranges:** empty or reversed ranges are rejected before contacting any backend. Unsatisfied ranges (`416`) permit fallback across replicas; because transient and backend errors outrank `416`, out-of-range reads surface the peer's error (`500`, `503`, or `504`) while any peer fails, and report the largest object size seen across responses when `RangeNotSatisfied` is the final error.

## Metrics and headers

The `cachey_replica_*` series identify each replica by its `backend` and `replica` labels. For `cachey_hedges_total`, those labels identify the primary replica.

| Metric | Description |
|---|---|
| `cachey_replica_latency_seconds` | Request-model median or p99 (`quantile`) at `bytes` of 4 KiB, 64 KiB, 1 MiB, or 16 MiB |
| `cachey_replica_latency_model_bytes` | Largest read size retained by the request model |
| `cachey_replica_latency_predictions_total` | Training observations at sizes the current fit predicted |
| `cachey_replica_latency_predictions_exceeded_total` | Observations exceeding the predicted median (`quantile="0.5"`) or p99 (`quantile="0.99"`) |
| `cachey_replica_error_ratio` / `cachey_replica_consecutive_failures` | Backend health outcomes |
| `cachey_replica_deprioritized` | Whether the replica is currently deprioritized |
| `cachey_replica_inflight_requests` / `cachey_replica_inflight_requests_limit` | Active copies reserved against per-replica admission (per `backend`, `replica`, emitted when `ReplicaLimits` is enabled) and configured per-replica copy cap (per `backend`, emitted only when `max_inflight_requests` is set) |
| `cachey_replica_inflight_bytes` / `cachey_replica_inflight_limit_bytes` | Bytes (body plus overhead) reserved against per-replica admission (per `backend`, `replica`) and configured per-replica byte cap (per `backend`), emitted only when `max_inflight_bytes` is set |
| `cachey_replica_admission_waiting` | Copies currently queued waiting for per-replica admission (emitted only when `ReplicaLimits` is enabled) |
| `cachey_replica_hedge_delay_seconds` | Early hedge delay by `phase` (`first_byte` or `body`) and `bytes` |
| `cachey_hedges_total` | Started early hedges of successful downloads by `phase`, `target` (`primary` or `peer`), and `outcome` (`won` or `lost`) |
| `cachey_download_latency_seconds` | Successful download latency, including admission, retries, and fallback |
| `cachey_download_memory_bytes` | Current body bytes reserved by active object-storage downloads by `priority` (`normal` or `high`) |
| `cachey_download_memory_limit_bytes` | Effective download memory cap in bytes by `priority` (`normal` or `high`) |
| `cachey_first_chunk_latency_seconds` | Handler time to first chunk, including response-memory admission, cache lookup, and coalescing |
| `cachey_response_memory_bytes` | Current body bytes reserved by active HTTP responses by `priority` (`normal` or `high`) |
| `cachey_response_memory_limit_bytes` | Effective response memory cap in bytes by `priority` (`normal` or `high`) |
| `cachey_response_memory_waiting` | Current number of requests waiting for response memory by `priority` (`normal` or `high`) |
| `cachey_response_memory_waits_total` | Number of times a request queued waiting for response memory by `priority` (`normal` or `high`) |
| `cachey_fetch_requests_total` | Fetch requests by `kind`, `method`, and `status` (including `failed:{init\|later}:overloaded` and `failed:init:response_overloaded`) |

- **Latency metrics** report the request model (`phase="request"`). The first-byte and body models provide the delays in `cachey_replica_hedge_delay_seconds`. Both latency and hedge-delay gauges appear once the model has measurements and retain their last observed value per size band while `cachey_replica_latency_model_bytes` tracks the current largest retained sample. Latencies exclude transmission to the client.
- **Prediction accuracy** compares each training observation with the fit active when it arrives. Well-calibrated models have about 50% of observations above the median and 1% above p99. Sizes beyond the model's reach and unfinished copies past headers are excluded.
- **`DownloadOutput`** records the primary and winning replica indices (`primary_replica_idx` and `used_replica_idx`), whether copies overlapped (`hedged`, including rescues and probes), and any early `hedge` outcome. **`C0-Status`** reports the serving replica and cache status in a header for the first entry and HTTP/2 trailers for subsequent pages. HTTP/1.1 reports only the first entry.

See the [simulation harness](simulation/README.md) and [reference results](simulation/REFERENCE.md).
