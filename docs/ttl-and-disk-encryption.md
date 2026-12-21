# Cache TTL and disk encryption

Cachey supports an optional retention limit (`--ttl <duration>`, `CacheConfig::ttl`, disabled by default) and unconditionally encrypts its ephemeral disk cache with AES-256-GCM.

The design optimizes for small, auditable code and O(1) cryptographic erasure at hour-scale TTLs (such as `24h`) rather than per-entry timers or complex in-flight revocation machinery.

## Coarse-epoch TTL

When TTL is enabled (minimum `1s`), expiration is tracked in coarse time epochs rather than per-entry timestamps:

- **Fetch-start anchoring:** Each entry is stamped with the current epoch when a backend fetch starts. That epoch is preserved across memory eviction, disk writes, disk-to-memory promotion, and second-chance disk reinsertion—promotions and reinsertions never extend an entry's TTL.
- **Early retirement margin:** Epochs expire ahead of the configured hard TTL so periodic cleanup and in-flight operations finish before the deadline:
  - `sweep_interval = clamp(ttl / 20, 50ms, 1s)`
  - `retirement_margin = clamp(ttl / 16, 2 × sweep_interval, 5m)`
  - `effective_ttl = ttl - retirement_margin`
  - `epoch_ms = max(effective_ttl / 64, 1ms)`
- **Usable lifetime:** An entry expires at the start of its epoch plus `effective_ttl`, giving a usable lifetime between `effective_ttl - epoch_ms` and `effective_ttl`. At `--ttl 24h`, `retirement_margin` is 5 minutes, `sweep_interval` is 1 second, and `epoch_ms` is ~22 minutes 25 seconds, so entries live ~23h 32m to 23h 55m.
- **Slow backend fetches:** A download that finishes after its fetch-start epoch has already retired is still returned to its caller (and any coalesced waiters), but is not cached in memory.

## Disk encryption

The ephemeral disk cache always encrypts entries with AES-256-GCM, whether or not `--ttl` is configured. Authenticated encryption provides both confidentiality and integrity in a single on-disk format rather than maintaining a separate checksummed plaintext format.

- **Confidentiality:** Each entry encrypts its header metadata (kind, object key, replica, range, timestamps) and payload in place before writing to the ring file; the unencrypted outer header carries only the format magic, region generation, key ID (the coarse fetch epoch when TTL is enabled), nonce, and authentication tag. Plaintext never reaches the disk file or OS page cache, and failed encryptions zeroize the staging buffer.
- **Integrity and slot binding:** Associated data binds the entry's format magic, physical slot coordinates (region, generation, offset), and encoded length. Corruption or slot relocation fails authentication and removes the index entry.
- **Keys and nonces:** Each key pairs a random 256-bit AES key and 4-byte nonce prefix with an 8-byte monotonic counter, capped at `2^32` encryptions per key.
  - **TTL enabled:** One key per epoch. Key creation re-checks epoch liveness under the key-ring write lock, so an expired epoch can never be re-keyed. Dropping an expired key cleanses the underlying AEAD key schedule on free, making all ciphertext from that epoch permanently unrecoverable in O(1) time.
  - **TTL disabled:** A 2-slot rotating key ring (`[previous, current]`) rotates at `2^32` encryptions as a conservative counter-based limit so long-running instances never exhaust a key or stall disk writes. Entries encrypted under keys older than the 2-slot window are treated as expired misses.
- **Write freshness:** Disk writes skip already-expired evictions, allow fresher epochs to overwrite older or expired resident entries, prevent older epochs from second-chance reinserting over fresher ones, and guard both staging and index publication so out-of-order queued evictions cannot overwrite or displace a live fresher entry.

## Background cleanup

When TTL is enabled, a dedicated sweeper thread runs every `sweep_interval`:

1. **Destroy expired disk keys first** (O(1) removal after in-flight disk crypto releases its read lock; key destruction happens outside the lock).
2. **Purge due memory shards second**, skipping shards whose tracked minimum epoch is still live. Each due shard removes expired entries, compacts its eviction queues so expired object keys are released promptly, and drops purged payloads outside the shard write lock.
3. **Fail closed on panic:** If the sweeper or disk writer thread panics while TTL is enabled, the process aborts rather than silently retaining expired memory, queued plaintext, or encryption keys.

## Deliberate tradeoffs

These simplifications are intentional and should be weighed carefully before adding complexity:

- **Trust the retirement margin for in-flight handoffs and queued writes:** Disk reads check expiration before queueing, before disk I/O, and before/after decryption, and time out after 2 seconds. Cachey intentionally does not re-check expiration after a disk read returns, add expiry/retry loops to singleflight fan-out, or sweep the bounded disk write queue independently of the writer thread (expired queued entries are dropped when popped before encryption). For hour-scale production TTLs, the 5-minute retirement margin provides ample headroom; the 1-second CLI minimum exists primarily for testing.
- **Crypto-shredding is disk erasure:** Once an epoch key is destroyed, ciphertext on the preallocated ring file is unrecoverable, and the in-RAM disk index holds only 128-bit hashes and slot locations (no plaintext keys or payloads). Cachey does not proactively scan or reclaim expired regions on disk; stale index entries and disk space are reclaimed lazily on read or normal ring rollover. Disk entry and byte gauges therefore include shredded entries until reclaimed.
- **Synchronized epoch expiry:** All entries fetched within the same epoch (~22 minutes at `24h`) expire together. After a cold restart, a hot set warmed in one epoch expires as a batch on the next TTL boundary; download admission limits bound the resulting refetch concurrency.
- **Simple full-shard memory sweeps:** Due memory shards scan their entry map and compact eviction queues under the shard write lock once per expiring epoch rather than maintaining slot tables or per-entry expiry heaps. For Cachey's primary 16 MiB page workload, each shard holds tens of entries and sweeps are negligible. On dense small-object workloads, pause duration scales with shard entry count (tens of milliseconds at 100k–500k entries per shard); with very short TTLs, long sweeps run more frequently and can also cut into the retirement margin before the next disk-key purge tick on the shared sweeper thread.
- **Process-monotonic clock:** Expiration uses a process-monotonic clock that excludes host/VM suspend time on Linux (`CLOCK_MONOTONIC`). This assumes continuously running server processes rather than hibernated hosts.
- **No per-epoch subkey rotation under TTL:** Exhausting `2^32` disk writes within a single epoch (only reachable with ~year-scale TTLs at thousands of small writes per second) logs a warning and skips disk persistence rather than adding subkey rotation.
- **Minimal metrics surface:** Expired disk reads and writes are reported via `outcome="expired"` on existing disk metrics; no separate memory-expiration or key-count Prometheus metrics are exported.

## Operational assumptions

Strict retention relies on the host environment as well as Cachey itself:

- **Swap and core dumps:** Dropping memory entries and cleansing key schedules does not wipe freed allocator pages, host swap, or core dumps. Disable or encrypt swap and core dumps on hosts requiring strict data retention.
- **Process scheduling and I/O stalls:** The process must not be paused, suspended, or disk-write-backlogged longer than the retirement margin (5 minutes for TTLs >= 80 minutes), and backend download timeouts should stay well below the configured TTL.
- **In-flight HTTP responses:** Bytes already handed to active HTTP responses or kernel socket buffers are outside cache retention control once sent.
