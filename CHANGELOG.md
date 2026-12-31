# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.24.2](https://github.com/s2-streamstore/cachey/compare/0.24.1...0.24.2) - 2026-12-31

### Other

- avoid HPACK dynamic-table churn on per-fetch headers ([#309](https://github.com/s2-streamstore/cachey/pull/309))

## [0.24.1](https://github.com/s2-streamstore/cachey/compare/0.24.0...0.24.1) - 2026-12-30

### Other

- *(server)* cut per-request tracing, S3 config override, and header formatting overhead ([#307](https://github.com/s2-streamstore/cachey/pull/307))
- enable mimalloc no_thp feature by default ([#305](https://github.com/s2-streamstore/cachey/pull/305))

## [0.24.0](https://github.com/s2-streamstore/cachey/compare/0.23.0...0.24.0) - 2026-12-28

### Added

- [**breaking**] add custom connector, optional server features, and DST suite ([#296](https://github.com/s2-streamstore/cachey/pull/296))
- damped weighted rendezvous routing and streaming ingress accounting ([#295](https://github.com/s2-streamstore/cachey/pull/295))

## [0.23.0](https://github.com/s2-streamstore/cachey/compare/0.22.2...0.23.0) - 2026-12-26

### Added

- [**breaking**] replace jemalloc with mimalloc and add allocator metrics ([#293](https://github.com/s2-streamstore/cachey/pull/293))

## [0.22.2](https://github.com/s2-streamstore/cachey/compare/0.22.1...0.22.2) - 2026-12-25

### Added

- *(object_store)* add per-backend replica locality margin ([#291](https://github.com/s2-streamstore/cachey/pull/291))

## [0.22.1](https://github.com/s2-streamstore/cachey/compare/0.22.0...0.22.1) - 2026-12-25

### Fixed

- *(object_store)* redesign admission control with present-state wait model ([#288](https://github.com/s2-streamstore/cachey/pull/288))

## [0.22.0](https://github.com/s2-streamstore/cachey/compare/0.21.0...0.22.0) - 2026-12-23

### Added

- *(metrics)* [**breaking**] add replica limit gauges, export HISTOGRAMS, and polish recorder setup ([#283](https://github.com/s2-streamstore/cachey/pull/283))

## [0.21.0](https://github.com/s2-streamstore/cachey/compare/0.20.1...0.21.0) - 2026-12-23

### Added

- *(object_store)* [**breaking**] add MapError and verified checksums, stop 416 masking peer failures ([#282](https://github.com/s2-streamstore/cachey/pull/282))

### Other

- centralize dependencies in workspace.dependencies ([#281](https://github.com/s2-streamstore/cachey/pull/281))
- [**breaking**] replace compact_str with smol_str and inline small hot-path collections ([#279](https://github.com/s2-streamstore/cachey/pull/279))

## [0.20.1](https://github.com/s2-streamstore/cachey/compare/0.20.0...0.20.1) - 2026-12-23

### Added

- split workspace into common, server, and client crates ([#272](https://github.com/s2-streamstore/cachey/pull/272))

## [0.20.0](https://github.com/s2-streamstore/cachey/compare/0.19.0...0.20.0) - 2026-12-23

### Added

- [**breaking**] add backend prepare_request, per-replica admission, and metrics facade ([#271](https://github.com/s2-streamstore/cachey/pull/271))

## [0.19.0](https://github.com/s2-streamstore/cachey/compare/0.18.0...0.19.0) - 2026-12-22

### Added

- [**breaking**] add extensible whole-object C0-Checksum validation and forward object size to ReadRequest ([#264](https://github.com/s2-streamstore/cachey/pull/264))

## [0.18.0](https://github.com/s2-streamstore/cachey/compare/0.17.0...0.18.0) - 2026-12-21

### Added

- [**breaking**] add optional cache TTL and encrypt ephemeral disk cache ([#263](https://github.com/s2-streamstore/cachey/pull/263))

### Other

- *(cache)* remove legacy foyer disk cache cleanup ([#261](https://github.com/s2-streamstore/cachey/pull/261))

## [0.17.0](https://github.com/s2-streamstore/cachey/compare/0.16.0...0.17.0) - 2026-12-20

### Added

- [**breaking**] replace foyer with native partitioned hybrid cache ([#259](https://github.com/s2-streamstore/cachey/pull/259))

## [0.16.0](https://github.com/s2-streamstore/cachey/compare/0.15.0...0.16.0) - 2026-12-20

### Added

- [**breaking**] isolate backend priorities and RAM-only cache tiering ([#257](https://github.com/s2-streamstore/cachey/pull/257))

## [0.15.0](https://github.com/s2-streamstore/cachey/compare/0.14.2...0.15.0) - 2026-12-19

### Added

- [**breaking**] bound in-flight HTTP response memory ([#254](https://github.com/s2-streamstore/cachey/pull/254))

### Other

- *(deps)* upgrade eligible Rust dependencies ([#256](https://github.com/s2-streamstore/cachey/pull/256))

## [0.14.2](https://github.com/s2-streamstore/cachey/compare/0.14.1...0.14.2) - 2026-12-17

### Added

- support per-backend download timeout and hedge budget overrides ([#249](https://github.com/s2-streamstore/cachey/pull/249))

### Fixed

- *(object_store)* cap admission queueing allowance at replica timeout ([#253](https://github.com/s2-streamstore/cachey/pull/253))

## [0.14.1](https://github.com/s2-streamstore/cachey/compare/0.14.0...0.14.1) - 2026-12-14

### Fixed

- train body hedge delays only on streaming reads ([#247](https://github.com/s2-streamstore/cachey/pull/247))

## [0.14.0](https://github.com/s2-streamstore/cachey/compare/0.13.8...0.14.0) - 2026-12-14

### Added

- [**breaking**] support named storage clients and replica selection ([#245](https://github.com/s2-streamstore/cachey/pull/245))

### Fixed

- *(server)* keep HTTP/2 connections alive across cancelled prefetch batches ([#243](https://github.com/s2-streamstore/cachey/pull/243))

### Other

- *(deps)* upgrade eligible Rust dependencies ([#246](https://github.com/s2-streamstore/cachey/pull/246))

## [0.13.8](https://github.com/s2-streamstore/cachey/compare/0.13.7...0.13.8) - 2026-12-05

### Fixed

- *(service)* record single-chunk egress only when response body is polled ([#241](https://github.com/s2-streamstore/cachey/pull/241))
- *(object_store)* refund unstarted attempt credits and gate hedge outcomes ([#240](https://github.com/s2-streamstore/cachey/pull/240))

### Other

- *(deps)* upgrade dependencies ([#242](https://github.com/s2-streamstore/cachey/pull/242))
- drop nightly Cargo cooldown requirement and soften Cargo.lock guidance ([#237](https://github.com/s2-streamstore/cachey/pull/237))
- pin rust-dependency-cooldown workflow to commit SHA ([#236](https://github.com/s2-streamstore/cachey/pull/236))
- use shared rust-dependency-cooldown workflow ([#234](https://github.com/s2-streamstore/cachey/pull/234))

## [0.13.7](https://github.com/s2-streamstore/cachey/compare/0.13.6...0.13.7) - 2026-11-23

### Other

- *(deps)* upgrade dependencies and fix RUSTSEC-2026-0592 ([#233](https://github.com/s2-streamstore/cachey/pull/233))
- *(server)* tune HTTP/2 settings, single-chunk response framing, and disk decode ([#231](https://github.com/s2-streamstore/cachey/pull/231))

## [0.13.6](https://github.com/s2-streamstore/cachey/compare/0.13.5...0.13.6) - 2026-11-20

### Fixed

- *(service)* reject objects exceeding MAX_OBJECT_SIZE ([#230](https://github.com/s2-streamstore/cachey/pull/230))
- *(object_store)* re-validate rescues, cap timeout allowance, and require admission for overload copies ([#229](https://github.com/s2-streamstore/cachey/pull/229))
- *(service)* bound max_attempts in C0-Config and retry overrides ([#228](https://github.com/s2-streamstore/cachey/pull/228))

### Other

- *(deps)* upgrade dependencies ([#226](https://github.com/s2-streamstore/cachey/pull/226))

## [0.13.5](https://github.com/s2-streamstore/cachey/compare/0.13.4...0.13.5) - 2026-11-13

### Added

- *(server)* log accept errors and enable TCP keepalive ([#221](https://github.com/s2-streamstore/cachey/pull/221))

### Fixed

- *(server)* set TCP_NODELAY on accepted connections ([#218](https://github.com/s2-streamstore/cachey/pull/218))

### Other

- *(deps)* upgrade dependencies ([#220](https://github.com/s2-streamstore/cachey/pull/220))

## [0.13.4](https://github.com/s2-streamstore/cachey/compare/0.13.3...0.13.4) - 2026-11-05

### Fixed

- *(service)* escape object keys in the fetch request log ([#214](https://github.com/s2-streamstore/cachey/pull/214))
- *(object_store)* gate the rescue deadline clamp on the rescue's own bucket ([#213](https://github.com/s2-streamstore/cachey/pull/213))

### Other

- *(deps)* upgrade dependencies ([#215](https://github.com/s2-streamstore/cachey/pull/215))

## [0.13.3](https://github.com/s2-streamstore/cachey/compare/0.13.2...0.13.3) - 2026-11-03

### Fixed

- *(object_store)* leave the routing factor alone on a probe at an unobserved size ([#209](https://github.com/s2-streamstore/cachey/pull/209))

## [0.13.2](https://github.com/s2-streamstore/cachey/compare/0.13.1...0.13.2) - 2026-10-29

### Added

- *(service)* resolve millisecond latencies in download and first chunk histograms ([#207](https://github.com/s2-streamstore/cachey/pull/207))
- *(service)* report hedge delays in place of raw phase latency ([#206](https://github.com/s2-streamstore/cachey/pull/206))

### Fixed

- *(object_store)* probe a stale first bucket before it has a median ([#204](https://github.com/s2-streamstore/cachey/pull/204))

## [0.13.1](https://github.com/s2-streamstore/cachey/compare/0.13.0...0.13.1) - 2026-10-28

### Added

- *(service)* report bucket latency at fixed read sizes ([#201](https://github.com/s2-streamstore/cachey/pull/201))

## [0.13.0](https://github.com/s2-streamstore/cachey/compare/0.12.1...0.13.0) - 2026-10-28

### Added

- *(object_store)* report early hedge outcomes ([#194](https://github.com/s2-streamstore/cachey/pull/194))
- *(object_store)* [**breaking**] model latency by size band ([#192](https://github.com/s2-streamstore/cachey/pull/192))

### Fixed

- *(object_store)* recognise bare 404 and 416 responses ([#200](https://github.com/s2-streamstore/cachey/pull/200))

### Other

- use Chainguard Rust for cachey ([#195](https://github.com/s2-streamstore/cachey/pull/195))
- give each test client its own SDK retry partition ([#199](https://github.com/s2-streamstore/cachey/pull/199))

## [0.12.1](https://github.com/s2-streamstore/cachey/compare/0.12.0...0.12.1) - 2026-10-27

### Other

- *(deps)* upgrade dependencies and shorten cooldown to three days ([#189](https://github.com/s2-streamstore/cachey/pull/189))
- restore upstream Rust builder ([#190](https://github.com/s2-streamstore/cachey/pull/190))

## [0.12.0](https://github.com/s2-streamstore/cachey/compare/0.11.4...0.12.0) - 2026-10-27

### Added

- [**breaking**] cache exact byte ranges with C0-Exact ([#169](https://github.com/s2-streamstore/cachey/pull/169))
- *(object_store)* [**breaking**] size-aware latency model for replica reads ([#182](https://github.com/s2-streamstore/cachey/pull/182))

### Fixed

- *(service)* count egress only for body bytes sent ([#188](https://github.com/s2-streamstore/cachey/pull/188))
- *(object_store)* treat HTTP 429 and 503 as backend overload ([#187](https://github.com/s2-streamstore/cachey/pull/187))
- *(cache)* [**breaking**] size foyer's write buffer and blocks for full pages ([#186](https://github.com/s2-streamstore/cachey/pull/186))
- *(deps)* resolve cargo-deny advisories for ctutils and zstd ([#185](https://github.com/s2-streamstore/cachey/pull/185))

### Other

- harden release workflow with trusted publishing ([#180](https://github.com/s2-streamstore/cachey/pull/180))
- *(deps)* upgrade dependencies and fix webpki advisories ([#179](https://github.com/s2-streamstore/cachey/pull/179))
- *(simulation)* organize fixtures by backend and model time before headers ([#177](https://github.com/s2-streamstore/cachey/pull/177))
- *(simulation)* model mixed response sizes and resolve same-tick ties ([#173](https://github.com/s2-streamstore/cachey/pull/173))
- *(metrics)* [**breaking**] follow Prometheus naming conventions ([#172](https://github.com/s2-streamstore/cachey/pull/172))

## [0.11.4](https://github.com/s2-streamstore/cachey/compare/0.11.3...0.11.4) - 2026-10-17

### Other

- *(deps)* upgrade dependencies and move cooldown gate in-repo ([#170](https://github.com/s2-streamstore/cachey/pull/170))
- *(types)* remove unused FromStr and IntoIterator impls ([#157](https://github.com/s2-streamstore/cachey/pull/157))

## [0.11.3](https://github.com/s2-streamstore/cachey/compare/0.11.2...0.11.3) - 2026-09-29

### Fixed

- *(downloader)* preserve object sizes across replica failures ([#155](https://github.com/s2-streamstore/cachey/pull/155))

## [0.11.2](https://github.com/s2-streamstore/cachey/compare/0.11.1...0.11.2) - 2026-09-26

### Fixed

- *(downloader)* fall back on unsatisfied replica ranges ([#150](https://github.com/s2-streamstore/cachey/pull/150))

### Other

- *(deps)* upgrade dependencies within seven-day cooldown ([#152](https://github.com/s2-streamstore/cachey/pull/152))

## [0.11.1](https://github.com/s2-streamstore/cachey/compare/0.11.0...0.11.1) - 2026-09-16

### Fixed

- *(downloader)* preserve backend errors across fallback timeouts ([#147](https://github.com/s2-streamstore/cachey/pull/147))

### Other

- adopt dependency cooldown security exceptions ([#149](https://github.com/s2-streamstore/cachey/pull/149))
- clarify HTTP/2 requirement for per-page trailers

## [0.11.0](https://github.com/s2-streamstore/cachey/compare/0.10.15...0.11.0) - 2026-09-09

### Fixed

- allow reads from the final addressable page ([#140](https://github.com/s2-streamstore/cachey/pull/140))
- [**breaking**] prioritize replica availability and bound downloads ([#139](https://github.com/s2-streamstore/cachey/pull/139))

### Other

- *(deps)* update dependencies within seven-day cooldown ([#141](https://github.com/s2-streamstore/cachey/pull/141))
- add Rust dependency cooldown gate ([#135](https://github.com/s2-streamstore/cachey/pull/135))

## [0.10.15](https://github.com/s2-streamstore/cachey/compare/0.10.14...0.10.15) - 2026-08-22

### Other

- dep upgrades ([#134](https://github.com/s2-streamstore/cachey/pull/134))
- pin GitHub Actions ([#131](https://github.com/s2-streamstore/cachey/pull/131))

## [0.10.14](https://github.com/s2-streamstore/cachey/compare/0.10.13...0.10.14) - 2026-07-29

### Fixed

- clippy useless_borrows_in_formatting warnings ([#129](https://github.com/s2-streamstore/cachey/pull/129))

### Other

- use Minimus Rust builder ([#128](https://github.com/s2-streamstore/cachey/pull/128))

## [0.10.13](https://github.com/s2-streamstore/cachey/compare/0.10.12...0.10.13) - 2026-07-09

### Other

- dep updates ([#125](https://github.com/s2-streamstore/cachey/pull/125))

## [0.10.12](https://github.com/s2-streamstore/cachey/compare/0.10.11...0.10.12) - 2026-06-19

### Other

- dep updates ([#123](https://github.com/s2-streamstore/cachey/pull/123))

## [0.10.11](https://github.com/s2-streamstore/cachey/compare/0.10.10...0.10.11) - 2026-06-10

### Fixed

- rank unknown buckets by client position ([#121](https://github.com/s2-streamstore/cachey/pull/121))

## [0.10.10](https://github.com/s2-streamstore/cachey/compare/0.10.9...0.10.10) - 2026-06-05

### Added

- support `force_path_style` S3 config override  ([#118](https://github.com/s2-streamstore/cachey/pull/118))

## [0.10.9](https://github.com/s2-streamstore/cachey/compare/0.10.8...0.10.9) - 2026-05-28

### Other

- minor dep updates ([#117](https://github.com/s2-streamstore/cachey/pull/117))
- add cargo-deny check and ring ban to agent instructions ([#115](https://github.com/s2-streamstore/cachey/pull/115))
- ban ring dependency ([#113](https://github.com/s2-streamstore/cachey/pull/113))

## [0.10.8](https://github.com/s2-streamstore/cachey/compare/0.10.7...0.10.8) - 2026-05-10

### Fixed

- wait for hedged streaming peer ([#110](https://github.com/s2-streamstore/cachey/pull/110))

### Other

- dep updates ([#112](https://github.com/s2-streamstore/cachey/pull/112))

## [0.10.7](https://github.com/s2-streamstore/cachey/compare/0.10.6...0.10.7) - 2026-04-26

### Other

- dep updates ([#108](https://github.com/s2-streamstore/cachey/pull/108))
- replace `MinIO` w/ `RustFS` ([#106](https://github.com/s2-streamstore/cachey/pull/106))
- address clippy lints ([#107](https://github.com/s2-streamstore/cachey/pull/107))
- upgrade and SHA-pin GitHub Actions dependencies ([#104](https://github.com/s2-streamstore/cachey/pull/104))

## [0.10.6](https://github.com/s2-streamstore/cachey/compare/0.10.5...0.10.6) - 2026-03-29

### Fixed

- return 416 for invalid S3 ranges ([#102](https://github.com/s2-streamstore/cachey/pull/102))
- reject oversized Content-Range responses ([#101](https://github.com/s2-streamstore/cachey/pull/101))
- reset circuit breaker failures after recovery ([#100](https://github.com/s2-streamstore/cachey/pull/100))
- refresh latency snapshot at threshold boundary ([#99](https://github.com/s2-streamstore/cachey/pull/99))

## [0.10.5](https://github.com/s2-streamstore/cachey/compare/0.10.4...0.10.5) - 2026-03-12

### Fixed

- record fetch success metrics for ranged GETs ([#93](https://github.com/s2-streamstore/cachey/pull/93))

### Other

- dep updates
- update license file

## [0.10.4](https://github.com/s2-streamstore/cachey/compare/0.10.3...0.10.4) - 2026-02-28

### Fixed

- *(object-store)* make bucket error-rate respond to successes ([#89](https://github.com/s2-streamstore/cachey/pull/89))

### Other

- dep updates + future size fix for clippy ([#91](https://github.com/s2-streamstore/cachey/pull/91))

## [0.10.3](https://github.com/s2-streamstore/cachey/compare/0.10.2...0.10.3) - 2026-02-20

### Fixed

- *(types)* reject control characters in bucket names ([#84](https://github.com/s2-streamstore/cachey/pull/84))
- *(object_store)* merge per-request timeout and retry overrides ([#85](https://github.com/s2-streamstore/cachey/pull/85))
- classify coalesced cache misses in PageGetExecutor ([#82](https://github.com/s2-streamstore/cachey/pull/82))

## [0.10.2](https://github.com/s2-streamstore/cachey/compare/0.10.1...0.10.2) - 2026-02-19

### Fixed

- *(ci)* use buildx imagetools for multi-arch manifest creation ([#79](https://github.com/s2-streamstore/cachey/pull/79))

### Other

- add conventional commit check for PR titles ([#81](https://github.com/s2-streamstore/cachey/pull/81))

## [0.10.1](https://github.com/s2-streamstore/cachey/compare/0.10.0...0.10.1) - 2026-02-19

### Fixed

- *(throughput)* use fractional lookback divisor ([#78](https://github.com/s2-streamstore/cachey/pull/78))
- *(object_store)* prioritize client-ordered buckets and correct decay ([#76](https://github.com/s2-streamstore/cachey/pull/76))

## [0.10.0](https://github.com/s2-streamstore/cachey/compare/0.9.3...0.10.0) - 2026-02-19

### Added

- [**breaking**] use default eviction policy ([#73](https://github.com/s2-streamstore/cachey/pull/73))

### Fixed

- *(downloader)* record bucket success after response validation ([#75](https://github.com/s2-streamstore/cachey/pull/75))

## [0.9.3](https://github.com/s2-streamstore/cachey/compare/0.9.2...0.9.3) - 2026-02-01

### Other

- enable pedantic clippy lints ([#50](https://github.com/s2-streamstore/cachey/pull/50))

## [0.9.2](https://github.com/s2-streamstore/cachey/compare/0.9.1...0.9.2) - 2026-02-01

### Fixed

- avoid panic when range starts past object end ([#61](https://github.com/s2-streamstore/cachey/pull/61))
- *(downloader)* keep hedge alive through body download ([#65](https://github.com/s2-streamstore/cachey/pull/65))
- make Prometheus metrics registry opt-in ([#64](https://github.com/s2-streamstore/cachey/pull/64))
- validate ObjectKind/ObjectKey during deserialization ([#62](https://github.com/s2-streamstore/cachey/pull/62))

### Other

- remove manual release commands from Justfile

## [0.9.1](https://github.com/s2-streamstore/cachey/compare/0.9.0...0.9.1) - 2026-01-31

### Fixed

- simplify sliding throughput bps ([#58](https://github.com/s2-streamstore/cachey/pull/58))

### Other

- setup release-plz for automated releases ([#59](https://github.com/s2-streamstore/cachey/pull/59))
