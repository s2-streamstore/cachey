# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.3](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.4.2...cachey-client-v0.4.3) - 2026-12-31

### Other

- avoid HPACK dynamic-table churn on per-fetch headers ([#309](https://github.com/s2-streamstore/cachey/pull/309))

## [0.4.2](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.4.1...cachey-client-v0.4.2) - 2026-12-30

### Other

- updated the following local packages: cachey-common

## [0.4.1](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.4.0...cachey-client-v0.4.1) - 2026-12-29

### Fixed

- *(client)* scope pool slot load accounting to connection generation ([#303](https://github.com/s2-streamstore/cachey/pull/303))

## [0.4.0](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.3.1...cachey-client-v0.4.0) - 2026-12-28

### Added

- [**breaking**] add custom connector, optional server features, and DST suite ([#296](https://github.com/s2-streamstore/cachey/pull/296))
- damped weighted rendezvous routing and streaming ingress accounting ([#295](https://github.com/s2-streamstore/cachey/pull/295))

## [0.3.1](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.3.0...cachey-client-v0.3.1) - 2026-12-25

### Other

- update Cargo.toml dependencies

## [0.3.0](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.2.0...cachey-client-v0.3.0) - 2026-12-23

### Added

- *(metrics)* [**breaking**] add replica limit gauges, export HISTOGRAMS, and polish recorder setup ([#283](https://github.com/s2-streamstore/cachey/pull/283))

## [0.2.0](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.1.1...cachey-client-v0.2.0) - 2026-12-23

### Other

- centralize dependencies in workspace.dependencies ([#281](https://github.com/s2-streamstore/cachey/pull/281))
- [**breaking**] replace compact_str with smol_str and inline small hot-path collections ([#279](https://github.com/s2-streamstore/cachey/pull/279))

## [0.1.1](https://github.com/s2-streamstore/cachey/compare/cachey-client-v0.1.0...cachey-client-v0.1.1) - 2026-12-23

### Fixed

- *(client)* always route /stats probes over the high-priority pool ([#277](https://github.com/s2-streamstore/cachey/pull/277))
