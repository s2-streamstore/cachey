# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2](https://github.com/s2-streamstore/cachey/compare/cachey-common-v0.2.1...cachey-common-v0.2.2) - 2026-12-30

### Other

- *(server)* cut per-request tracing, S3 config override, and header formatting overhead ([#307](https://github.com/s2-streamstore/cachey/pull/307))

## [0.2.1](https://github.com/s2-streamstore/cachey/compare/cachey-common-v0.2.0...cachey-common-v0.2.1) - 2026-12-25

### Other

- update Cargo.toml dependencies

## [0.2.0](https://github.com/s2-streamstore/cachey/compare/cachey-common-v0.1.0...cachey-common-v0.2.0) - 2026-12-23

### Other

- centralize dependencies in workspace.dependencies ([#281](https://github.com/s2-streamstore/cachey/pull/281))
- [**breaking**] replace compact_str with smol_str and inline small hot-path collections ([#279](https://github.com/s2-streamstore/cachey/pull/279))
