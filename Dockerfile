# Build stage
FROM cgr.dev/chainguard/rust:latest AS builder

USER root

WORKDIR /build

# Optional jemalloc page size (log2). jemalloc defaults aarch64 Linux to 64 KiB pages; leave
# unset so published images stay portable across 4 KiB and 64 KiB ARM64 Linux kernels, or pass
# --build-arg JEMALLOC_SYS_WITH_LG_PAGE=12 when targeting 4 KiB hosts.
ARG JEMALLOC_SYS_WITH_LG_PAGE
# Enable background purging and shorter decay windows by default; runtime MALLOC_CONF overrides.
ARG JEMALLOC_SYS_WITH_MALLOC_CONF="background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0"

# Use Docker BuildKit cache mounts for faster builds
RUN --mount=type=bind,source=src,target=/build/src \
    --mount=type=bind,source=Cargo.toml,target=/build/Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=/build/Cargo.lock \
    --mount=type=cache,id=cachey-rust,sharing=locked,target=/build/target \
    --mount=type=cache,sharing=locked,target=/usr/local/cargo/registry \
    --mount=type=cache,sharing=locked,target=/usr/local/cargo/git \
    if [ -z "${JEMALLOC_SYS_WITH_LG_PAGE:-}" ]; then unset JEMALLOC_SYS_WITH_LG_PAGE; fi && \
    cargo build --locked --release --bin server --features jemalloc

# Copy the binary from the cache volume
RUN --mount=type=cache,id=cachey-rust,sharing=locked,target=/cache \
    mkdir -p /build/target/release/ && \
    cp /cache/release/server /build/target/release/server

# Debug runtime - ubuntu with shell access
# Build with: docker build --target debug .
FROM ubuntu:latest AS debug

RUN apt-get update && \
    apt-get install -y ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /build/target/release/server /app/cachey

ENTRYPOINT ["./cachey"]

# Production runtime (default) - minimal distroless image
FROM gcr.io/distroless/cc-debian13 AS runtime

WORKDIR /app

# Copy the binary from builder stage
COPY --from=builder /build/target/release/server /app/cachey

ENTRYPOINT ["./cachey"]
