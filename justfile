# List available commands
default:
    @just --list

# Build the server binary
build:
    cargo build --locked --release -p cachey --bin server

# Run clippy linter
clippy:
    cargo clippy --locked --workspace --all-features --all-targets -- -D warnings --allow deprecated

# Ensure cargo-deny is installed
_ensure-deny:
    @cargo deny --version > /dev/null 2>&1 || (echo "cargo-deny is required; run: brew install cargo-deny" && exit 1)

# Run cargo-deny checks
deny *args: _ensure-deny
    cargo deny check {{args}}

# Format code with rustfmt
fmt:
    cargo +nightly fmt

# Run tests with nextest
test:
    cargo nextest run --locked --workspace --all-features

# Run deterministic simulation tests (isolated no-default-features graph)
dst:
    cargo nextest run --locked -p cachey-dst --no-capture

# Reproduce a single DST seed (test: randomized_cluster_chaos or scripted_cluster_scenarios)
dst-seed seed test="randomized_cluster_chaos" rounds="16":
    CACHEY_DST_SEED={{seed}} CACHEY_DST_CHAOS_ROUNDS={{rounds}} cargo test --locked -p cachey-dst --test cluster_dst -- --exact {{test}} --nocapture

# Run a multi-seed release DST chaos soak locally
dst-soak count="50" rounds="50" replay_checks="3":
    CACHEY_DST_COUNT={{count}} CACHEY_DST_CHAOS_ROUNDS={{rounds}} CACHEY_DST_REPLAY_CHECKS={{replay_checks}} cargo nextest run --locked --release -p cachey-dst --no-capture -E 'test(=randomized_cluster_chaos)'

# Run the server locally
run:
    cargo run --locked --release -p cachey --bin server

# Verify Cargo.lock is up-to-date
check-locked:
    cargo metadata --locked --format-version 1 >/dev/null

# Clean build artifacts
clean:
    cargo clean
