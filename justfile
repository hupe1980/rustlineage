# rustlineage — OpenLineage for Rust: the lineage model, an async client, an embeddable lineage
# server with a web console, and a CLI
# https://github.com/hupe1980/rustlineage
#
# Run `just --list` to see all available recipes.

default:
    @just --list

fmt:
    cargo fmt --all

test:
    cargo test --all-features

# End to end against a real Marquez in Docker (testcontainers)
e2e:
    cargo test --all-features --test e2e_marquez_testcontainers -- --ignored

# Kafka round trip against a broker at localhost:9092 (docker run -p 9092:9092 apache/kafka)
kafka:
    RUSTLINEAGE_TEST_KAFKA=localhost:9092 cargo test --features kafka --test kafka

bench:
    cargo bench

# The model alone must not pull in a runtime or an HTTP stack.
model-deps:
    #!/usr/bin/env bash
    set -euo pipefail
    deps=$(cargo tree --no-default-features -e normal --prefix none --format '{p}' | awk '{print $1}' | sort -u)
    bad=$(grep -xE 'tokio|reqwest|hyper|rustls|futures-util|async-trait|krafka|serde-saphyr|url|secrecy|flate2' <<<"$deps" || true)
    if [ -n "$bad" ]; then echo "model-only build depends on: $bad"; exit 1; fi
    echo "model-only dependencies: $(tr '\n' ' ' <<<"$deps")"

# The server alone must not pull in the client's HTTP stack.
server-deps:
    #!/usr/bin/env bash
    set -euo pipefail
    deps=$(cargo tree --no-default-features --features server -e normal --prefix none --format '{p}' | awk '{print $1}' | sort -u)
    bad=$(grep -xE 'reqwest|rustls|krafka|serde-saphyr|clap' <<<"$deps" || true)
    if [ -n "$bad" ]; then echo "server-only build depends on: $bad"; exit 1; fi
    echo "server-only build: $(wc -l <<<"$deps" | tr -d ' ') crates, no client stack"

# Every feature builds alone.
features:
    #!/usr/bin/env bash
    set -euo pipefail
    for f in client kafka testing server ui cli; do
      cargo clippy --quiet --all-targets --no-default-features --features "$f" -- -D warnings
    done

# Run the server from source: `just serve --store lineage.jsonl`
serve *args:
    cargo run --quiet --features cli -- serve {{args}}

# The console: install the pinned dependencies once, then build ui/dist (embedded by `cargo build`).
ui:
    cd ui && ([ -d node_modules ] || npm ci --no-audit --no-fund) && npm run build

# The console with hot reload, against `just serve --demo` on :5000.
ui-dev:
    cd ui && ([ -d node_modules ] || npm ci --no-audit --no-fund) && npm run dev

# The console's types, accessibility, security and contrast tests.
ui-check:
    cd ui && ([ -d node_modules ] || npm ci --no-audit --no-fund) && npm run check && npm test

# Screenshots of the console on the demo data, for the site and the README (needs Chrome).
shots: ui
    #!/usr/bin/env bash
    set -euo pipefail
    cargo build --quiet --features cli
    ./target/debug/rustlineage serve --demo --addr 127.0.0.1:5099 2>/dev/null &
    trap 'kill $!' EXIT
    for i in {1..50}; do curl -sf http://127.0.0.1:5099/healthz >/dev/null && break; sleep 0.1; done
    cd ui && node scripts/shots.mjs http://127.0.0.1:5099/ui/ ../site/static/screenshots

# The documentation site at http://127.0.0.1:1111, rebuilt as you edit.
site:
    cd site && zola serve

# The site builds and every link in it resolves.
site-check:
    cd site && zola build && zola check --skip-external-links

# The local gate: the checks CI runs. Node-free: the console has its own, `just ui-check`, and its
# own CI job.
ci:
    cargo fmt --all -- --check
    cargo clippy --all-targets --all-features -- -D warnings
    cargo clippy --all-targets --no-default-features -- -D warnings
    just features
    just model-deps
    just server-deps
    cargo test --no-default-features
    cargo test --no-default-features --features server
    cargo test --all-features
    RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --quiet
    cargo deny check advisories bans licenses sources
    cargo package --allow-dirty --no-verify --quiet
