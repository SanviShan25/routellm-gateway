#!/usr/bin/env bash
# Headline benchmark: p99 added latency and cache hit rate.
# Needs Redis on 127.0.0.1:6379 (`docker compose up -d redis`). Mock provider latency is
# fixed at MOCK_LATENCY_MS so "direct" and "via gateway" differ only by the gateway.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -q -p gateway -p mock-llm -p bench
MOCK_LATENCY_MS=${MOCK_LATENCY_MS:-50} MOCK_LISTEN=127.0.0.1:9000 target/release/mock-llm 2>/dev/null &
MOCK=$!
RUST_LOG=warn target/release/routellm-gateway config/bench.yaml >/tmp/routellm-bench.log 2>&1 &
GW=$!
trap 'kill $MOCK $GW 2>/dev/null' EXIT
for i in $(seq 1 50); do curl -sf localhost:8080/healthz >/dev/null && break; sleep 0.2; done
mkdir -p bench-results
target/release/bench --out bench-results/latest.json "$@"
