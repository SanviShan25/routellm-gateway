# RouteLLM Gateway — 1-page spec

**Catalogue ID** 16.2 · **Domain** LLMOps · **Owner** Sanvi Shan (SanviShan25)

## Problem
Teams that use several LLM providers have no shared control of cost, fallbacks, caching
or data leaks. Each app re-implements retries, keys are scattered, spend is invisible,
and prompts with customer PII go straight to third parties.

## What it is
A single **OpenAI-compatible HTTP proxy** (`POST /v1/chat/completions`). Apps change one
base URL and one API key. For each request the gateway:

```
auth (team key) → rate limit + budget check → PII redaction → semantic cache lookup
→ route (cost/quality policy) → provider call with retry + fallback → stream back
→ record usage (Redis spend, ClickHouse event, OTel trace)
```

**Stack:** Rust (axum, tokio) · Redis (rate limits, spend, cache storage) · in-process
vector index · PostgreSQL (teams, keys, budgets) · Microsoft Presidio (NER-based PII) ·
OpenTelemetry → OTel Collector → ClickHouse · Grafana.

## Must ship (all working end to end before any stretch work)
1. OpenAI-compatible `/v1/chat/completions` (JSON and SSE streaming), `/v1/models`.
2. Provider adapters: any OpenAI-compatible API (OpenAI, Groq, Together, Ollama…) and
   Anthropic Messages API (request/response **and** streaming translation).
3. Routing by policy: `cheapest` (meets a minimum quality score), `best` (highest quality
   under a price cap), `ordered` (fixed fallback list). Virtual model names (e.g. `auto`).
4. Retries across providers on 429/5xx/timeouts, with a per-provider circuit breaker.
   Streaming fails over only before the first byte reaches the client.
5. Semantic cache: exact-match fast path + nearest-neighbour lookup over prompt
   embeddings, per team and model, TTL, configurable similarity threshold. Cache hits
   also work for streaming requests.
6. PII redaction: built-in detectors (email, phone, card numbers with Luhn check, IBAN,
   IP, national IDs, API keys) + optional Presidio analyzer for names and locations.
   Per-team mode: `off` / `redact` / `block`.
7. Teams and virtual API keys (hashed in Postgres), admin API to create them.
8. Monthly USD budgets (hard stop) and request/token-per-minute rate limits in Redis.
9. Telemetry: OTel traces per request (spans for cache, PII, each provider attempt) and
   one usage event per request in ClickHouse; a provisioned Grafana dashboard.
10. Mock LLM server (OpenAI + Anthropic shaped, configurable latency/failures) so the
    whole system runs and is tested without paid API keys.
11. Benchmark tool: **cache hit rate** and **p99 added latency** (gateway vs direct).
12. Definition of done: README with architecture diagram, CI in GitHub Actions
    (fmt, clippy, unit + integration tests, compose smoke test), `docker compose up`,
    recorded walkthrough, "Design decisions and limitations", headline benchmark number.

## Stretch (only after must-ship is green)
- RediSearch HNSW index backend for >100k cached entries per tenant.
- Reversible redaction (restore placeholders in the response).
- Gemini adapter; embeddings endpoint routing; tool-call translation for Anthropic.
- Hedged requests (fire a second provider after p95 latency).
- Small admin web UI; Helm chart; prompt-injection heuristics.

## Folder structure
```
routellm-gateway/
├── Cargo.toml                  # workspace
├── crates/
│   ├── gateway/                # the proxy (lib + binary)
│   │   ├── src/{config,server,error,admin}.rs
│   │   ├── src/api/            # OpenAI wire types
│   │   ├── src/providers/      # openai.rs, anthropic.rs, sse.rs
│   │   ├── src/router/         # policy.rs, breaker.rs
│   │   ├── src/cache/          # embed.rs, index.rs, store.rs
│   │   ├── src/pii/            # builtin.rs, presidio.rs
│   │   ├── src/limits/         # auth.rs, budget.rs, ratelimit.rs
│   │   ├── src/telemetry/      # otel.rs, clickhouse.rs
│   │   └── tests/              # integration tests (real Redis + Postgres)
│   ├── mock-llm/               # fake OpenAI/Anthropic server
│   └── bench/                  # load generator + benchmark report
├── config/                     # gateway.yaml (local), gateway.docker.yaml
├── migrations/{postgres,clickhouse}/
├── deploy/                     # otel-collector, grafana provisioning + dashboard
├── docs/                       # SPEC, integration guide, benchmarks, demo
├── scripts/                    # demo.sh, bench.sh, dev-services.sh
├── docker-compose.yml  Dockerfile  Makefile
└── .github/workflows/ci.yml
```

## Milestones (each ends with passing tests and a commit)
| # | Milestone | Done when |
|---|-----------|-----------|
| M0 | Spec, workspace, CI skeleton | `cargo test` green in CI |
| M1 | Proxy core, OpenAI + Anthropic adapters, streaming, mock LLM | JSON + SSE round-trip tests through both adapters |
| M2 | Routing policies, retries, fallbacks, circuit breaker | failover tests with failing mock providers |
| M3 | Teams, keys, budgets, rate limits | 401/429/402 tests against real Redis + Postgres |
| M4 | Semantic cache | hit/miss/TTL/streaming-replay tests |
| M5 | PII redaction | detector unit tests; provider never sees raw PII |
| M6 | OTel traces, ClickHouse usage, Grafana | events land in ClickHouse; SQL validated |
| M7 | Benchmark, README, demo, compose smoke test | headline numbers in README |

## Headline metrics
- **p99 added latency** = p99(gateway → mock) − p99(direct → mock), cache disabled.
- **Cache hit rate** on a replay workload of repeated and lightly rephrased questions,
  reported together with the false-hit rate so the number cannot be gamed.
