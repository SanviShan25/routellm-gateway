# RouteLLM Gateway

**One OpenAI-compatible endpoint in front of every LLM provider.** It routes each request
by a cost and quality policy, retries and fails over across providers, answers repeated
questions from a semantic cache, removes PII before prompts leave your network, enforces
per-team budgets and rate limits, and records every request for analytics and tracing.

`Rust · axum/tokio · Redis · PostgreSQL · Microsoft Presidio · OpenTelemetry · ClickHouse · Grafana`

[![CI](https://github.com/SanviShan25/routellm-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/SanviShan25/routellm-gateway/actions/workflows/ci.yml)

| Headline metric | Result |
|---|---|
| **p99 added latency** (gateway vs. calling the provider directly) | **5.2 ms** |
| **Cache hit rate** on a 2,000-request replay of analytics questions | **96.5 %** (best possible 98.0 %), **0 false hits** |

<sub>Measured with `make bench` on a shared 2-vCPU VM (client, mock provider, gateway and
Redis on the same machine), full default pipeline. Method and caveats:
[docs/benchmarks.md](docs/benchmarks.md).</sub>

![Recorded walkthrough](docs/demo.gif)

---

## Why

Teams that use several LLM providers end up with each app re-implementing retries, API
keys scattered across services, no view of spend per team, the same question paid for
again and again, and customer PII sent to third parties. The gateway moves all of that
into one place, and apps change two settings:

```python
client = openai.OpenAI(base_url="http://gateway:8080/v1", api_key="rlg-...team key...")
client.chat.completions.create(model="auto", messages=[...])   # unchanged code
```

## Features

| | |
|---|---|
| **Multi-provider routing** | Virtual models (`auto`, `smart`) map to deployments with a price and a quality score. Policies: `cheapest` (meets `min_quality`), `best` (under `max_price_per_mtok`), `ordered`. Prices are weighed with the request's own input/output token mix. Header `x-routellm-policy` overrides per request. |
| **Fallbacks** | Transient errors (429, 5xx, timeouts) are retried with backoff, then the next deployment is tried. Client errors (400/422) are returned immediately. A per-deployment circuit breaker moves failing deployments to the back of the list. Streams fail over if the provider breaks before the first byte reaches the client. |
| **Semantic cache** | Exact match, then nearest-neighbour match on the last user message, inside a namespace made of team + model + parameters + earlier conversation. A *guard signature* (numbers, negations) must match, so "top 5" never gets the "top 10" answer. Redis is the store; replicas share entries via pub/sub. Streaming requests can be served from cache. |
| **PII redaction** | Built-in detectors with checksum validation (cards/Luhn, IBAN/mod-97, Aadhaar/Verhoeff, PAN, SSN, phones, emails, IPs, API keys) plus Microsoft Presidio for names and locations. Stable placeholders (`<PERSON_1>`). Per team: `off`, `redact` or `block`. |
| **Budgets and rate limits** | Monthly USD hard stop (HTTP 402). Requests and tokens per minute as token buckets in one atomic Redis Lua script; token use is corrected with real usage after each call. |
| **Streaming passthrough** | SSE in, SSE out. Anthropic's event stream is translated into OpenAI chunks; usage is metered even when the client didn't ask for it. |
| **Usage analytics** | One row per request in ClickHouse (team, route, deployment, tokens, cost, savings, cache, latency, gateway overhead, PII types, trace id). OpenTelemetry spans for every stage, continuing the caller's `traceparent`. Provisioned Grafana dashboard. |
| **Teams and keys** | Teams and hashed API keys in Postgres, managed through an admin API. Provider keys never leave the gateway. |

## Architecture

```mermaid
flowchart LR
    subgraph Apps
        A[AskSQL]:::app
        R[ReviewCrew]:::app
    end
    A & R -- "OpenAI API<br/>Bearer team key" --> G

    subgraph G[RouteLLM Gateway - Rust]
        direction TB
        AU[1 Auth<br/>team key] --> LIM[2 Admission<br/>budget, RPM, TPM]
        LIM --> PII[3 PII redaction<br/>built-in + Presidio]
        PII --> C{4 Semantic cache}
        C -- miss --> RT[5 Router<br/>policy + breaker]
        RT --> D[6 Dispatch<br/>retry, failover, SSE]
        D --> F[7 Finish<br/>spend, cache write, usage event]
    end

    C -- hit --> F
    D --> P1[OpenAI-compatible<br/>OpenAI, Groq, Ollama...]
    D --> P2[Anthropic]
    LIM <--> RD[(Redis<br/>buckets, spend,<br/>cache entries)]
    C <--> RD
    AU <--> PG[(PostgreSQL<br/>teams, hashed keys)]
    PII <--> PR[Presidio<br/>analyzer]
    F -- batched rows --> CH[(ClickHouse)]
    G -- OTLP spans --> OC[OTel Collector] --> CH
    CH --> GF[Grafana]

    classDef app fill:#eef,stroke:#88a
```

Request lifecycle (`crates/gateway/src/server.rs`):

1. **Auth**: the team key is hashed and looked up (30 s in-process cache in front of Postgres).
2. **Admission**: budget check, then RPM and TPM buckets in one Lua call. Rejected requests never cost tokens.
3. **PII**: every text segment is scanned; values are replaced (or the request is blocked) *before* caching and routing.
4. **Cache**: exact hash lookup, then embedding search in the namespace. A hit is answered without calling a provider, at no cost.
5. **Route**: the plan orders candidate deployments by policy; tripped breakers go last.
6. **Dispatch**: attempts with retries and failover; streams are peeked for their first chunk.
7. **Finish**: runs even if the client disconnects mid-stream. It records spend, corrects the token bucket, caches clean answers (`finish_reason=stop`) and emits the usage event.

## Quick start

**One command (Docker):**

```bash
docker compose up --build        # gateway :8080, Grafana :3000, mock LLM :9000
scripts/smoke.sh                 # end-to-end checks
scripts/demo.sh                  # the walkthrough in the GIF above (ADMIN_KEY=change-me-admin)
```

It works without any API keys: routes `auto` and `smart` use the bundled mock provider,
which has a flaky deployment so you can watch failovers in Grafana. To use real
providers, put `OPENAI_API_KEY` / `ANTHROPIC_API_KEY` in `.env` and call model `real-auto`.

```bash
curl localhost:8080/v1/chat/completions -H "Authorization: Bearer rlg-demo-asksql" \
  -H "content-type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Top 5 customers by revenue?"}]}' -i
```

**Without Docker** (single process, in-memory backends):

```bash
make dev                          # mock provider + gateway with config/gateway.local.yaml
```

**Create a team and key:**

```bash
curl -X POST localhost:8080/admin/teams -H "Authorization: Bearer $ADMIN_KEY" \
  -d '{"name":"asksql","monthly_budget_usd":200,"rpm":300,"pii_mode":"redact"}'
curl -X POST localhost:8080/admin/teams/<team-id>/keys -H "Authorization: Bearer $ADMIN_KEY" \
  -d '{"name":"prod"}'            # the key is shown once; only its hash is stored
```

Admin endpoints: `GET/POST /admin/teams`, `GET/PATCH /admin/teams/{id}` (with live spend),
`POST/GET /admin/teams/{id}/keys`, `DELETE /admin/keys/{id}`, `GET /admin/cache`,
`GET /admin/breakers`.

## Integration: AskSQL and ReviewCrew

Both send their LLM calls through the gateway, each with its own team key, budget and PII
policy. Code changes are limited to the client constructor. See
[docs/integration.md](docs/integration.md) for Python, LangChain and TypeScript snippets,
headers, error handling and recommended per-team settings.
[`examples/openai_sdk_client.py`](examples/openai_sdk_client.py) runs against the gateway
using the stock OpenAI SDK.

## Testing

```bash
make test        # 80+ unit and integration tests (mock provider, in-memory backends)
make test-all    # plus Redis and Postgres integration tests
make lint        # rustfmt + clippy -D warnings
```

CI (`.github/workflows/ci.yml`) runs on every push:

- **lint**: fmt + clippy.
- **test**: the whole suite with Redis and Postgres containers and a real Presidio
  analyzer (spaCy). Then it runs the ClickHouse migration, the gateway's own emitted
  rows and **every Grafana panel query** against a real ClickHouse engine (chdb).
- **compose-smoke**: `docker compose up --build --wait`, `scripts/smoke.sh`, and a
  short benchmark against the full stack.

| Suite | Covers |
|---|---|
| `tests/proxy.rs` | OpenAI and Anthropic paths, JSON and SSE, policies, 500/429/401/400 failover rules, timeouts, empty and broken streams, breaker |
| `tests/limits.rs` | RPM, TPM with correction, budgets (in-memory and Redis), Postgres team/key lifecycle and admin API |
| `tests/cache.rs` | exact, semantic, guards, context/params in key, team isolation, streamed answers, bypasses, TTL, replicas sharing Redis, OpenAI embedder |
| `tests/pii.rs` | no raw value reaches the provider, block mode, Anthropic and system prompts, cache keys use redacted text, Presidio, Presidio outage |
| `tests/telemetry.rs` | ClickHouse rows, OTLP span export, trace-context propagation |

## Design decisions and limitations

**Decisions**

- **Rust for the hot path.** No garbage-collector pauses, so tail latency stays predictable (p99 added 5.2 ms, p99.9 7.7 ms on a small shared VM).
- **OpenAI's wire format is the internal format.** Requests stay as JSON values, so new OpenAI parameters pass through untouched. Each adapter translates to and from it at the edge.
- **Price the request, not the model.** `cheapest`/`best` blend input and output prices with the request's estimated token mix. A long-prompt, short-answer request can prefer a different model than a chatty one.
- **Fail over only while it is safe.** Once a byte of a stream reaches the client, switching providers would splice two answers, so the gateway sends an `error` event instead. Before that, it waits for the first chunk and can still switch.
- **Exhausted failover returns 502, never the provider's 429.** OpenAI SDKs treat 429 as *your* rate limit and back off. Budget stops are 402, which SDKs do not retry.
- **Admission is atomic and self-correcting.** Both buckets are checked and charged in one Lua script (no partial charges). The token estimate (characters / 4) is corrected with real usage afterwards.
- **The cache splits a request into context and question.** Everything except the last user message must match exactly. Only the question is compared by similarity. This is what makes it safe for apps like AskSQL whose long schema prompt would otherwise make every question look alike.
- **A guard signature beats a higher threshold.** Embeddings rate "top 5" and "top 10" as nearly identical. Requiring the same numbers and negations prevents those false hits without giving up recall on harmless rephrasings.
- **Redaction happens before caching.** Cache keys and stored answers never contain raw PII. A side effect: two customers asking the same question about their own email share one answer.
- **Analytics never slows a request.** Usage events go through a bounded channel to a batch writer and are dropped (and counted) if ClickHouse falls behind. Traces and analytics are separate: traces for debugging, one wide row per request for dashboards.
- **Fail open on the limiter, configurable for PII.** If Redis is down, requests are admitted and logged. Availability wins over strict quotas. If Presidio is down, `fail_open` chooses between built-in detectors only and rejecting requests.

**Limitations**

- **The default embedder is lexical, not semantic.** It catches case, punctuation, filler words, word order and plurals (95.5 % of first-seen light rephrasings hit), but **0 %** of synonym rewrites. Point `cache.embedder` at any OpenAI-compatible embeddings endpoint (OpenAI, Ollama, TEI) for synonyms. Re-tune the threshold when you do.
- **The vector index is a brute-force scan per namespace.** That is fine for tens of thousands of entries per namespace; beyond that, an HNSW index (RediSearch) is the planned stretch goal.
- **Budgets can overshoot by the cost of requests already in flight**, because spend is added after each call. Spend lives in Redis; if Redis loses data, the current month can be rebuilt from ClickHouse.
- **Circuit-breaker state is per replica**, and revoking a key takes up to 30 s to reach other replicas (lookup cache TTL).
- **Tool calling is not translated for Anthropic.** Requests with `tools` skip Anthropic deployments and use the next candidate. Placeholders are not restored in responses (reversible redaction is a stretch goal).
- **The benchmark uses a mock provider** with fixed 50 ms latency, so it isolates gateway overhead. Real provider latency varies by seconds, which dwarfs these milliseconds. The cache workload is synthetic (labelled analytics questions); real hit rates depend on how repetitive your traffic is.
- **Adapters are tested against the documented wire formats** through the mock and translation unit tests. Smoke-test with real keys (`real-auto`) before relying on them.

## Project layout

```
crates/gateway     the proxy: server.rs (pipeline), router.rs, providers/, cache/, pii/,
                   limits.rs, pg.rs, admin.rs, telemetry/
crates/mock-llm    fake OpenAI + Anthropic server with failure scenarios
crates/bench       latency + cache benchmark
config/            gateway configs (docker, local, bench)
migrations/        Postgres and ClickHouse schemas
deploy/            OTel Collector, Grafana provisioning + generated dashboard
scripts/           smoke, demo, bench, dashboard generator, ClickHouse validator,
                   workload generator, Presidio dev server
docs/              SPEC, benchmarks, integration guide, demo recording
```

## Roadmap (stretch, after must-ship)

RediSearch HNSW backend · reversible redaction · Anthropic tool calling · Gemini adapter ·
hedged requests at p95 · admin UI · Helm chart.

---

Catalogue ID 16.2 (LLMOps) · built by [Sanvi Shan](https://github.com/SanviShan25) · MIT licence
