# Integrating AskSQL and ReviewCrew

Both apps keep their existing OpenAI-SDK code. They change the **base URL** and the
**API key**, and pick a **model name** that is a gateway route.

## 1. Create one team per app

```bash
ADMIN=... # server.admin_key
curl -sX POST localhost:8080/admin/teams -H "Authorization: Bearer $ADMIN" -d '{
  "name": "asksql", "monthly_budget_usd": 200, "rpm": 300, "tpm": 400000, "pii_mode": "redact"}'
curl -sX POST localhost:8080/admin/teams -H "Authorization: Bearer $ADMIN" -d '{
  "name": "reviewcrew", "monthly_budget_usd": 300, "rpm": 600, "pii_mode": "redact",
  "allowed_models": ["smart", "auto"]}'
curl -sX POST localhost:8080/admin/teams/<team-id>/keys -H "Authorization: Bearer $ADMIN" -d '{"name":"prod"}'
```

The `docker compose` stack also ships demo keys `rlg-demo-asksql` and `rlg-demo-reviewcrew`.

Recommended settings:

| | AskSQL (text-to-SQL) | ReviewCrew (code-review agents) |
|---|---|---|
| route | `auto` (cheapest at quality ≥ 65): SQL generation is short and well-specified | `smart` (best under a price cap): review quality matters more than cost |
| temperature | 0 | 0–0.3 |
| cache | **on**. Same schema prompt plus repeated business questions gives high hit rates | on. Re-reviews of an unchanged diff are free. Send `x-routellm-cache: off` for "regenerate" |
| PII | `redact`: questions can contain customer names and emails | `redact`: diffs can contain secrets, and the API-key detector catches common formats |

## 2. Point the client at the gateway

**Python (OpenAI SDK)**, environment-driven so the same code runs with or without the gateway:

```python
import os, openai

client = openai.OpenAI(
    base_url=os.environ.get("OPENAI_BASE_URL", "http://localhost:8080/v1"),
    api_key=os.environ["ROUTELLM_KEY"],          # team key, not a provider key
)
resp = client.chat.completions.create(
    model=os.environ.get("LLM_MODEL", "auto"),
    temperature=0,
    messages=[{"role": "system", "content": schema_prompt},
              {"role": "user", "content": question}],
)
```

The OpenAI SDK already reads `OPENAI_BASE_URL` and `OPENAI_API_KEY`. Setting those two
environment variables is enough even without code changes.

**LangChain**

```python
from langchain_openai import ChatOpenAI
llm = ChatOpenAI(model="smart", base_url="http://localhost:8080/v1", api_key=os.environ["ROUTELLM_KEY"], temperature=0)
```

**TypeScript**

```ts
import OpenAI from "openai";
const client = new OpenAI({ baseURL: "http://localhost:8080/v1", apiKey: process.env.ROUTELLM_KEY });
```

A runnable example that uses the stock SDK (plain, streaming with usage, error
handling) is in [`examples/openai_sdk_client.py`](../examples/openai_sdk_client.py).

## 3. Optional headers

| Request header | Effect |
|---|---|
| `x-routellm-policy: cheapest \| best \| ordered` | override the route's policy for this call |
| `x-routellm-cache: off` or `Cache-Control: no-cache` | skip the cache (e.g. a "regenerate" button) |
| `x-request-id: <id>` | your id is echoed back and stored with the usage row |
| `traceparent: 00-<trace>-<span>-01` | the gateway's spans join your trace (OpenTelemetry-instrumented apps send this automatically) |

| Response header | Meaning |
|---|---|
| `x-routellm-deployment`, `x-routellm-provider` | who actually answered |
| `x-routellm-attempts` | attempts used (more than 1 means retries or failover happened) |
| `x-routellm-cache` | `hit`, `miss`, `bypass` or `disabled`; on hits also `x-routellm-cache-match` and `-similarity` |

## 4. Errors to handle

All errors use the OpenAI error envelope, so SDKs raise their usual exceptions.

| Status | `error.code` | What to do |
|---|---|---|
| 400 | `pii_detected` | team is in `block` mode: ask the user to remove personal data |
| 401 | `invalid_api_key` | wrong or revoked team key |
| 402 | `budget_exceeded` | monthly budget spent. SDKs do not retry 402. Show a friendly message |
| 403 | `model_not_allowed` | the team may not use that model or route |
| 429 | `rate_limit_exceeded` | per-team RPM/TPM. `Retry-After` is set and SDKs retry automatically |
| 502/504 | `upstream_error` | every candidate provider failed or timed out |

## 5. What each team sees

Grafana (`http://localhost:3000`, dashboard **RouteLLM Gateway**) has a **Team**
selector. It shows spend, savings from the cache, hit rate, latency, provider failovers
and redacted PII types per app. `GET /admin/teams/{id}` returns this month's spend and
remaining budget for scripts.
