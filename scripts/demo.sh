#!/usr/bin/env bash
# Scripted walkthrough of the gateway's features (this is what docs/demo.gif records).
# Run against `make dev` (config/gateway.local.yaml) or the Docker stack.
set -uo pipefail
GW=${GW:-http://localhost:8080}
ADMIN=${ADMIN_KEY:-local-admin}
PAUSE=${PAUSE:-1.2}

b=$'\033[1m'; d=$'\033[2m'; g=$'\033[32m'; y=$'\033[33m'; c=$'\033[36m'; r=$'\033[0m'
step() { printf '\n%s━━ %s%s\n' "$b$c" "$1" "$r"; sleep "$PAUSE"; }
say()  { printf '%s%s%s\n' "$d" "$1" "$r"; }
show() { printf '%s$ %s%s\n' "$y" "$1" "$r"; }

# chat KEY JSON [extra curl args...] -> prints chosen headers + answer
chat() {
  local key=$1 body=$2; shift 2
  curl -s -D /tmp/demo_h -o /tmp/demo_b "$GW/v1/chat/completions" \
    -H "authorization: Bearer $key" -H 'content-type: application/json' -d "$body" "$@"
  local status; status=$(head -1 /tmp/demo_h | awk '{print $2}')
  printf '  %sHTTP %s%s  ' "$b" "$status" "$r"
  grep -iE '^x-routellm-(deployment|attempts|cache|cache-match|cache-similarity):' /tmp/demo_h \
    | tr -d '\r' | sed -E 's/^x-routellm-//I' | tr '\n' ' '
  echo
  if grep -q '"error"' /tmp/demo_b; then
    printf '  %s%s%s\n' "$y" "$(jq -r '.error.code + ": " + .error.message' /tmp/demo_b)" "$r"
  elif head -c 5 /tmp/demo_b | grep -q 'data:'; then
    printf '  %s%s%s\n' "$g" "$(sed -n 's/^data: {/{/p' /tmp/demo_b | jq -rj '.choices[0].delta.content // empty')" "$r"
  else
    printf '  %s%s%s\n' "$g" "$(jq -r '.choices[0].message.content' /tmp/demo_b)" "$r"
  fi
}
q() { printf '{"model":"%s","messages":[{"role":"user","content":"%s"}]}' "$1" "$2"; }

clear
printf '%sRouteLLM Gateway%s — one OpenAI-compatible endpoint for every LLM provider\n' "$b" "$r"
say "Providers here are the bundled mock (no API keys). Teams: asksql, reviewcrew, intern, pilot."

step "1. Any OpenAI SDK works: change base_url + key. Routes are virtual models."
show "curl $GW/v1/models"
curl -s "$GW/v1/models" | jq -r '.data[] | "  \(.id)  (\(.routellm_kind))"'

step "2. Route 'auto' = cheapest deployment with quality ≥ 65. The cheap one is flaky (30% 503s): retries + fallback."
for i in 1 2 3 4; do chat rlg-demo-asksql "$(q auto "How many orders shipped late in week $i?")"; done

step "3. Same question again → exact cache hit (no provider call, \$0)."
chat rlg-demo-asksql "$(q auto 'How many orders shipped late in week 1?')"

step "4. Rephrased → semantic hit. Different number → miss (guard: 'top 5' ≠ 'top 10')."
chat rlg-demo-asksql "$(q auto 'What are the top 5 customers by revenue?')"
sleep 0.2
chat rlg-demo-asksql "$(q auto 'Can you show me the TOP 5 customers by revenue please')"
chat rlg-demo-asksql "$(q auto 'What are the top 10 customers by revenue?')"

step "5. Teams are isolated: reviewcrew does not see asksql's cache."
chat rlg-demo-reviewcrew "$(q auto 'What are the top 5 customers by revenue?')"

step "6. PII is redacted before it leaves the gateway (the mock echoes what it received)."
chat rlg-demo-asksql "$(q smart 'Email the invoice to priya.sharma@acme.in, card 4111 1111 1111 1111')"
say "  team 'intern' uses pii_mode=block:"
chat rlg-demo-intern "$(q auto 'my SSN is 123-45-6789')"

step "7. Streaming passthrough (SSE), Anthropic translated to OpenAI chunks."
chat rlg-demo-asksql '{"model":"mock-claude-haiku","stream":true,"messages":[{"role":"user","content":"stream a haiku about indexes"}]}'

step "8. Per-team budgets (team 'pilot': \$0.00002/month) and rate limits ('intern': 3 req/min)."
chat rlg-demo-pilot "$(q mock-gpt-4o 'first call fits the budget')"
sleep 0.3
chat rlg-demo-pilot "$(q mock-gpt-4o 'second call is over budget')"
for i in 1 2 3; do chat rlg-demo-intern "$(q mock-gpt-4o "intern call $i")"; done

step "9. Admin: spend per team and cache stats."
show "curl $GW/admin/teams -H 'authorization: Bearer ***'"
curl -s "$GW/admin/teams" -H "authorization: Bearer $ADMIN" \
  | jq -r '.teams[] | "  \(.name): spent $\(.spend_this_month_usd | tostring | .[0:9])  budget \(.monthly_budget_usd)"'
show "curl $GW/admin/cache -H 'authorization: Bearer ***'"
curl -s "$GW/admin/cache" -H "authorization: Bearer $ADMIN" | jq -c '{hit_rate, hits_exact, hits_semantic, misses}' | sed 's/^/  /'
printf '\n%sDone.%s Grafana (docker compose) shows the same data over time.\n' "$b" "$r"
