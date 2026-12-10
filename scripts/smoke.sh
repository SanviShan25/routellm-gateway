#!/usr/bin/env bash
# End-to-end smoke test against a running `docker compose up` stack.
set -euo pipefail
GW=${GW:-http://localhost:8080}
KEY=${KEY:-rlg-demo-asksql}
ADMIN=${ADMIN_KEY:-change-me-admin}
pass() { printf '  \033[32mok\033[0m  %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; exit 1; }

chat() { curl -sS -D /tmp/h -o /tmp/b -w '%{http_code}' "$GW/v1/chat/completions" \
  -H "authorization: Bearer $KEY" -H 'content-type: application/json' -d "$1"; }

echo "Smoke testing $GW"
[ "$(curl -s "$GW/healthz")" = ok ] && pass "gateway healthy" || fail "gateway not healthy"

Q="{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"smoke test $(date +%s%N): top customers by revenue\"}]}"
[ "$(chat "$Q")" = 200 ] && pass "chat completion via route 'auto'" || fail "chat: $(cat /tmp/b)"
grep -qi 'x-routellm-cache: miss' /tmp/h && pass "first call is a cache miss" || fail "expected miss"
sleep 0.3
[ "$(chat "$Q")" = 200 ] && grep -qi 'x-routellm-cache: hit' /tmp/h && pass "repeat is a cache hit" || fail "expected hit"

code=$(chat '{"model":"auto","stream":true,"messages":[{"role":"user","content":"stream to jane@corp.example"}]}')
[ "$code" = 200 ] && grep -q 'data: \[DONE\]' /tmp/b && pass "streaming works" || fail "stream: $code"

TEAM=$(curl -sS "$GW/admin/teams" -H "authorization: Bearer $ADMIN" -X POST -H 'content-type: application/json' \
  -d "{\"name\":\"smoke-$(date +%s)\",\"monthly_budget_usd\":1}" | sed -E 's/.*"id":"([^"]+)".*/\1/')
NEWKEY=$(curl -sS "$GW/admin/teams/$TEAM/keys" -H "authorization: Bearer $ADMIN" -X POST | sed -E 's/.*"key":"([^"]+)".*/\1/')
KEY=$NEWKEY
[ "$(chat "$Q")" = 200 ] && pass "team + key created through admin API work" || fail "new key: $(cat /tmp/b)"

echo "Waiting for usage rows in ClickHouse..."
for i in $(seq 1 30); do
  n=$(curl -s "http://localhost:8123/?user=routellm&password=routellm" --data-binary "SELECT count() FROM routellm.requests" || echo 0)
  [ "${n:-0}" -ge 4 ] 2>/dev/null && break; sleep 1
done
[ "${n:-0}" -ge 4 ] && pass "usage events in ClickHouse ($n rows)" || fail "ClickHouse rows: $n"
curl -sf http://localhost:3000/api/health >/dev/null && pass "Grafana up" || fail "Grafana down"
echo "All smoke checks passed."
