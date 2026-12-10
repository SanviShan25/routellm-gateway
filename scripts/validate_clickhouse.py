"""Checks the ClickHouse side with a real ClickHouse engine (chdb, embedded):

1. the migration creates the table,
2. rows in the exact JSON the gateway sends (JSONEachRow) insert cleanly,
3. every Grafana panel query runs and returns sensible values.

    pip install chdb && python3 scripts/validate_clickhouse.py
"""
import json
import pathlib
import random
import re
import sys
import tempfile
import time

from chdb import session

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import build_dashboard  # noqa: E402


def sample_rows(n=400):
    """Rows shaped exactly like gateway::telemetry::usage::UsageEvent."""
    now = int(time.time() * 1000)
    rnd = random.Random(7)
    rows = []
    for i in range(n):
        status = rnd.choices(["ok", "error", "rate_limited", "pii_blocked"], [90, 4, 4, 2])[0]
        cache = "hit" if status == "ok" and rnd.random() < 0.35 else ("miss" if status == "ok" else "disabled")
        dep = rnd.choice(["mock-mini", "mock-claude-haiku", "mock-gpt-4o"])
        rows.append({
            "ts_ms": now - rnd.randint(0, 3_000_000), "request_id": f"r{i}", "trace_id": f"{i:032x}",
            "team_id": "static-asksql", "team_name": rnd.choice(["asksql", "reviewcrew"]), "key_id": "abc",
            "requested_model": "auto", "policy": "cheapest", "deployment": dep if status == "ok" else "",
            "provider": "mock", "upstream_model": "m", "status": status, "http_status": 200 if status == "ok" else 429,
            "error_code": "" if status == "ok" else "x", "cache": cache, "cache_similarity": 1.0 if cache == "hit" else 0.0,
            "stream": rnd.random() < 0.5, "prompt_tokens": rnd.randint(50, 900), "completion_tokens": rnd.randint(10, 300),
            "cost_usd": 0.0 if cache == "hit" else rnd.random() / 1000, "saved_usd": rnd.random() / 1000 if cache == "hit" else 0.0,
            "latency_ms": rnd.randint(200, 3000), "upstream_latency_ms": rnd.randint(150, 2900), "ttft_ms": rnd.randint(100, 900),
            "overhead_ms": rnd.random() * 3, "attempts": rnd.choice([1, 1, 1, 2]), "fallback": rnd.random() < 0.05,
            "pii_entities": rnd.choice([0, 0, 1, 2]), "pii_types": rnd.choice([[], [], ["EMAIL_ADDRESS"], ["PERSON", "PHONE_NUMBER"]]),
        })
    return rows


def expand_macros(sql):
    sql = re.sub(r"\$__timeFilter\((\w+)\)", r"\1 >= now() - INTERVAL 1 HOUR AND \1 <= now()", sql)
    sql = re.sub(r"\$__timeInterval\((\w+)\)", r"toStartOfInterval(\1, INTERVAL 60 second)", sql)
    return sql.replace("${team:singlequote}", "'asksql','reviewcrew'")


def main():
    tmp = tempfile.mkdtemp()
    s = session.Session(tmp)
    for stmt in (ROOT / "migrations/clickhouse/001_requests.sql").read_text().split(";"):
        if stmt.strip():
            s.query(stmt)
    payload = "\n".join(json.dumps(r) for r in sample_rows())
    s.query(f"INSERT INTO routellm.requests FORMAT JSONEachRow {payload}")
    expected = 400
    # Optional: the exact JSONEachRow body the Rust gateway sent (from tests/telemetry.rs).
    if len(sys.argv) > 1:
        real = pathlib.Path(sys.argv[1]).read_text().strip()
        s.query(f"INSERT INTO routellm.requests FORMAT JSONEachRow {real}")
        expected += len(real.splitlines())
        print(f"inserted {len(real.splitlines())} row(s) produced by the gateway itself")
    total = s.query("SELECT count(), min(ts) > now() - INTERVAL 2 HOUR FROM routellm.requests", "CSV").bytes().decode().strip()
    assert total.startswith(f"{expected},"), total
    print(f"insert ok: {total}")

    # Stand-in for the collector-created trace table (only the columns the panel reads).
    s.query("CREATE DATABASE IF NOT EXISTS otel")
    s.query("""CREATE TABLE otel.otel_traces (Timestamp DateTime64(9), TraceId String, SpanName LowCardinality(String),
               ServiceName LowCardinality(String), Duration UInt64, SpanAttributes Map(LowCardinality(String), String))
               ENGINE = MergeTree ORDER BY Timestamp""")
    s.query("INSERT INTO otel.otel_traces VALUES (now64(9) - INTERVAL 5 SECOND, 'abc', 'chat_completions', 'routellm-gateway', 12000000, "
            "map('team', 'asksql', 'gen_ai.request.model', 'auto'))")

    failures = 0
    for title, _ptype, sql, *_ in build_dashboard.PANELS:
        try:
            out = s.query(expand_macros(sql), "CSV").bytes().decode().strip()
            lines = out.splitlines()
            print(f"  ok  {title:<40} {len(lines)} row(s)  first: {lines[0][:70] if lines else '-'}")
            if not lines:
                raise AssertionError("no rows")
        except Exception as e:  # noqa: BLE001
            failures += 1
            print(f"  FAIL {title}: {e}")
    if failures:
        sys.exit(f"{failures} panel queries failed")
    print("all dashboard queries ok")


if __name__ == "__main__":
    main()
