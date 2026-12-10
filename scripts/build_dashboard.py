"""Generates deploy/grafana/dashboards/routellm.json from the panel queries below.

Keeping queries here (not hand-edited JSON) lets scripts/validate_clickhouse.py run
every panel query against a real ClickHouse engine in CI.

    python3 scripts/build_dashboard.py
"""
import json
import pathlib

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
T = "routellm.requests"
F = "$__timeFilter(ts) AND team_name IN (${team:singlequote})"

# (title, type, sql, unit, grid(x, y, w, h), extra field config)
PANELS = [
    ("Requests", "stat", f"SELECT count() AS requests FROM {T} WHERE {F}", "short", (0, 0, 4, 4)),
    ("Cache hit rate", "stat",
     f"SELECT countIf(cache = 'hit') / greatest(countIf(cache IN ('hit', 'miss')), 1) AS hit_rate FROM {T} WHERE {F}",
     "percentunit", (4, 0, 4, 4)),
    ("p99 added latency (gateway overhead)", "stat",
     f"SELECT quantile(0.99)(overhead_ms) AS p99_overhead_ms FROM {T} WHERE {F} AND status = 'ok' AND cache != 'hit'",
     "ms", (8, 0, 4, 4)),
    ("Spend", "stat", f"SELECT sum(cost_usd) AS spend FROM {T} WHERE {F}", "currencyUSD", (12, 0, 4, 4)),
    ("Saved by cache", "stat", f"SELECT sum(saved_usd) AS saved FROM {T} WHERE {F}", "currencyUSD", (16, 0, 4, 4)),
    ("Error rate", "stat",
     f"SELECT countIf(status IN ('error', 'client_disconnected')) / greatest(count(), 1) AS error_rate FROM {T} WHERE {F}",
     "percentunit", (20, 0, 4, 4)),
    ("Requests by outcome", "timeseries", f"""
SELECT $__timeInterval(ts) AS time,
       countIf(status = 'ok' AND cache = 'hit')  AS cache_hit,
       countIf(status = 'ok' AND cache != 'hit') AS upstream_ok,
       countIf(status = 'rate_limited')          AS rate_limited,
       countIf(status = 'budget_exceeded')       AS budget_exceeded,
       countIf(status = 'pii_blocked')           AS pii_blocked,
       countIf(status IN ('error', 'client_disconnected')) AS errors
FROM {T} WHERE {F}
GROUP BY time ORDER BY time""", "short", (0, 4, 12, 8)),
    ("Latency (upstream calls)", "timeseries", f"""
SELECT $__timeInterval(ts) AS time,
       quantile(0.50)(latency_ms)  AS p50_total,
       quantile(0.99)(latency_ms)  AS p99_total,
       quantile(0.50)(overhead_ms) AS p50_gateway,
       quantile(0.99)(overhead_ms) AS p99_gateway
FROM {T} WHERE {F} AND status = 'ok' AND cache != 'hit'
GROUP BY time ORDER BY time""", "ms", (12, 4, 12, 8)),
    ("Cache hit rate over time", "timeseries", f"""
SELECT $__timeInterval(ts) AS time,
       countIf(cache = 'hit') / greatest(countIf(cache IN ('hit', 'miss')), 1) AS hit_rate
FROM {T} WHERE {F}
GROUP BY time ORDER BY time""", "percentunit", (0, 12, 12, 8)),
    ("Spend by team", "table", f"""
SELECT team_name AS team,
       count() AS requests,
       sum(prompt_tokens + completion_tokens) AS tokens,
       round(sum(cost_usd), 4) AS spend_usd,
       round(sum(saved_usd), 4) AS saved_by_cache_usd
FROM {T} WHERE {F}
GROUP BY team ORDER BY spend_usd DESC""", "short", (12, 12, 12, 8)),
    ("Deployments", "table", f"""
SELECT deployment, provider,
       count() AS requests,
       round(countIf(status != 'ok') / count(), 4) AS error_rate,
       countIf(fallback) AS served_as_fallback,
       round(avg(attempts), 2) AS avg_attempts,
       round(quantile(0.95)(latency_ms)) AS p95_latency_ms,
       round(sum(cost_usd), 4) AS spend_usd
FROM {T} WHERE {F} AND deployment != '' AND cache != 'hit'
GROUP BY deployment, provider ORDER BY requests DESC""", "short", (0, 20, 14, 8)),
    ("PII redacted by type", "barchart", f"""
SELECT arrayJoin(pii_types) AS entity, count() AS requests
FROM {T} WHERE {F}
GROUP BY entity ORDER BY requests DESC""", "short", (14, 20, 10, 8)),
    ("Recent failures", "table", f"""
SELECT ts, team_name AS team, requested_model, deployment, status, http_status, error_code, attempts, trace_id
FROM {T} WHERE {F} AND status != 'ok'
ORDER BY ts DESC LIMIT 50""", "short", (0, 28, 24, 8)),
    ("Slowest traces (OpenTelemetry)", "table", """
SELECT Timestamp AS time, TraceId AS trace_id, SpanAttributes['team'] AS team,
       SpanAttributes['gen_ai.request.model'] AS model, round(Duration / 1e6, 1) AS duration_ms
FROM otel.otel_traces
WHERE ServiceName = 'routellm-gateway' AND SpanName = 'chat_completions' AND $__timeFilter(Timestamp)
ORDER BY Duration DESC LIMIT 20""", "short", (0, 36, 24, 8)),
]


def panel(i, title, ptype, sql, unit, grid):
    x, y, w, h = grid
    fmt = 1  # table frames; time series panels read the `time` column
    p = {
        "id": i + 1,
        "title": title,
        "type": ptype,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "targets": [{
            "refId": "A", "datasource": DS, "editorType": "sql", "format": fmt,
            "queryType": "timeseries" if ptype == "timeseries" else "table",
            "rawSql": sql.strip(),
        }],
        "options": {},
    }
    if ptype == "stat":
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "none", "textMode": "value"}
        p["fieldConfig"]["defaults"]["decimals"] = 2 if unit != "short" else 0
    if ptype == "timeseries":
        p["fieldConfig"]["defaults"]["custom"] = {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 10}
    return p


def build():
    team_var = {
        "name": "team", "label": "Team", "type": "query", "datasource": DS,
        "query": f"SELECT DISTINCT team_name FROM {T} ORDER BY team_name",
        "definition": f"SELECT DISTINCT team_name FROM {T} ORDER BY team_name",
        "includeAll": True, "multi": True, "refresh": 2,
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
    }
    return {
        "uid": "routellm-gateway",
        "title": "RouteLLM Gateway",
        "tags": ["llmops", "routellm"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "10s",
        "time": {"from": "now-1h", "to": "now"},
        "templating": {"list": [team_var]},
        "panels": [panel(i, *p) for i, p in enumerate(PANELS)],
    }


if __name__ == "__main__":
    out = pathlib.Path(__file__).resolve().parent.parent / "deploy/grafana/dashboards/routellm.json"
    out.write_text(json.dumps(build(), indent=2) + "\n")
    print(f"wrote {out} ({len(PANELS)} panels)")
