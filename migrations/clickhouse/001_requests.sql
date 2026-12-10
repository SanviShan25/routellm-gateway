-- One row per gateway request. Written in batches by the gateway (JSONEachRow over HTTP).
CREATE DATABASE IF NOT EXISTS routellm;

CREATE TABLE IF NOT EXISTS routellm.requests
(
    ts_ms               UInt64,
    ts                  DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(toInt64(ts_ms), 'UTC'),
    request_id          String,
    trace_id            String,
    team_id             LowCardinality(String),
    team_name           LowCardinality(String),
    key_id              String,
    requested_model     LowCardinality(String),
    policy              LowCardinality(String),
    deployment          LowCardinality(String),
    provider            LowCardinality(String),
    upstream_model      LowCardinality(String),
    status              LowCardinality(String),
    http_status         UInt16,
    error_code          LowCardinality(String),
    cache               LowCardinality(String),
    cache_similarity    Float32,
    stream              Bool,
    prompt_tokens       UInt32,
    completion_tokens   UInt32,
    cost_usd            Float64,
    saved_usd           Float64,
    latency_ms          UInt32,
    upstream_latency_ms UInt32,
    ttft_ms             UInt32,
    overhead_ms         Float32,
    attempts            UInt8,
    fallback            Bool,
    pii_entities        UInt16,
    pii_types           Array(LowCardinality(String))
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (team_id, ts)
TTL toDateTime(ts) + INTERVAL 180 DAY;
