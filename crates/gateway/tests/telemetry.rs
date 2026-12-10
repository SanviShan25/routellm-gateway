//! M6: usage events reach ClickHouse (JSONEachRow over HTTP) and spans reach an OTLP
//! collector, continuing the caller's W3C trace. Uses fake receivers; the global tracing
//! subscriber can only be installed once per process, so this file has a single test.

use std::{sync::Arc, time::Duration};

use axum::{body::Bytes, extract::RawQuery, routing::post, Router};
use gateway::{bootstrap, config::Config, telemetry};
use parking_lot::Mutex;
use serde_json::Value;

type Log = Arc<Mutex<Vec<(String, Bytes)>>>;

async fn fake_receiver() -> (String, Log) {
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let l1 = log.clone();
    let l2 = log.clone();
    let app = Router::new()
        .route(
            "/",
            post(move |RawQuery(q): RawQuery, body: Bytes| async move {
                l1.lock().push((format!("ch?{}", q.unwrap_or_default()), body));
                "Ok."
            }),
        )
        .route(
            "/v1/traces",
            post(move |body: Bytes| async move {
                l2.lock().push(("otlp".into(), body));
                ""
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, log)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn usage_rows_and_traces_are_exported() {
    let (mock_url, _mock) = mock_llm::spawn(Default::default()).await;
    let (sink_url, log) = fake_receiver().await;
    let yaml = format!(
        r#"
server: {{ listen: "127.0.0.1:0" }}
providers: [{{ name: openai, kind: openai, base_url: "{mock_url}/v1" }}]
models: [{{ id: gpt-mini, provider: openai, input_per_mtok: 0.15, output_per_mtok: 0.6 }}]
static_teams: [{{ name: analytics, api_keys: ["rlg-t"], pii_mode: redact }}]
telemetry:
  service_name: routellm-test
  otlp_endpoint: "{sink_url}"
  clickhouse: {{ url: "{sink_url}", batch_size: 1, flush_interval_ms: 100, password: "pw" }}
"#
    );
    let cfg = Config::from_yaml(&yaml).unwrap();
    let guard = telemetry::otel::init(&cfg.telemetry).unwrap();
    let state = bootstrap::build(cfg, bootstrap::Overrides::default()).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway::server::app(state)).await.unwrap() });

    let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let r = reqwest::Client::new()
        .post(format!("{url}/v1/chat/completions"))
        .bearer_auth("rlg-t")
        .header("traceparent", format!("00-{trace_id}-00f067aa0ba902b7-01"))
        .json(
            &serde_json::json!({"model": "gpt-mini", "messages": [{"role": "user", "content": "email me at x@y.io"}]}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let request_id = r.headers()["x-request-id"].to_str().unwrap().to_string();

    // ClickHouse row.
    let mut row: Option<Value> = None;
    for _ in 0..100 {
        if let Some((q, body)) = log.lock().iter().find(|(k, _)| k.starts_with("ch?")).cloned() {
            assert!(
                q.contains("INSERT+INTO+routellm.requests+FORMAT+JSONEachRow") || q.contains("INSERT%20INTO"),
                "{q}"
            );
            row = Some(serde_json::from_slice(body.split(|b| *b == b'\n').next().unwrap()).unwrap());
            // scripts/validate_clickhouse.py inserts these exact bytes into real ClickHouse.
            if let Ok(path) = std::env::var("CH_SAMPLE_OUT") {
                std::fs::write(path, &body).unwrap();
            }
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let row = row.expect("no ClickHouse insert received");
    assert_eq!(row["request_id"], request_id);
    assert_eq!(row["team_name"], "analytics");
    assert_eq!(row["status"], "ok");
    assert_eq!(row["trace_id"], trace_id, "gateway span must join the caller's trace");
    assert_eq!(row["pii_types"], serde_json::json!(["EMAIL_ADDRESS"]));
    assert!(row["ts_ms"].as_u64().unwrap() > 1_700_000_000_000);

    // Spans: flushed on shutdown of the tracer provider.
    tokio::task::spawn_blocking(move || drop(guard)).await.unwrap();
    let otlp: Vec<Bytes> = log
        .lock()
        .iter()
        .filter(|(k, _)| k == "otlp")
        .map(|(_, b)| b.clone())
        .collect();
    assert!(!otlp.is_empty(), "no OTLP export received");
    let all: Vec<u8> = otlp.concat();
    let contains = |needle: &str| all.windows(needle.len()).any(|w| w == needle.as_bytes());
    for name in ["chat_completions", "provider_attempt", "pii_redaction", "routellm-test"] {
        assert!(contains(name), "span/resource {name} missing from OTLP payload");
    }
}
