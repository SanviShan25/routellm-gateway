#![allow(dead_code)]
//! Test harness: a mock provider plus a gateway on ephemeral ports.

use std::sync::Arc;

use futures::StreamExt;
use gateway::{
    bootstrap::{self, Overrides},
    config::Config,
    telemetry::usage::{UsageEvent, UsageSink},
};
use mock_llm::{MockConfig, MockState};
use parking_lot::Mutex;
use serde_json::{json, Value};

pub const KEY_A: &str = "rlg-test-team-a";
pub const KEY_B: &str = "rlg-test-team-b";

pub struct Harness {
    pub url: String,
    pub mock_url: String,
    pub mock: MockState,
    pub events: Arc<Mutex<Vec<UsageEvent>>>,
    pub client: reqwest::Client,
    pub state: gateway::server::Shared,
}

/// Providers pointing at mock scenarios, models and routes used across tests.
/// `extra` is appended verbatim (cache, pii, storage, teams...).
pub fn base_config(mock: &str, extra: &str) -> String {
    format!(
        r#"
server: {{ listen: "127.0.0.1:0", admin_key: "admin-secret", request_timeout_ms: 5000 }}
providers:
  - {{ name: openai,     kind: openai,    base_url: "{mock}/v1", api_key: "sk-provider-openai" }}
  - {{ name: anthropic,  kind: anthropic, base_url: "{mock}/v1", api_key: "sk-provider-anthropic" }}
  - {{ name: down500,    kind: openai,    base_url: "{mock}/fail500/v1" }}
  - {{ name: down429,    kind: openai,    base_url: "{mock}/fail429/v1" }}
  - {{ name: badkey,     kind: openai,    base_url: "{mock}/fail401/v1" }}
  - {{ name: rejects400, kind: openai,    base_url: "{mock}/fail400/v1" }}
  - {{ name: slow,       kind: openai,    base_url: "{mock}/slow2000/v1", timeout_ms: 150 }}
  - {{ name: midstream,  kind: openai,    base_url: "{mock}/midstream/v1" }}
  - {{ name: emptystream, kind: openai,   base_url: "{mock}/emptystream/v1" }}
models:
  - {{ id: gpt-mini,     provider: openai,    upstream_model: gpt-4o-mini, input_per_mtok: 0.15, output_per_mtok: 0.6, quality: 70 }}
  - {{ id: claude-haiku, provider: anthropic, upstream_model: claude-3-5-haiku-latest, input_per_mtok: 0.8, output_per_mtok: 4, quality: 75 }}
  - {{ id: dead-500,     provider: down500,    input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: dead-429,     provider: down429,    input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: dead-401,     provider: badkey,     input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: rejects,      provider: rejects400, input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: too-slow,     provider: slow,       input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: breaks,       provider: midstream,  input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
  - {{ id: empty,        provider: emptystream, input_per_mtok: 0.01, output_per_mtok: 0.01, quality: 90 }}
routes:
  - {{ name: auto,       policy: cheapest, min_quality: 60, candidates: [claude-haiku, gpt-mini] }}
  - {{ name: best,       policy: best, candidates: [gpt-mini, claude-haiku] }}
  - {{ name: fo-500,     policy: ordered, candidates: [dead-500, gpt-mini] }}
  - {{ name: fo-429,     policy: ordered, candidates: [dead-429, claude-haiku] }}
  - {{ name: fo-401,     policy: ordered, candidates: [dead-401, gpt-mini] }}
  - {{ name: fo-400,     policy: ordered, candidates: [rejects, gpt-mini] }}
  - {{ name: fo-slow,    policy: ordered, candidates: [too-slow, gpt-mini] }}
  - {{ name: fo-empty,   policy: ordered, candidates: [empty, claude-haiku] }}
  - {{ name: all-down,   policy: ordered, candidates: [dead-500, dead-429] }}
retry: {{ attempts_per_candidate: 2, max_total_attempts: 4, backoff_ms: 1 }}
breaker: {{ failure_threshold: 3, cooldown_ms: 60000 }}
{extra}
"#
    )
}

pub const STATIC_TEAMS: &str = r#"
static_teams:
  - { name: team-a, api_keys: ["rlg-test-team-a"], pii_mode: off }
  - { name: team-b, api_keys: ["rlg-test-team-b"], pii_mode: off, allowed_models: [gpt-mini] }
"#;

pub async fn start(extra: &str) -> Harness {
    start_with(MockConfig::default(), extra).await
}

pub async fn start_with(mock_cfg: MockConfig, extra: &str) -> Harness {
    start_opts(mock_cfg, extra, None).await
}

/// `redis_prefix`: share Redis state between gateways (simulates replicas).
pub async fn start_opts(mock_cfg: MockConfig, extra: &str, redis_prefix: Option<String>) -> Harness {
    let (mock_url, mock) = mock_llm::spawn(mock_cfg).await;
    // `{MOCK}` in `extra` is replaced by the mock's URL.
    let yaml = base_config(&mock_url, &extra.replace("{MOCK}", &mock_url));
    let cfg = Config::from_yaml(&yaml).expect("config");
    let (usage, events) = UsageSink::capture();
    let overrides = Overrides {
        usage: Some(usage),
        redis_prefix: Some(redis_prefix.unwrap_or_else(|| format!("t-{}", uuid::Uuid::new_v4().simple()))),
    };
    let state = bootstrap::build(cfg, overrides).await.expect("build");
    let app = gateway::server::app(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Harness {
        url,
        mock_url,
        mock,
        events,
        client: reqwest::Client::new(),
        state,
    }
}

impl Harness {
    pub async fn chat(&self, key: &str, body: Value) -> reqwest::Response {
        self.client
            .post(format!("{}/v1/chat/completions", self.url))
            .bearer_auth(key)
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    pub async fn chat_json(&self, key: &str, body: Value) -> (u16, reqwest::header::HeaderMap, Value) {
        let r = self.chat(key, body).await;
        let status = r.status().as_u16();
        let headers = r.headers().clone();
        let v: Value = r.json().await.unwrap_or(Value::Null);
        (status, headers, v)
    }

    /// Sends a streaming request and returns the parsed `data:` payloads (including "[DONE]").
    pub async fn chat_stream(&self, key: &str, mut body: Value) -> (u16, reqwest::header::HeaderMap, Vec<String>) {
        body["stream"] = json!(true);
        let r = self.chat(key, body).await;
        let status = r.status().as_u16();
        let headers = r.headers().clone();
        let mut buf = String::new();
        let mut s = r.bytes_stream();
        while let Some(b) = s.next().await {
            match b {
                Ok(b) => buf.push_str(&String::from_utf8_lossy(&b)),
                Err(_) => break,
            }
        }
        let data = buf
            .split("\n\n")
            .filter_map(|blk| blk.lines().find_map(|l| l.strip_prefix("data: ")).map(String::from))
            .collect();
        (status, headers, data)
    }

    /// Waits for the async usage event of the n-th request.
    pub async fn wait_events(&self, n: usize) -> Vec<UsageEvent> {
        for _ in 0..200 {
            if self.events.lock().len() >= n {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        self.events.lock().clone()
    }
}

pub fn user(model: &str, text: &str) -> Value {
    json!({"model": model, "messages": [{"role": "user", "content": text}]})
}

pub fn stream_text(data: &[String]) -> String {
    data.iter()
        .filter(|d| d.as_str() != "[DONE]")
        .filter_map(|d| serde_json::from_str::<Value>(d).ok())
        .filter_map(|v| v["choices"][0]["delta"]["content"].as_str().map(String::from))
        .collect()
}

/// `storage:` section pointing at real Redis/Postgres when the env vars are set.
/// Returns None when the needed backends are not available (test is skipped).
pub fn storage(redis: bool, postgres: bool) -> Option<String> {
    let mut out = String::from("storage:\n");
    if redis {
        out.push_str(&format!("  redis_url: \"{}\"\n", std::env::var("REDIS_URL").ok()?));
    }
    if postgres {
        out.push_str(&format!(
            "  postgres_url: \"{}\"\n",
            std::env::var("DATABASE_URL").ok()?
        ));
    }
    Some(out)
}
