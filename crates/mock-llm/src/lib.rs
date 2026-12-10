//! A fake LLM provider that speaks the OpenAI Chat Completions and Anthropic Messages
//! wire formats. It lets the gateway be developed, tested and benchmarked without paid
//! API keys.
//!
//! Behaviour is chosen by an optional first path segment ("scenario"):
//!
//! | path prefix        | behaviour                                              |
//! |--------------------|--------------------------------------------------------|
//! | `/v1/...`          | succeed                                                |
//! | `/ok/v1/...`       | succeed                                                |
//! | `/fail500/v1/...`  | HTTP 500                                               |
//! | `/fail429/v1/...`  | HTTP 429                                               |
//! | `/fail401/v1/...`  | HTTP 401                                               |
//! | `/fail400/v1/...`  | HTTP 400                                               |
//! | `/slow{ms}/v1/...` | wait `ms` extra milliseconds, then succeed             |
//! | `/flaky{pct}/v1/...` | fail with 503 on `pct`% of requests (deterministic)  |
//! | `/midstream/v1/...`| streaming: send two chunks, then drop the connection   |
//! | `/emptystream/v1/...` | streaming: 200 OK, then close before any chunk     |

use std::{
    convert::Infallible,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes;
use parking_lot::Mutex;
use serde_json::{json, Value};

#[derive(Clone, Debug, Default)]
pub struct MockConfig {
    /// Base latency added before the first byte of every response.
    pub latency_ms: u64,
    /// Delay between streamed chunks.
    pub token_delay_ms: u64,
}

/// A request the mock received; tests use it to check what the gateway forwarded.
#[derive(Clone, Debug)]
pub struct Received {
    pub path: String,
    pub authorization: Option<String>,
    pub api_key: Option<String>,
    pub body: Value,
}

#[derive(Clone)]
pub struct MockState {
    cfg: MockConfig,
    counter: Arc<AtomicU64>,
    pub received: Arc<Mutex<Vec<Received>>>,
}

impl MockState {
    pub fn last(&self) -> Option<Received> {
        self.received.lock().last().cloned()
    }
    pub fn count(&self) -> usize {
        self.received.lock().len()
    }
}

pub fn app(cfg: MockConfig) -> (Router, MockState) {
    let state = MockState {
        cfg,
        counter: Arc::new(AtomicU64::new(0)),
        received: Arc::new(Mutex::new(Vec::new())),
    };
    let router = Router::new()
        .route("/v1/chat/completions", post(openai_default))
        .route("/{scenario}/v1/chat/completions", post(openai_scenario))
        .route("/v1/messages", post(anthropic_default))
        .route("/{scenario}/v1/messages", post(anthropic_scenario))
        .route("/v1/embeddings", post(embeddings))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state.clone());
    (router, state)
}

/// Starts the mock on an ephemeral port and returns its base URL (no trailing slash).
pub async fn spawn(cfg: MockConfig) -> (String, MockState) {
    let (router, state) = app(cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

#[derive(Debug, Clone, PartialEq)]
enum Scenario {
    Ok,
    Status(u16),
    Slow(u64),
    Flaky(u64),
    MidStream,
    EmptyStream,
}

fn parse_scenario(s: &str) -> Scenario {
    match s {
        "ok" => Scenario::Ok,
        "fail500" => Scenario::Status(500),
        "fail429" => Scenario::Status(429),
        "fail401" => Scenario::Status(401),
        "fail400" => Scenario::Status(400),
        "midstream" => Scenario::MidStream,
        "emptystream" => Scenario::EmptyStream,
        _ => {
            if let Some(ms) = s.strip_prefix("slow").and_then(|v| v.parse().ok()) {
                Scenario::Slow(ms)
            } else if let Some(p) = s.strip_prefix("flaky").and_then(|v| v.parse().ok()) {
                Scenario::Flaky(p)
            } else {
                Scenario::Ok
            }
        }
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

fn record(state: &MockState, path: &str, headers: &HeaderMap, body: &Value) {
    state.received.lock().push(Received {
        path: path.to_string(),
        authorization: headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(String::from),
        api_key: headers.get("x-api-key").and_then(|v| v.to_str().ok()).map(String::from),
        body: body.clone(),
    });
}

/// Text of every message, for token counting and for building the answer.
fn message_texts(body: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(sys) = body.get("system") {
        match sys {
            Value::String(s) => out.push(s.clone()),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .for_each(|t| out.push(t.to_string())),
            _ => {}
        }
    }
    for m in body.get("messages").and_then(Value::as_array).into_iter().flatten() {
        match m.get("content") {
            Some(Value::String(s)) => out.push(s.clone()),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .for_each(|t| out.push(t.to_string())),
            _ => {}
        }
    }
    out
}

fn last_user_text(body: &Value) -> String {
    body.get("messages")
        .and_then(Value::as_array)
        .and_then(|ms| {
            ms.iter()
                .rev()
                .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        })
        .map(|m| match m.get("content") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join(" "),
            _ => String::new(),
        })
        .unwrap_or_default()
}

/// Roughly 4 characters per token, at least 1.
fn count_tokens(texts: &[String]) -> u64 {
    texts
        .iter()
        .map(|t| (t.chars().count() as u64).div_ceil(4))
        .sum::<u64>()
        .max(1)
}

fn answer_for(body: &Value) -> String {
    let q: String = last_user_text(body).chars().take(80).collect();
    format!(
        "Mock answer from {}: you asked \"{}\".",
        body["model"].as_str().unwrap_or("?"),
        q
    )
}

fn words(answer: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (i, w) in answer.split(' ').enumerate() {
        out.push(if i == 0 { w.to_string() } else { format!(" {w}") });
    }
    out
}

/// Applies latency and failure behaviour. Returns `Some(response)` when the scenario
/// short-circuits with an error.
async fn pre(state: &MockState, sc: &Scenario, anthropic: bool) -> Option<Response> {
    let n = state.counter.fetch_add(1, Ordering::SeqCst);
    let mut delay = state.cfg.latency_ms;
    if let Scenario::Slow(ms) = sc {
        delay += ms;
    }
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let status = match sc {
        Scenario::Status(s) => Some(*s),
        // 37 is coprime with 100, so failures are spread evenly instead of in a burst.
        Scenario::Flaky(p) if (n * 37) % 100 < *p => Some(503),
        _ => None,
    };
    status.map(|s| {
        let code = StatusCode::from_u16(s).unwrap();
        let body = if anthropic {
            json!({"type":"error","error":{"type":"api_error","message":format!("mock failure {s}")}})
        } else {
            json!({"error":{"message":format!("mock failure {s}"),"type":"server_error","code":null}})
        };
        (code, Json(body)).into_response()
    })
}

fn sse_response(stream: impl futures::Stream<Item = Result<Bytes, Infallible>> + Send + 'static) -> Response {
    Response::builder()
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn openai_default(State(st): State<MockState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    openai(st, Scenario::Ok, "/v1/chat/completions".into(), headers, body).await
}

async fn openai_scenario(
    State(st): State<MockState>,
    Path(scenario): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let path = format!("/{scenario}/v1/chat/completions");
    openai(st, parse_scenario(&scenario), path, headers, body).await
}

async fn openai(st: MockState, sc: Scenario, path: String, headers: HeaderMap, body: Value) -> Response {
    record(&st, &path, &headers, &body);
    if let Some(r) = pre(&st, &sc, false).await {
        return r;
    }
    let model = body["model"].as_str().unwrap_or("mock").to_string();
    let prompt_tokens = count_tokens(&message_texts(&body));
    let answer = answer_for(&body);
    let completion_tokens = count_tokens(std::slice::from_ref(&answer));
    let id = format!("chatcmpl-{}", uuid::Uuid::new_v4().simple());
    let created = now();

    if !body["stream"].as_bool().unwrap_or(false) {
        return Json(json!({
            "id": id, "object": "chat.completion", "created": created, "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": answer},
                         "finish_reason": "stop"}],
            "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
                      "total_tokens": prompt_tokens + completion_tokens}
        }))
        .into_response();
    }

    let include_usage = body["stream_options"]["include_usage"].as_bool().unwrap_or(false);
    let delay = st.cfg.token_delay_ms;
    let pieces = words(&answer);
    let stream = async_stream::stream! {
        if sc == Scenario::EmptyStream {
            return;
        }
        let chunk = |delta: Value, finish: Value| {
            let v = json!({"id": id, "object": "chat.completion.chunk", "created": created,
                "model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]});
            Bytes::from(format!("data: {v}\n\n"))
        };
        yield Ok(chunk(json!({"role": "assistant", "content": ""}), Value::Null));
        for (i, p) in pieces.iter().enumerate() {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if sc == Scenario::MidStream && i == 1 {
                return; // connection drops mid-answer
            }
            yield Ok(chunk(json!({"content": p}), Value::Null));
        }
        yield Ok(chunk(json!({}), json!("stop")));
        if include_usage {
            let v = json!({"id": id, "object": "chat.completion.chunk", "created": created,
                "model": model, "choices": [],
                "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
                          "total_tokens": prompt_tokens + completion_tokens}});
            yield Ok(Bytes::from(format!("data: {v}\n\n")));
        }
        yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
    };
    sse_response(stream)
}

async fn anthropic_default(State(st): State<MockState>, headers: HeaderMap, Json(body): Json<Value>) -> Response {
    anthropic(st, Scenario::Ok, "/v1/messages".into(), headers, body).await
}

async fn anthropic_scenario(
    State(st): State<MockState>,
    Path(scenario): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let path = format!("/{scenario}/v1/messages");
    anthropic(st, parse_scenario(&scenario), path, headers, body).await
}

async fn anthropic(st: MockState, sc: Scenario, path: String, headers: HeaderMap, body: Value) -> Response {
    record(&st, &path, &headers, &body);
    if headers.get("anthropic-version").is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"type":"error","error":{"type":"invalid_request_error","message":"anthropic-version header is required"}})),
        )
            .into_response();
    }
    if body.get("max_tokens").and_then(Value::as_u64).is_none() {
        return (
            StatusCode::BAD_REQUEST,
            Json(
                json!({"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: Field required"}}),
            ),
        )
            .into_response();
    }
    if let Some(r) = pre(&st, &sc, true).await {
        return r;
    }
    let model = body["model"].as_str().unwrap_or("mock").to_string();
    let input_tokens = count_tokens(&message_texts(&body));
    let answer = answer_for(&body);
    let output_tokens = count_tokens(std::slice::from_ref(&answer));
    let id = format!("msg_{}", uuid::Uuid::new_v4().simple());

    if !body["stream"].as_bool().unwrap_or(false) {
        return Json(json!({
            "id": id, "type": "message", "role": "assistant", "model": model,
            "content": [{"type": "text", "text": answer}],
            "stop_reason": "end_turn", "stop_sequence": null,
            "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens}
        }))
        .into_response();
    }

    let delay = st.cfg.token_delay_ms;
    let pieces = words(&answer);
    let stream = async_stream::stream! {
        if sc == Scenario::EmptyStream {
            return;
        }
        let ev = |name: &str, data: Value| Bytes::from(format!("event: {name}\ndata: {data}\n\n"));
        yield Ok(ev("message_start", json!({"type": "message_start", "message": {
            "id": id, "type": "message", "role": "assistant", "model": model, "content": [],
            "stop_reason": null, "stop_sequence": null,
            "usage": {"input_tokens": input_tokens, "output_tokens": 1}}})));
        yield Ok(ev("content_block_start", json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""}})));
        yield Ok(ev("ping", json!({"type": "ping"})));
        for (i, p) in pieces.iter().enumerate() {
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if sc == Scenario::MidStream && i == 1 {
                return;
            }
            yield Ok(ev("content_block_delta", json!({"type": "content_block_delta", "index": 0,
                "delta": {"type": "text_delta", "text": p}})));
        }
        yield Ok(ev("content_block_stop", json!({"type": "content_block_stop", "index": 0})));
        yield Ok(ev("message_delta", json!({"type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": null},
            "usage": {"output_tokens": output_tokens}})));
        yield Ok(ev("message_stop", json!({"type": "message_stop"})));
    };
    sse_response(stream)
}

/// Deterministic bag-of-words embedding so the gateway's OpenAI-compatible embedder can be
/// tested against something real.
async fn embeddings(Json(body): Json<Value>) -> Response {
    let inputs: Vec<String> = match &body["input"] {
        Value::String(s) => vec![s.clone()],
        Value::Array(a) => a.iter().filter_map(|v| v.as_str().map(String::from)).collect(),
        _ => vec![],
    };
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(i, text)| {
            let mut v = vec![0f32; 64];
            for w in text
                .to_lowercase()
                .split(|c: char| !c.is_alphanumeric())
                .filter(|w| !w.is_empty())
            {
                let h = w
                    .bytes()
                    .fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619));
                v[(h % 64) as usize] += 1.0;
            }
            json!({"object": "embedding", "index": i, "embedding": v})
        })
        .collect();
    Json(json!({"object": "list", "data": data, "model": body["model"],
        "usage": {"prompt_tokens": 1, "total_tokens": 1}}))
    .into_response()
}
