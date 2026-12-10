//! M1/M2: OpenAI-compatible surface, both adapters, streaming, routing, failover.

mod common;

use common::*;
use serde_json::{json, Value};

#[tokio::test]
async fn openai_passthrough_json() {
    let h = start(STATIC_TEAMS).await;
    let (status, headers, v) = h.chat_json(KEY_A, user("gpt-mini", "What is Rust?")).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["object"], "chat.completion");
    assert_eq!(v["model"], "gpt-mini");
    assert!(v["choices"][0]["message"]["content"]
        .as_str()
        .unwrap()
        .contains("What is Rust?"));
    assert_eq!(headers["x-routellm-provider"], "openai");
    assert!(headers.contains_key("x-request-id"));

    // The upstream saw the provider key and model name, never the client's gateway key.
    let got = h.mock.last().unwrap();
    assert_eq!(got.authorization.as_deref(), Some("Bearer sk-provider-openai"));
    assert_eq!(got.body["model"], "gpt-4o-mini");

    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.status, "ok");
    assert_eq!(ev.team_name, "team-a");
    assert!(ev.prompt_tokens > 0 && ev.completion_tokens > 0);
    assert!(ev.cost_usd > 0.0);
}

#[tokio::test]
async fn anthropic_adapter_json() {
    let h = start(STATIC_TEAMS).await;
    let body = json!({"model": "claude-haiku", "messages": [
        {"role": "system", "content": "be terse"}, {"role": "user", "content": "hello there"}]});
    let (status, _, v) = h.chat_json(KEY_A, body).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["object"], "chat.completion");
    assert_eq!(v["choices"][0]["finish_reason"], "stop");
    assert!(v["usage"]["total_tokens"].as_u64().unwrap() > 0);
    let got = h.mock.last().unwrap();
    assert_eq!(got.path, "/v1/messages");
    assert_eq!(got.api_key.as_deref(), Some("sk-provider-anthropic"));
    assert_eq!(got.body["system"], "be terse");
    assert_eq!(got.body["model"], "claude-3-5-haiku-latest");
}

#[tokio::test]
async fn openai_streaming_hides_usage_chunk_unless_asked() {
    let h = start(STATIC_TEAMS).await;
    let (status, headers, data) = h.chat_stream(KEY_A, user("gpt-mini", "stream please")).await;
    assert_eq!(status, 200);
    assert_eq!(headers["content-type"], "text/event-stream");
    assert_eq!(data.last().unwrap(), "[DONE]");
    assert!(stream_text(&data).contains("stream please"));
    assert!(
        data.iter().all(|d| !d.contains("\"usage\"")),
        "usage chunk leaked: {data:?}"
    );
    // Gateway still metered the stream, because it asked upstream for usage.
    assert_eq!(h.mock.last().unwrap().body["stream_options"]["include_usage"], true);
    let ev = &h.wait_events(1).await[0];
    assert!(ev.stream && ev.completion_tokens > 0 && ev.ttft_ms <= ev.latency_ms);

    let mut body = user("gpt-mini", "with usage");
    body["stream_options"] = json!({"include_usage": true});
    let (_, _, data) = h.chat_stream(KEY_A, body).await;
    assert!(data.iter().any(|d| d.contains("\"usage\"")));
}

#[tokio::test]
async fn anthropic_streaming_is_translated() {
    let h = start(STATIC_TEAMS).await;
    let (status, _, data) = h.chat_stream(KEY_A, user("claude-haiku", "translate my stream")).await;
    assert_eq!(status, 200);
    let first: Value = serde_json::from_str(&data[0]).unwrap();
    assert_eq!(first["object"], "chat.completion.chunk");
    assert_eq!(first["choices"][0]["delta"]["role"], "assistant");
    assert!(stream_text(&data).contains("translate my stream"));
    assert_eq!(data.last().unwrap(), "[DONE]");
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.provider, "anthropic");
    assert!(ev.prompt_tokens > 0 && ev.completion_tokens > 0);
}

#[tokio::test]
async fn auth_and_validation_errors() {
    let h = start(STATIC_TEAMS).await;
    let r = h
        .client
        .post(format!("{}/v1/chat/completions", h.url))
        .json(&user("gpt-mini", "x"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);
    let (s, _, v) = h.chat_json("wrong", user("gpt-mini", "x")).await;
    assert_eq!(s, 401);
    assert_eq!(v["error"]["code"], "invalid_api_key");
    let (s, _, v) = h.chat_json(KEY_A, user("nope", "x")).await;
    assert_eq!(s, 404);
    assert_eq!(v["error"]["code"], "model_not_found");
    let (s, _, _) = h.chat_json(KEY_A, json!({"model": "gpt-mini"})).await;
    assert_eq!(s, 400);
    let (s, _, _) = h.chat_json(KEY_B, user("claude-haiku", "x")).await;
    assert_eq!(s, 403, "team-b is restricted to gpt-mini");
    assert_eq!(h.mock.count(), 0, "nothing should reach the provider");
}

#[tokio::test]
async fn models_endpoint_lists_routes_and_models() {
    let h = start(STATIC_TEAMS).await;
    let v: Value = h
        .client
        .get(format!("{}/v1/models", h.url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"auto") && ids.contains(&"gpt-mini"));
}

#[tokio::test]
async fn cheapest_policy_picks_cheaper_model_and_header_overrides() {
    let h = start(STATIC_TEAMS).await;
    let (_, headers, _) = h.chat_json(KEY_A, user("auto", "hi")).await;
    assert_eq!(headers["x-routellm-deployment"], "gpt-mini");
    let r = h
        .client
        .post(format!("{}/v1/chat/completions", h.url))
        .bearer_auth(KEY_A)
        .header("x-routellm-policy", "best")
        .json(&user("auto", "hi"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-routellm-deployment"], "claude-haiku");
}

#[tokio::test]
async fn fails_over_on_500_after_retrying() {
    let h = start(STATIC_TEAMS).await;
    let (s, headers, v) = h.chat_json(KEY_A, user("fo-500", "x")).await;
    assert_eq!(s, 200, "{v}");
    assert_eq!(headers["x-routellm-deployment"], "gpt-mini");
    assert_eq!(headers["x-routellm-attempts"], "3"); // 2 tries on dead-500, then gpt-mini
    let ev = &h.wait_events(1).await[0];
    assert!(ev.fallback);
}

#[tokio::test]
async fn fails_over_across_providers_on_429() {
    let h = start(STATIC_TEAMS).await;
    let (s, headers, _) = h.chat_json(KEY_A, user("fo-429", "x")).await;
    assert_eq!(s, 200);
    assert_eq!(headers["x-routellm-provider"], "anthropic");
}

#[tokio::test]
async fn provider_auth_failure_moves_on_without_retrying() {
    let h = start(STATIC_TEAMS).await;
    let (s, headers, _) = h.chat_json(KEY_A, user("fo-401", "x")).await;
    assert_eq!(s, 200);
    assert_eq!(headers["x-routellm-attempts"], "2");
}

#[tokio::test]
async fn client_error_is_not_failed_over() {
    let h = start(STATIC_TEAMS).await;
    let (s, _, v) = h.chat_json(KEY_A, user("fo-400", "x")).await;
    assert_eq!(s, 400, "{v}");
    assert_eq!(h.mock.count(), 1);
}

#[tokio::test]
async fn all_candidates_down_returns_502() {
    let h = start(STATIC_TEAMS).await;
    let (s, _, v) = h.chat_json(KEY_A, user("all-down", "x")).await;
    assert_eq!(s, 502);
    assert!(v["error"]["message"].as_str().unwrap().contains("4 attempt(s) failed"));
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.status, "error");
    assert_eq!(ev.attempts, 4);
}

#[tokio::test]
async fn timeout_fails_over() {
    let h = start(STATIC_TEAMS).await;
    let t = std::time::Instant::now();
    let (s, headers, _) = h.chat_json(KEY_A, user("fo-slow", "x")).await;
    assert_eq!(s, 200);
    assert_eq!(headers["x-routellm-deployment"], "gpt-mini");
    assert!(
        t.elapsed().as_millis() < 1500,
        "timeouts should cut the slow provider off"
    );
}

#[tokio::test]
async fn stream_that_fails_before_first_chunk_fails_over() {
    let h = start(STATIC_TEAMS).await;
    let (s, headers, data) = h.chat_stream(KEY_A, user("fo-empty", "x")).await;
    assert_eq!(s, 200);
    assert_eq!(headers["x-routellm-provider"], "anthropic");
    assert_eq!(data.last().unwrap(), "[DONE]");
}

#[tokio::test]
async fn stream_that_breaks_mid_answer_reports_an_error_event() {
    let h = start(STATIC_TEAMS).await;
    let (s, _, data) = h.chat_stream(KEY_A, user("breaks", "x")).await;
    assert_eq!(s, 200);
    let last: Value = serde_json::from_str(data.last().unwrap()).unwrap();
    assert_eq!(last["error"]["code"], "stream_interrupted");
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.status, "error");
}

#[tokio::test]
async fn breaker_skips_a_failing_deployment() {
    let h = start(STATIC_TEAMS).await;
    // dead-500 fails twice per request; threshold 3 trips it during the 2nd request.
    h.chat_json(KEY_A, user("fo-500", "x")).await;
    h.chat_json(KEY_A, user("fo-500", "x")).await;
    let before = h.mock.count();
    let (s, headers, _) = h.chat_json(KEY_A, user("fo-500", "x")).await;
    assert_eq!(s, 200);
    assert_eq!(
        headers["x-routellm-attempts"], "1",
        "tripped deployment should be tried last"
    );
    assert_eq!(h.mock.count() - before, 1);
    let b: Value = h
        .client
        .get(format!("{}/admin/breakers", h.url))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(b["deployments"][0]["deployment"], "dead-500");
    assert_eq!(b["deployments"][0]["open"], true);
}
