//! M4: semantic cache.

mod common;

use std::time::Duration;

use common::*;
use mock_llm::MockConfig;
use serde_json::{json, Value};

const CACHE: &str = "cache: { enabled: true, similarity_threshold: 0.9, ttl_seconds: 60 }\n";

fn cfg(extra: &str) -> String {
    format!("{STATIC_TEAMS}{CACHE}{extra}")
}

/// Cache writes happen in the background after the response is sent.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(60)).await;
}

fn with_system(q: &str, system: &str) -> Value {
    json!({"model": "gpt-mini", "messages": [{"role": "system", "content": system}, {"role": "user", "content": q}]})
}

#[tokio::test]
async fn exact_hit_skips_the_provider_and_costs_nothing() {
    let h = start(&cfg("")).await;
    let (_, h1, v1) = h
        .chat_json(KEY_A, user("gpt-mini", "How many orders shipped in March?"))
        .await;
    assert_eq!(h1["x-routellm-cache"], "miss");
    settle().await;
    let (s, h2, v2) = h
        .chat_json(KEY_A, user("gpt-mini", "How many orders  shipped in MARCH?"))
        .await;
    assert_eq!(s, 200);
    assert_eq!(h2["x-routellm-cache"], "hit");
    assert_eq!(h2["x-routellm-cache-match"], "exact");
    assert_eq!(
        v1["choices"][0]["message"]["content"],
        v2["choices"][0]["message"]["content"]
    );
    assert_ne!(v1["id"], v2["id"]);
    assert_eq!(h.mock.count(), 1);
    let ev = h.wait_events(2).await;
    assert_eq!(ev[1].cache, "hit");
    assert_eq!(ev[1].cost_usd, 0.0);
    assert!(ev[1].saved_usd > 0.0 && (ev[1].saved_usd - ev[0].cost_usd).abs() < 1e-12);
}

#[tokio::test]
async fn rephrased_question_is_a_semantic_hit() {
    let h = start(&cfg("")).await;
    h.chat_json(KEY_A, user("gpt-mini", "What are the top customers by revenue?"))
        .await;
    settle().await;
    let (_, headers, _) = h
        .chat_json(
            KEY_A,
            user("gpt-mini", "Can you show me the top customers by revenue please"),
        )
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert_eq!(headers["x-routellm-cache-match"], "semantic");
    let sim: f32 = headers["x-routellm-cache-similarity"]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(sim >= 0.9);
    assert_eq!(h.mock.count(), 1);
}

#[tokio::test]
async fn different_numbers_negations_or_topics_miss() {
    let h = start(&cfg("")).await;
    h.chat_json(KEY_A, user("gpt-mini", "top 5 customers by revenue")).await;
    h.chat_json(KEY_A, user("gpt-mini", "customers who placed an order this year"))
        .await;
    settle().await;
    for q in [
        "top 10 customers by revenue",
        "customers who never placed an order this year",
        "average delivery time per warehouse",
    ] {
        let (_, headers, _) = h.chat_json(KEY_A, user("gpt-mini", q)).await;
        assert_eq!(headers["x-routellm-cache"], "miss", "{q}");
    }
}

#[tokio::test]
async fn context_and_parameters_are_part_of_the_key() {
    let h = start(&cfg("")).await;
    h.chat_json(KEY_A, with_system("list tables", "schema v1")).await;
    settle().await;
    let (_, headers, _) = h.chat_json(KEY_A, with_system("list tables", "schema v2")).await;
    assert_eq!(headers["x-routellm-cache"], "miss");
    let mut body = with_system("list tables", "schema v1");
    body["max_tokens"] = json!(5);
    let (_, headers, _) = h.chat_json(KEY_A, body).await;
    assert_eq!(headers["x-routellm-cache"], "miss");
    let (_, headers, _) = h.chat_json(KEY_A, with_system("list tables", "schema v1")).await;
    assert_eq!(headers["x-routellm-cache"], "hit");
}

#[tokio::test]
async fn teams_never_share_entries() {
    let h = start(&cfg("")).await;
    h.chat_json(KEY_A, user("gpt-mini", "secret team a question")).await;
    settle().await;
    let (_, headers, _) = h.chat_json(KEY_B, user("gpt-mini", "secret team a question")).await;
    assert_eq!(headers["x-routellm-cache"], "miss");
}

#[tokio::test]
async fn streamed_answers_are_cached_and_hits_can_stream() {
    let h = start(&cfg("")).await;
    let (_, _, data) = h
        .chat_stream(KEY_A, user("claude-haiku", "explain the refund policy"))
        .await;
    let original = stream_text(&data);
    settle().await;
    // Non-streaming hit of a streamed miss.
    let (_, headers, v) = h
        .chat_json(KEY_A, user("claude-haiku", "explain the refund policy"))
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert_eq!(v["choices"][0]["message"]["content"], original);
    assert_eq!(v["object"], "chat.completion");
    // Streaming hit.
    let mut body = user("claude-haiku", "Explain the refund policy");
    body["stream_options"] = json!({"include_usage": true});
    let (s, headers, data) = h.chat_stream(KEY_A, body).await;
    assert_eq!(s, 200);
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert_eq!(headers["content-type"], "text/event-stream");
    assert_eq!(stream_text(&data), original);
    assert!(data.iter().any(|d| d.contains("\"usage\"")));
    assert_eq!(data.last().unwrap(), "[DONE]");
    assert_eq!(h.mock.count(), 1);
}

#[tokio::test]
async fn bypasses() {
    let h = start(&cfg("")).await;
    let q = user("gpt-mini", "bypass me");
    h.chat_json(KEY_A, q.clone()).await;
    settle().await;
    // Client opt-out header.
    let r = h
        .client
        .post(format!("{}/v1/chat/completions", h.url))
        .bearer_auth(KEY_A)
        .header("x-routellm-cache", "off")
        .json(&q)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["x-routellm-cache"], "bypass");
    // High temperature asks for variety.
    let mut hot = q.clone();
    hot["temperature"] = json!(1.5);
    assert_eq!(h.chat_json(KEY_A, hot).await.1["x-routellm-cache"], "bypass");
    // Tool calls are not cached.
    let mut tools = q.clone();
    tools["tools"] = json!([{"type": "function", "function": {"name": "f", "parameters": {}}}]);
    assert_eq!(h.chat_json(KEY_A, tools).await.1["x-routellm-cache"], "bypass");
    assert_eq!(h.mock.count(), 4);
}

#[tokio::test]
async fn failed_or_cut_streams_are_not_cached() {
    let h = start(&cfg("")).await;
    h.chat_stream(KEY_A, user("breaks", "will break")).await;
    settle().await;
    let (_, _, data) = h.chat_stream(KEY_A, user("breaks", "will break")).await;
    assert!(
        data.last().unwrap().contains("stream_interrupted"),
        "second call must hit the provider again"
    );
    assert_eq!(h.mock.count(), 2);
}

#[tokio::test]
async fn entries_expire() {
    let h = start(&format!("{STATIC_TEAMS}cache: {{ enabled: true, ttl_seconds: 1 }}\n")).await;
    h.chat_json(KEY_A, user("gpt-mini", "short lived")).await;
    settle().await;
    assert_eq!(
        h.chat_json(KEY_A, user("gpt-mini", "short lived")).await.1["x-routellm-cache"],
        "hit"
    );
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(
        h.chat_json(KEY_A, user("gpt-mini", "short lived")).await.1["x-routellm-cache"],
        "miss"
    );
}

#[tokio::test]
async fn admin_cache_stats() {
    let h = start(&cfg("")).await;
    h.chat_json(KEY_A, user("gpt-mini", "stats question")).await;
    settle().await;
    h.chat_json(KEY_A, user("gpt-mini", "stats question")).await;
    let v: Value = h
        .client
        .get(format!("{}/admin/cache", h.url))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["hits_exact"], 1);
    assert_eq!(v["misses"], 1);
    assert_eq!(v["hit_rate"], 0.5);
}

/// Two gateway replicas sharing Redis: an answer cached by one is a semantic hit on the
/// other (index updates travel over Redis pub/sub), and a fresh replica rebuilds its
/// index from Redis on start-up.
#[tokio::test]
async fn replicas_share_the_cache_through_redis() {
    let Some(storage) = storage(true, false) else { return };
    let prefix = format!("t-{}", uuid::Uuid::new_v4().simple());
    let a = start_opts(MockConfig::default(), &cfg(&storage), Some(prefix.clone())).await;
    let b = start_opts(MockConfig::default(), &cfg(&storage), Some(prefix.clone())).await;
    settle().await; // let B subscribe
    a.chat_json(
        KEY_A,
        user("gpt-mini", "Which products had the most returns last quarter?"),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_, headers, _) = b
        .chat_json(
            KEY_A,
            user("gpt-mini", "which products had the most returns last quarter"),
        )
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert_eq!(b.mock.count(), 0);

    let c = start_opts(MockConfig::default(), &cfg(&storage), Some(prefix)).await;
    tokio::time::sleep(Duration::from_millis(300)).await; // index rebuild
    let (_, headers, _) = c
        .chat_json(
            KEY_A,
            user(
                "gpt-mini",
                "Please list the products that had the most returns last quarter",
            ),
        )
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert_eq!(headers["x-routellm-cache-match"], "semantic");
}

#[tokio::test]
async fn openai_compatible_embedder() {
    let extra = format!(
        "{STATIC_TEAMS}cache: {{ enabled: true, similarity_threshold: 0.95, embedder: {{ kind: openai, base_url: \"{{MOCK}}/v1\", model: text-embedding-3-small }} }}\n"
    );
    let h = start(&extra).await;
    h.chat_json(KEY_A, user("gpt-mini", "monthly active users by country"))
        .await;
    settle().await;
    let (_, headers, _) = h
        .chat_json(KEY_A, user("gpt-mini", "Monthly active users, by country!"))
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    let v: Value = h
        .client
        .get(format!("{}/admin/cache", h.url))
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["embedder"], "text-embedding-3-small");
}
