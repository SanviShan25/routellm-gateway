//! M3: budgets, rate limits, Postgres-backed teams and keys, admin API.
//!
//! Tests that need Redis or Postgres read REDIS_URL / DATABASE_URL and skip without them.

mod common;

use common::*;
use serde_json::{json, Value};

fn teams(rpm: u32, tpm: u32, budget: f64) -> String {
    format!(
        r#"
static_teams:
  - {{ name: limited, api_keys: ["rlg-limited"], pii_mode: off, rpm: {rpm}, tpm: {tpm}, monthly_budget_usd: {budget} }}
"#
    )
}

async fn budget_blocks_after_spend(storage: &str) {
    let h = start(&format!("{}{storage}", teams(100, 1_000_000, 0.000001))).await;
    let (s, _, v) = h
        .chat_json("rlg-limited", user("claude-haiku", "spend some money"))
        .await;
    assert_eq!(s, 200, "{v}");
    h.wait_events(1).await; // spend is recorded asynchronously
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let (s, _, v) = h.chat_json("rlg-limited", user("claude-haiku", "and more")).await;
    assert_eq!(s, 402, "{v}");
    assert_eq!(v["error"]["code"], "budget_exceeded");
    assert_eq!(v["error"]["type"], "insufficient_quota");
    assert_eq!(h.mock.count(), 1);
    let ev = h.wait_events(2).await;
    assert_eq!(ev[1].status, "budget_exceeded");
}

async fn rpm_limit(storage: &str) {
    let h = start(&format!("{}{storage}", teams(2, 1_000_000, 100.0))).await;
    for _ in 0..2 {
        assert_eq!(h.chat_json("rlg-limited", user("gpt-mini", "hi")).await.0, 200);
    }
    let (s, headers, v) = h.chat_json("rlg-limited", user("gpt-mini", "hi")).await;
    assert_eq!(s, 429, "{v}");
    assert_eq!(v["error"]["code"], "rate_limit_exceeded");
    assert_eq!(headers["retry-after"], "30");
    assert_eq!(h.mock.count(), 2, "rejected requests never reach a provider");
}

async fn tpm_limit_and_correction(storage: &str) {
    let h = start(&format!("{}{storage}", teams(100, 300, 100.0))).await;
    let mut body = user("gpt-mini", "hi");
    body["max_tokens"] = json!(200);
    // Estimate ~210 tokens fits in 300; actual usage is ~25, so the bucket is refunded
    // and the second request (another ~210 estimated) still fits.
    assert_eq!(h.chat_json("rlg-limited", body.clone()).await.0, 200);
    h.wait_events(1).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(h.chat_json("rlg-limited", body.clone()).await.0, 200);
    // A request estimated above what is left is rejected on the token limit.
    body["max_tokens"] = json!(290);
    let (s, _, v) = h.chat_json("rlg-limited", body).await;
    assert_eq!(s, 429, "{v}");
    assert!(v["error"]["message"].as_str().unwrap().contains("tokens-per-minute"));
}

#[tokio::test]
async fn memory_budget() {
    budget_blocks_after_spend("").await;
}
#[tokio::test]
async fn memory_rpm() {
    rpm_limit("").await;
}
#[tokio::test]
async fn memory_tpm() {
    tpm_limit_and_correction("").await;
}

#[tokio::test]
async fn redis_budget() {
    let Some(s) = storage(true, false) else { return };
    budget_blocks_after_spend(&s).await;
}
#[tokio::test]
async fn redis_rpm() {
    let Some(s) = storage(true, false) else { return };
    rpm_limit(&s).await;
}
#[tokio::test]
async fn redis_tpm() {
    let Some(s) = storage(true, false) else { return };
    tpm_limit_and_correction(&s).await;
}

#[tokio::test]
async fn admin_api_requires_postgres_for_writes_and_admin_key() {
    let h = start(STATIC_TEAMS).await;
    let url = format!("{}/admin/teams", h.url);
    assert_eq!(h.client.get(&url).send().await.unwrap().status(), 401);
    assert_eq!(
        h.client.get(&url).bearer_auth(KEY_A).send().await.unwrap().status(),
        401
    );
    let v: Value = h
        .client
        .get(&url)
        .bearer_auth("admin-secret")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["teams"].as_array().unwrap().len(), 2);
    let r = h
        .client
        .post(&url)
        .bearer_auth("admin-secret")
        .json(&json!({"name": "x"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 501);
}

#[tokio::test]
async fn postgres_team_lifecycle() {
    let Some(storage) = storage(true, true) else { return };
    let h = start(&storage).await;
    let admin = |r: reqwest::RequestBuilder| r.bearer_auth("admin-secret");
    let name = format!("team-{}", uuid::Uuid::new_v4().simple());

    // Create a team and a key.
    let r = admin(h.client.post(format!("{}/admin/teams", h.url)))
        .json(&json!({"name": name, "monthly_budget_usd": 5.0, "rpm": 100, "pii_mode": "off"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let team: Value = r.json().await.unwrap();
    let team_id = team["id"].as_str().unwrap().to_string();
    assert_eq!(team["pii_mode"], "off");
    assert_eq!(team["spend_this_month_usd"], 0.0);

    let dup = admin(h.client.post(format!("{}/admin/teams", h.url)))
        .json(&json!({"name": name}))
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status(), 409);

    let r = admin(h.client.post(format!("{}/admin/teams/{team_id}/keys", h.url)))
        .json(&json!({"name": "asksql-prod"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 201);
    let key: Value = r.json().await.unwrap();
    let api_key = key["key"].as_str().unwrap().to_string();
    let key_id = key["id"].as_str().unwrap().to_string();
    assert!(api_key.starts_with("rlg-"));

    // The key works and spend is tracked.
    let (s, _, v) = h
        .chat_json(&api_key, user("gpt-mini", "hello from postgres team"))
        .await;
    assert_eq!(s, 200, "{v}");
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.team_name, name);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let t: Value = admin(h.client.get(format!("{}/admin/teams/{team_id}", h.url)))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(t["spend_this_month_usd"].as_f64().unwrap() > 0.0, "{t}");

    // Lower the budget to zero: blocked immediately on this replica.
    let r = admin(h.client.patch(format!("{}/admin/teams/{team_id}", h.url)))
        .json(&json!({"monthly_budget_usd": 0.0}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(h.chat_json(&api_key, user("gpt-mini", "x")).await.0, 402);
    // Clearing the budget (null) unblocks.
    admin(h.client.patch(format!("{}/admin/teams/{team_id}", h.url)))
        .json(&json!({"monthly_budget_usd": null}))
        .send()
        .await
        .unwrap();
    assert_eq!(h.chat_json(&api_key, user("gpt-mini", "x")).await.0, 200);

    // Keys are listed by prefix only, and revocation takes effect.
    let keys: Value = admin(h.client.get(format!("{}/admin/teams/{team_id}/keys", h.url)))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(keys["keys"][0]["prefix"], api_key[..12]);
    assert!(
        keys.to_string().find(&api_key).is_none(),
        "full key must never be returned again"
    );
    let r = admin(h.client.delete(format!("{}/admin/keys/{key_id}", h.url)))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    assert_eq!(h.chat_json(&api_key, user("gpt-mini", "x")).await.0, 401);
}
