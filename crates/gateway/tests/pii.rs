//! M5: PII redaction. The provider (mock) must never receive the raw values.
//! Presidio tests read PRESIDIO_URL and skip without it.

mod common;

use std::time::Duration;

use common::*;
use serde_json::Value;

const TEAMS: &str = r#"
static_teams:
  - { name: redactor, api_keys: ["rlg-redact"], pii_mode: redact }
  - { name: blocker,  api_keys: ["rlg-block"],  pii_mode: block }
  - { name: trusting, api_keys: ["rlg-off"],    pii_mode: off }
"#;

fn upstream_text(h: &Harness) -> String {
    h.mock.last().unwrap().body["messages"].to_string()
}

#[tokio::test]
async fn redacts_before_the_provider_sees_it() {
    let h = start(TEAMS).await;
    let prompt = "Refund card 4111 1111 1111 1111 for ravi.k@example.com, phone +91 98765 43210. Ravi says hi to ravi.k@example.com";
    let (s, _, _) = h.chat_json("rlg-redact", user("gpt-mini", prompt)).await;
    assert_eq!(s, 200);
    let sent = upstream_text(&h);
    for raw in ["4111", "ravi.k@example.com", "98765"] {
        assert!(!sent.contains(raw), "{raw} leaked upstream: {sent}");
    }
    assert!(sent.contains("<CREDIT_CARD_1>") && sent.contains("<PHONE_NUMBER_1>"));
    assert_eq!(
        sent.matches("<EMAIL_ADDRESS_1>").count(),
        2,
        "same value, same placeholder"
    );
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.pii_entities, 4);
    assert_eq!(ev.pii_types, vec!["CREDIT_CARD", "EMAIL_ADDRESS", "PHONE_NUMBER"]);
}

#[tokio::test]
async fn also_redacts_on_the_anthropic_path_and_in_system_prompts() {
    let h = start(TEAMS).await;
    let body = serde_json::json!({"model": "claude-haiku", "messages": [
        {"role": "system", "content": "Escalations go to boss@corp.example"},
        {"role": "user", "content": "my key is sk-proj-ABCDEFGHIJKLMNOPQRSTUVWXYZ123456"}]});
    assert_eq!(h.chat_json("rlg-redact", body).await.0, 200);
    let got = h.mock.last().unwrap().body;
    assert_eq!(got["system"], "Escalations go to <EMAIL_ADDRESS_1>");
    assert_eq!(got["messages"][0]["content"], "my key is <API_KEY_1>");
}

#[tokio::test]
async fn block_mode_rejects_without_calling_the_provider() {
    let h = start(TEAMS).await;
    let (s, _, v) = h
        .chat_json("rlg-block", user("gpt-mini", "my SSN is 123-45-6789"))
        .await;
    assert_eq!(s, 400);
    assert_eq!(v["error"]["code"], "pii_detected");
    assert!(v["error"]["message"].as_str().unwrap().contains("US_SSN"));
    assert!(!v.to_string().contains("6789"), "the error must not echo the value");
    assert_eq!(h.mock.count(), 0);
    let ev = &h.wait_events(1).await[0];
    assert_eq!(ev.status, "pii_blocked");
    // Clean prompts pass.
    assert_eq!(
        h.chat_json("rlg-block", user("gpt-mini", "top 5 products")).await.0,
        200
    );
}

#[tokio::test]
async fn off_mode_passes_through() {
    let h = start(TEAMS).await;
    h.chat_json("rlg-off", user("gpt-mini", "mail a@b.co")).await;
    assert!(upstream_text(&h).contains("a@b.co"));
}

#[tokio::test]
async fn cache_keys_use_redacted_text() {
    // Two customers asking the same question share one cached answer, and the cache
    // never stores either email address.
    let h = start(&format!("{TEAMS}cache: {{ enabled: true }}\n")).await;
    h.chat_json(
        "rlg-redact",
        user("gpt-mini", "Resend the invoice to anna@shop.example"),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    let (_, headers, v) = h
        .chat_json(
            "rlg-redact",
            user("gpt-mini", "Resend the invoice to omar@shop.example"),
        )
        .await;
    assert_eq!(headers["x-routellm-cache"], "hit");
    assert!(!v.to_string().contains("anna@"));
    assert_eq!(h.mock.count(), 1);
}

fn presidio_cfg(url: &str, fail_open: bool) -> String {
    format!(
        "{TEAMS}pii: {{ presidio_url: \"{url}\", presidio_entities: [PERSON, LOCATION], fail_open: {fail_open}, presidio_timeout_ms: 3000 }}\n"
    )
}

#[tokio::test]
async fn presidio_adds_names_and_places() {
    let Ok(url) = std::env::var("PRESIDIO_URL") else {
        eprintln!("PRESIDIO_URL not set; skipping");
        return;
    };
    let h = start(&presidio_cfg(&url, false)).await;
    let (s, _, v) = h
        .chat_json(
            "rlg-redact",
            user("gpt-mini", "Draft a reply to Priya Sharma from Mumbai at priya@x.com"),
        )
        .await;
    assert_eq!(s, 200, "{v}");
    let sent = upstream_text(&h);
    assert!(
        !sent.contains("Priya") && !sent.contains("Mumbai") && !sent.contains("priya@x.com"),
        "{sent}"
    );
    assert!(
        sent.contains("<PERSON_1>") && sent.contains("<LOCATION_1>") && sent.contains("<EMAIL_ADDRESS_1>"),
        "{sent}"
    );
}

#[tokio::test]
async fn presidio_outage_fail_open_vs_fail_closed() {
    // Nothing listens on port 9: connection refused.
    let h = start(&presidio_cfg("http://127.0.0.1:9", true)).await;
    let (s, _, _) = h.chat_json("rlg-redact", user("gpt-mini", "mail a@b.co")).await;
    assert_eq!(s, 200);
    assert!(upstream_text(&h).contains("<EMAIL_ADDRESS_1>"), "built-ins still apply");

    let h = start(&presidio_cfg("http://127.0.0.1:9", false)).await;
    let (s, _, v): (u16, _, Value) = h.chat_json("rlg-redact", user("gpt-mini", "mail a@b.co")).await;
    assert_eq!(s, 503, "{v}");
    assert_eq!(h.mock.count(), 0);
}
