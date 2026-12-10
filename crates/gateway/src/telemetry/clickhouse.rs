//! Batches usage events and inserts them into ClickHouse over its HTTP interface.

use std::time::Duration;

use tokio::sync::mpsc;

use super::usage::UsageEvent;
use crate::config::ClickHouseConfig;

pub const CHANNEL_CAPACITY: usize = 50_000;

/// Starts the writer task and returns the sender the usage sink should use.
pub fn spawn(cfg: ClickHouseConfig) -> anyhow::Result<mpsc::Sender<UsageEvent>> {
    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
    tokio::spawn(run(cfg, client, rx));
    Ok(tx)
}

async fn run(cfg: ClickHouseConfig, client: reqwest::Client, mut rx: mpsc::Receiver<UsageEvent>) {
    let query = format!("INSERT INTO {}.{} FORMAT JSONEachRow", cfg.database, cfg.table);
    let url = format!("{}/", cfg.url.trim_end_matches('/'));
    let mut batch: Vec<UsageEvent> = Vec::with_capacity(cfg.batch_size);
    let mut tick = tokio::time::interval(Duration::from_millis(cfg.flush_interval_ms.max(50)));
    loop {
        tokio::select! {
            ev = rx.recv() => match ev {
                Some(ev) => {
                    batch.push(ev);
                    if batch.len() >= cfg.batch_size {
                        flush(&client, &url, &query, &cfg, &mut batch).await;
                    }
                }
                None => {
                    flush(&client, &url, &query, &cfg, &mut batch).await;
                    return;
                }
            },
            _ = tick.tick() => flush(&client, &url, &query, &cfg, &mut batch).await,
        }
    }
}

pub fn encode(batch: &[UsageEvent]) -> String {
    let mut body = String::with_capacity(batch.len() * 600);
    for ev in batch {
        if let Ok(line) = serde_json::to_string(ev) {
            body.push_str(&line);
            body.push('\n');
        }
    }
    body
}

async fn flush(client: &reqwest::Client, url: &str, query: &str, cfg: &ClickHouseConfig, batch: &mut Vec<UsageEvent>) {
    if batch.is_empty() {
        return;
    }
    let body = encode(batch);
    for attempt in 0..2 {
        let res = client
            .post(url)
            .query(&[("query", query), ("date_time_input_format", "best_effort")])
            .header("X-ClickHouse-User", &cfg.user)
            .header("X-ClickHouse-Key", &cfg.password)
            .body(body.clone())
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => {
                tracing::debug!(rows = batch.len(), "usage batch written to ClickHouse");
                batch.clear();
                return;
            }
            Ok(r) => {
                let status = r.status();
                let text = r.text().await.unwrap_or_default();
                tracing::warn!(%status, error = %text.chars().take(300).collect::<String>(), attempt, "ClickHouse insert failed");
            }
            Err(e) => tracing::warn!(error = %e, attempt, "ClickHouse unreachable"),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    tracing::error!(rows = batch.len(), "dropping usage batch after retries");
    batch.clear();
}
