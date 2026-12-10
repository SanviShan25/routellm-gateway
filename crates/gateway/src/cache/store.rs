//! Cache payload storage: Redis (shared, survives restarts) or process memory.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use base64::Engine;
use futures::StreamExt;
use parking_lot::Mutex;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::util::unix_ms;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedEntry {
    /// Namespace (team + model + parameters + earlier conversation).
    pub ns: String,
    /// Normalised last user message (for debugging and index rebuilds).
    pub q: String,
    /// Base64 little-endian f32 embedding, absent if embedding failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub v: Option<String>,
    /// Guard signature (numbers + negations) that must match for a semantic hit.
    pub g: String,
    /// OpenAI `chat.completion` object.
    pub r: Value,
    /// Deployment that produced the answer, and what it cost.
    pub dep: String,
    pub cost: f64,
    pub expires_at_ms: u64,
}

impl CachedEntry {
    pub fn encode_vector(v: &[f32]) -> String {
        let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_le_bytes()).collect();
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }
    pub fn vector(&self) -> Option<Vec<f32>> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(self.v.as_ref()?)
            .ok()?;
        Some(
            bytes
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                .collect(),
        )
    }
}

#[async_trait]
pub trait CacheStore: Send + Sync {
    async fn get(&self, key: &str) -> anyhow::Result<Option<CachedEntry>>;
    async fn put(&self, key: &str, entry: &CachedEntry, ttl: Duration) -> anyhow::Result<()>;
    /// All live entries, for rebuilding the index at start-up.
    async fn scan(&self, limit: usize) -> anyhow::Result<Vec<(String, CachedEntry)>>;
}

#[derive(Default)]
pub struct MemoryStore {
    map: Mutex<HashMap<String, CachedEntry>>,
}

#[async_trait]
impl CacheStore for MemoryStore {
    async fn get(&self, key: &str) -> anyhow::Result<Option<CachedEntry>> {
        let mut m = self.map.lock();
        match m.get(key) {
            Some(e) if e.expires_at_ms > unix_ms() => Ok(Some(e.clone())),
            Some(_) => {
                m.remove(key);
                Ok(None)
            }
            None => Ok(None),
        }
    }
    async fn put(&self, key: &str, entry: &CachedEntry, _ttl: Duration) -> anyhow::Result<()> {
        self.map.lock().insert(key.to_string(), entry.clone());
        Ok(())
    }
    async fn scan(&self, limit: usize) -> anyhow::Result<Vec<(String, CachedEntry)>> {
        Ok(self
            .map
            .lock()
            .iter()
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

pub struct RedisStore {
    conn: ConnectionManager,
    client: redis::Client,
    prefix: String,
}

impl RedisStore {
    pub fn new(client: redis::Client, conn: ConnectionManager, prefix: &str) -> Self {
        Self {
            conn,
            client,
            prefix: format!("{prefix}:cache"),
        }
    }

    fn key(&self, k: &str) -> String {
        format!("{}:e:{k}", self.prefix)
    }

    pub fn channel(&self) -> String {
        format!("{}:new", self.prefix)
    }

    /// Announces a new entry so other replicas add it to their in-process index.
    pub async fn publish(&self, key: &str) -> anyhow::Result<()> {
        let mut conn = self.conn.clone();
        let _: i64 = redis::cmd("PUBLISH")
            .arg(self.channel())
            .arg(key)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Calls `on_key` for every entry key published by any replica (including this one).
    pub fn subscribe(self: &Arc<Self>, on_key: impl Fn(String) + Send + Sync + 'static) {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                match this.client.get_async_pubsub().await {
                    Ok(mut ps) => {
                        if ps.subscribe(this.channel()).await.is_ok() {
                            let mut msgs = ps.on_message();
                            while let Some(m) = msgs.next().await {
                                if let Ok(k) = m.get_payload::<String>() {
                                    on_key(k);
                                }
                            }
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "cache pub/sub connection failed"),
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
}

#[async_trait]
impl CacheStore for RedisStore {
    async fn get(&self, key: &str) -> anyhow::Result<Option<CachedEntry>> {
        let mut conn = self.conn.clone();
        let v: Option<String> = redis::cmd("GET").arg(self.key(key)).query_async(&mut conn).await?;
        Ok(v.and_then(|s| serde_json::from_str(&s).ok()))
    }

    async fn put(&self, key: &str, entry: &CachedEntry, ttl: Duration) -> anyhow::Result<()> {
        let mut conn = self.conn.clone();
        let _: () = redis::cmd("SET")
            .arg(self.key(key))
            .arg(serde_json::to_string(entry)?)
            .arg("EX")
            .arg(ttl.as_secs().max(1))
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn scan(&self, limit: usize) -> anyhow::Result<Vec<(String, CachedEntry)>> {
        let mut conn = self.conn.clone();
        let pattern = format!("{}:e:*", self.prefix);
        let strip = format!("{}:e:", self.prefix);
        let mut cursor: u64 = 0;
        let mut out = Vec::new();
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(500)
                .query_async(&mut conn)
                .await?;
            if !keys.is_empty() {
                let vals: Vec<Option<String>> = redis::cmd("MGET").arg(&keys).query_async(&mut conn).await?;
                for (k, v) in keys.into_iter().zip(vals) {
                    if let Some(e) = v.and_then(|s| serde_json::from_str::<CachedEntry>(&s).ok()) {
                        out.push((k.trim_start_matches(&strip).to_string(), e));
                    }
                }
            }
            cursor = next;
            if cursor == 0 || out.len() >= limit {
                break;
            }
        }
        out.truncate(limit);
        Ok(out)
    }
}
