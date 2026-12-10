//! Semantic response cache.
//!
//! A request is split into two parts:
//! - the **namespace**: team, model, sampling parameters and every message except the
//!   last user message, hashed. It must match exactly.
//! - the **query**: the last user message. It is matched exactly first (hash lookup),
//!   then by embedding similarity within the namespace.
//!
//! A semantic hit also needs the same **guard signature**: the numbers and negations in
//! the question. "top 5 customers" must never be answered with "top 10 customers".

pub mod embed;
pub mod index;
pub mod store;

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::http::HeaderMap;
use serde_json::{json, Value};

use crate::{
    api::ChatRequest,
    config::CacheConfig,
    keys::Team,
    util::{sha256_hex, unix_ms},
};
use embed::Embedder;
use index::VectorIndex;
use store::{CacheStore, CachedEntry, RedisStore};

pub struct SemanticCache {
    cfg: CacheConfig,
    embedder: Box<dyn Embedder>,
    index: VectorIndex,
    store: Arc<dyn CacheStore>,
    redis: Option<Arc<RedisStore>>,
    hits_exact: AtomicU64,
    hits_semantic: AtomicU64,
    misses: AtomicU64,
}

pub struct Hit {
    pub response: Value,
    pub similarity: f32,
    pub exact: bool,
    pub deployment: String,
    pub saved_usd: f64,
}

/// What to store if the upstream call succeeds.
pub struct Pending {
    key: String,
    ns: String,
    query: String,
    vector: Option<Vec<f32>>,
    guard: String,
}

pub enum Lookup {
    Hit(Box<Hit>),
    Miss(Pending),
    Bypass(&'static str),
}

impl SemanticCache {
    pub fn new(
        cfg: CacheConfig,
        store: Arc<dyn CacheStore>,
        redis: Option<Arc<RedisStore>>,
    ) -> anyhow::Result<Arc<Self>> {
        let embedder = embed::build(&cfg.embedder)?;
        let cache = Arc::new(Self {
            index: VectorIndex::new(cfg.max_entries_per_namespace),
            cfg,
            embedder,
            store,
            redis,
            hits_exact: AtomicU64::new(0),
            hits_semantic: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        });
        cache.start_background();
        Ok(cache)
    }

    fn start_background(self: &Arc<Self>) {
        // Rebuild the in-process index from Redis, then follow other replicas' inserts.
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let Some(c) = weak.upgrade() else { return };
            match c.store.scan(1_000_000).await {
                Ok(entries) => {
                    let n = entries.len();
                    for (k, e) in entries {
                        c.index_entry(&k, &e);
                    }
                    if n > 0 {
                        tracing::info!(entries = n, "semantic cache index rebuilt");
                    }
                }
                Err(e) => tracing::warn!(error = %e, "could not rebuild cache index"),
            }
        });
        if let Some(redis) = &self.redis {
            let weak = Arc::downgrade(self);
            redis.subscribe(move |key| {
                let weak = weak.clone();
                tokio::spawn(async move {
                    if let Some(c) = weak.upgrade() {
                        if let Ok(Some(e)) = c.store.get(&key).await {
                            c.index_entry(&key, &e);
                        }
                    }
                });
            });
        }
    }

    fn index_entry(&self, key: &str, e: &CachedEntry) {
        if let Some(v) = e.vector() {
            self.index.insert(&e.ns, key, &v, &e.g, e.expires_at_ms);
        }
    }

    pub fn embedder_name(&self) -> String {
        self.embedder.name()
    }

    /// Why this request must not use the cache, if any.
    pub fn bypass_reason(&self, team: &Team, req: &ChatRequest, headers: &HeaderMap) -> Option<&'static str> {
        if !team.cache_enabled {
            return Some("team_disabled");
        }
        let header = |n: &str| {
            headers
                .get(n)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_ascii_lowercase()
        };
        if header("x-routellm-cache") == "off"
            || header("cache-control").contains("no-cache")
            || header("cache-control").contains("no-store")
        {
            return Some("client_opt_out");
        }
        if req.has_tools() {
            return Some("tools");
        }
        if req.temperature().unwrap_or(0.0) > self.cfg.max_temperature {
            return Some("temperature");
        }
        if req.raw.get("logprobs").and_then(Value::as_bool).unwrap_or(false) || req.raw.get("seed").is_some() {
            return Some("params");
        }
        None
    }

    pub async fn lookup(&self, team_id: &str, req: &ChatRequest) -> Lookup {
        let Some((ns, query)) = split(team_id, req) else {
            return Lookup::Bypass("no_user_message");
        };
        let key = sha256_hex(format!("{ns}\n{}", normalise(&query)).as_bytes())[..32].to_string();
        let guard = guard_signature(&query);
        let now = unix_ms();

        // 1. Exact match on the normalised question.
        match self.store.get(&key).await {
            Ok(Some(e)) if e.expires_at_ms > now => {
                self.hits_exact.fetch_add(1, Ordering::Relaxed);
                return Lookup::Hit(Box::new(Hit {
                    response: e.r,
                    similarity: 1.0,
                    exact: true,
                    deployment: e.dep,
                    saved_usd: e.cost,
                }));
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, "cache store unavailable");
                return Lookup::Bypass("store_error");
            }
        }

        // 2. Nearest neighbour in the namespace.
        let vector = match self.embedder.embed(&query).await {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::warn!(error = %e, embedder = %self.embedder.name(), "embedding failed; exact-match only");
                None
            }
        };
        if let Some(v) = &vector {
            if let Some(n) = self.index.search(&ns, v, &guard, self.cfg.similarity_threshold, now) {
                match self.store.get(&n.key).await {
                    Ok(Some(e)) if e.expires_at_ms > now => {
                        self.hits_semantic.fetch_add(1, Ordering::Relaxed);
                        return Lookup::Hit(Box::new(Hit {
                            response: e.r,
                            similarity: n.score,
                            exact: false,
                            deployment: e.dep,
                            saved_usd: e.cost,
                        }));
                    }
                    _ => self.index.remove(&ns, &n.key),
                }
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        Lookup::Miss(Pending {
            key,
            ns,
            query: normalise(&query),
            vector,
            guard,
        })
    }

    /// Stores a successful answer (in the background; never delays the response).
    pub fn store(self: &Arc<Self>, p: Pending, response: Value, deployment: &str, cost: f64) {
        let ttl = Duration::from_secs(self.cfg.ttl_seconds);
        let entry = CachedEntry {
            ns: p.ns,
            q: p.query,
            v: p.vector.as_deref().map(CachedEntry::encode_vector),
            g: p.guard,
            r: response,
            dep: deployment.to_string(),
            cost,
            expires_at_ms: unix_ms() + ttl.as_millis() as u64,
        };
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.store.put(&p.key, &entry, ttl).await {
                tracing::warn!(error = %e, "cache write failed");
                return;
            }
            this.index_entry(&p.key, &entry);
            if let Some(r) = &this.redis {
                if let Err(e) = r.publish(&p.key).await {
                    tracing::warn!(error = %e, "cache publish failed");
                }
            }
        });
    }

    pub fn stats(&self) -> Value {
        let exact = self.hits_exact.load(Ordering::Relaxed);
        let semantic = self.hits_semantic.load(Ordering::Relaxed);
        let misses = self.misses.load(Ordering::Relaxed);
        let total = exact + semantic + misses;
        json!({
            "embedder": self.embedder.name(),
            "similarity_threshold": self.cfg.similarity_threshold,
            "indexed_entries": self.index.len(),
            "hits_exact": exact,
            "hits_semantic": semantic,
            "misses": misses,
            "hit_rate": if total == 0 { 0.0 } else { (exact + semantic) as f64 / total as f64 },
        })
    }
}

/// (namespace hash, last user message). None if there is no user message.
fn split(team_id: &str, req: &ChatRequest) -> Option<(String, String)> {
    let messages = req.messages();
    let last_user = messages.iter().rposition(|m| m["role"] == "user")?;
    let query = req.last_user_text()?;
    let context: Vec<&Value> = messages
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != last_user)
        .map(|(_, m)| m)
        .collect();
    let mut params = req.raw.clone();
    if let Some(o) = params.as_object_mut() {
        for k in ["messages", "stream", "stream_options", "user", "model", "metadata"] {
            o.remove(k);
        }
    }
    // serde_json maps are sorted, so this serialisation is canonical.
    let material =
        json!({"team": team_id, "model": req.model(), "params": params, "context": context, "at": last_user});
    Some((sha256_hex(material.to_string().as_bytes())[..24].to_string(), query))
}

fn normalise(q: &str) -> String {
    q.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase()
}

/// Numbers and negations in the question. Two questions can only share an answer when
/// these match exactly, whatever their embedding similarity.
pub fn guard_signature(q: &str) -> String {
    let lower = q.to_lowercase();
    let mut numbers: Vec<String> = Vec::new();
    let mut cur = String::new();
    for c in lower.chars().chain(std::iter::once(' ')) {
        if c.is_ascii_digit() || (c == '.' && !cur.is_empty()) {
            cur.push(c);
        } else if !cur.is_empty() {
            numbers.push(cur.trim_end_matches('.').to_string());
            cur.clear();
        }
    }
    numbers.sort();
    let negations = lower
        .split(|c: char| !c.is_alphanumeric() && c != '\'')
        .filter(|w| {
            matches!(
                *w,
                "not" | "no" | "never" | "without" | "except" | "excluding" | "none" | "nor"
            ) || w.ends_with("n't")
        })
        .count();
    format!("{}|{}", numbers.join(","), negations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_catches_numbers_and_negation() {
        assert_eq!(guard_signature("top 5 customers in 2024"), "2024,5|0");
        assert_eq!(
            guard_signature("Top 5 customers in 2024."),
            guard_signature("top 5 customers in 2024")
        );
        assert_ne!(guard_signature("top 5 customers"), guard_signature("top 10 customers"));
        assert_ne!(
            guard_signature("customers who ordered"),
            guard_signature("customers who didn't order")
        );
        assert_eq!(guard_signature("revenue was 3.5 million"), "3.5|0");
    }

    #[test]
    fn namespace_depends_on_context_and_params_not_on_question() {
        let r = |sys: &str, temp: f64, q: &str| {
            ChatRequest::parse(
                json!({"model": "m", "temperature": temp, "messages": [
                    {"role": "system", "content": sys}, {"role": "user", "content": q}]})
                .to_string()
                .as_bytes(),
            )
            .unwrap()
        };
        let (a, qa) = split("t", &r("schema v1", 0.0, "q1")).unwrap();
        let (b, _) = split("t", &r("schema v1", 0.0, "q2")).unwrap();
        let (c, _) = split("t", &r("schema v2", 0.0, "q1")).unwrap();
        let (d, _) = split("t", &r("schema v1", 0.5, "q1")).unwrap();
        let (e, _) = split("other-team", &r("schema v1", 0.0, "q1")).unwrap();
        assert_eq!(qa, "q1");
        assert_eq!(a, b);
        assert!(a != c && a != d && a != e);
    }
}
