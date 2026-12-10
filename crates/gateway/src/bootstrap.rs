//! Wires the configured backends into an `AppState`.

use std::sync::Arc;

use anyhow::Context;

use crate::{
    cache::{
        store::{CacheStore, MemoryStore, RedisStore},
        SemanticCache,
    },
    config::Config,
    keys::{static_team, ChainKeyStore, KeyStore, StaticKeyStore},
    limits::{Limiter, MemoryLimiter, RedisLimiter},
    pg::PgStore,
    router::Router,
    server::{AppState, Shared},
    telemetry::usage::UsageSink,
};

#[derive(Default)]
pub struct Overrides {
    /// Replace the usage sink (tests capture events in memory).
    pub usage: Option<UsageSink>,
    /// Namespace for Redis keys, so parallel test runs do not share counters.
    pub redis_prefix: Option<String>,
}

pub async fn build(cfg: Config, overrides: Overrides) -> anyhow::Result<Shared> {
    let cfg = Arc::new(cfg);
    let router = Router::new(&cfg)?;
    let prefix = overrides.redis_prefix.unwrap_or_else(|| "rl".into());

    let redis = match &cfg.storage.redis_url {
        Some(url) => {
            let client = redis::Client::open(url.as_str()).context("parsing redis_url")?;
            let conn = client.get_connection_manager().await.context("connecting to Redis")?;
            tracing::info!("using Redis for rate limits, spend and cache");
            Some((client, conn))
        }
        None => {
            tracing::warn!("no storage.redis_url: limits, spend and cache are per-process (dev mode)");
            None
        }
    };
    let limiter: Arc<dyn Limiter> = match &redis {
        Some((_, conn)) => Arc::new(RedisLimiter::with_prefix(conn.clone(), &prefix)),
        None => Arc::new(MemoryLimiter::default()),
    };

    let pg = match &cfg.storage.postgres_url {
        Some(url) => Some(Arc::new(PgStore::connect(url).await?)),
        None => None,
    };
    let static_keys: Arc<dyn KeyStore> = Arc::new(StaticKeyStore::new(&cfg.static_teams));
    let keys: Arc<dyn KeyStore> = match &pg {
        Some(pg) if cfg.static_teams.is_empty() => pg.clone(),
        Some(pg) => Arc::new(ChainKeyStore(vec![static_keys, pg.clone()])),
        None => static_keys,
    };
    let static_teams = cfg.static_teams.iter().map(static_team).collect();

    let cache = if cfg.cache.enabled {
        let (store, redis_store): (Arc<dyn CacheStore>, Option<Arc<RedisStore>>) = match &redis {
            Some((client, conn)) => {
                let r = Arc::new(RedisStore::new(client.clone(), conn.clone(), &prefix));
                (r.clone(), Some(r))
            }
            None => (Arc::new(MemoryStore::default()), None),
        };
        let c = SemanticCache::new(cfg.cache.clone(), store, redis_store)?;
        tracing::info!(embedder = %c.embedder_name(), threshold = cfg.cache.similarity_threshold, "semantic cache enabled");
        Some(c)
    } else {
        None
    };

    let pii = crate::pii::PiiEngine::new(&cfg.pii)?;
    if pii.has_presidio() {
        tracing::info!("PII: built-in detectors + Presidio");
    }

    let usage = match (overrides.usage, &cfg.telemetry.clickhouse) {
        (Some(u), _) => u,
        (None, Some(ch)) => {
            tracing::info!(url = %ch.url, table = %format!("{}.{}", ch.database, ch.table), "usage events -> ClickHouse");
            UsageSink::channel(crate::telemetry::clickhouse::spawn(ch.clone())?)
        }
        (None, None) => UsageSink::noop(),
    };
    Ok(Arc::new(AppState {
        cfg,
        router,
        keys,
        limiter,
        pg,
        static_teams,
        cache,
        pii,
        usage,
    }))
}
