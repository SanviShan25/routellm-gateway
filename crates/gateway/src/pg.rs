//! Postgres-backed teams and API keys, with an in-process lookup cache so the hot path
//! does not hit the database on every request.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use async_trait::async_trait;
use deadpool_postgres::{Pool, Runtime};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio_postgres::{NoTls, Row};
use uuid::Uuid;

use crate::{
    config::PiiMode,
    keys::{KeyStore, Principal, Team},
    util::{new_api_key, sha256_hex},
};

const MIGRATIONS: &[(&str, &str)] = &[("001_init", include_str!("../../../migrations/postgres/001_init.sql"))];

/// How long a key lookup is trusted. Revocations take effect within this window on
/// other replicas (immediately on the replica that served the admin call).
const POSITIVE_TTL: Duration = Duration::from_secs(30);
/// Unknown keys are cached briefly to blunt brute-force load on the database.
const NEGATIVE_TTL: Duration = Duration::from_secs(5);

pub struct PgStore {
    pool: Pool,
    cache: Mutex<HashMap<String, (Option<Principal>, Instant)>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamInput {
    pub name: Option<String>,
    /// Outer `None` = field absent (keep), `Some(None)` = explicit `null` (clear).
    #[serde(default, deserialize_with = "present")]
    pub monthly_budget_usd: Option<Option<f64>>,
    #[serde(default, deserialize_with = "present")]
    pub rpm: Option<Option<i32>>,
    #[serde(default, deserialize_with = "present")]
    pub tpm: Option<Option<i32>>,
    pub pii_mode: Option<PiiMode>,
    pub cache_enabled: Option<bool>,
    #[serde(default, deserialize_with = "present")]
    pub allowed_models: Option<Option<Vec<String>>>,
}

/// Distinguishes `{"x": null}` from a missing `x` (serde maps both to `None` otherwise).
fn present<'de, T, D>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Serialize)]
pub struct KeyInfo {
    pub id: String,
    pub team_id: String,
    pub name: String,
    pub prefix: String,
    pub created_at: String,
    pub revoked: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NewKey {
    pub id: String,
    pub team_id: String,
    pub name: String,
    /// Shown once. Only its hash is stored.
    pub key: String,
}

fn row_to_team(r: &Row) -> Team {
    let pii: String = r.get("pii_mode");
    Team {
        id: r.get::<_, Uuid>("id").to_string(),
        name: r.get("name"),
        monthly_budget_usd: r.get("monthly_budget_usd"),
        rpm: r.get::<_, Option<i32>>("rpm").map(|v| v as u32),
        tpm: r.get::<_, Option<i32>>("tpm").map(|v| v as u32),
        pii_mode: pii.parse().unwrap_or_default(),
        cache_enabled: r.get("cache_enabled"),
        allowed_models: r.get("allowed_models"),
    }
}

const TEAM_COLS: &str =
    "t.id, t.name, t.monthly_budget_usd, t.rpm, t.tpm, t.pii_mode, t.cache_enabled, t.allowed_models";

impl PgStore {
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        let mut cfg = deadpool_postgres::Config::new();
        cfg.url = Some(url.to_string());
        cfg.pool = Some(deadpool_postgres::PoolConfig::new(16));
        let pool = cfg
            .create_pool(Some(Runtime::Tokio1), NoTls)
            .context("creating Postgres pool")?;
        let store = Self {
            pool,
            cache: Mutex::new(HashMap::new()),
        };
        store.migrate().await?;
        Ok(store)
    }

    async fn migrate(&self) -> anyhow::Result<()> {
        let mut client = self.pool.get().await.context("connecting to Postgres")?;
        let tx = client.transaction().await?;
        // Serialise concurrent replicas starting at the same time.
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(7316231);
             CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());",
        )
        .await?;
        for (version, sql) in MIGRATIONS {
            let done = tx
                .query_opt("SELECT 1 FROM schema_migrations WHERE version = $1", &[version])
                .await?;
            if done.is_none() {
                tx.batch_execute(sql)
                    .await
                    .with_context(|| format!("migration {version}"))?;
                tx.execute("INSERT INTO schema_migrations (version) VALUES ($1)", &[version])
                    .await?;
                tracing::info!(%version, "applied migration");
            }
        }
        tx.commit().await?;
        Ok(())
    }

    pub fn invalidate_cache(&self) {
        self.cache.lock().clear();
    }

    pub async fn create_team(&self, input: &TeamInput) -> anyhow::Result<Team> {
        let name = input
            .name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .context("`name` is required")?;
        let client = self.pool.get().await?;
        let pii = input.pii_mode.unwrap_or_default().as_str();
        let row = client
            .query_one(
                &format!(
                    "INSERT INTO teams AS t (name, monthly_budget_usd, rpm, tpm, pii_mode, cache_enabled, allowed_models)
                     VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING {TEAM_COLS}"
                ),
                &[
                    &name,
                    &input.monthly_budget_usd.flatten(),
                    &input.rpm.flatten(),
                    &input.tpm.flatten(),
                    &pii,
                    &input.cache_enabled.unwrap_or(true),
                    &input.allowed_models.clone().flatten(),
                ],
            )
            .await?;
        Ok(row_to_team(&row))
    }

    /// Partial update: only fields present in the input change. `null` clears a limit.
    pub async fn update_team(&self, id: Uuid, input: &TeamInput) -> anyhow::Result<Option<Team>> {
        let client = self.pool.get().await?;
        let row = client
            .query_opt(
                &format!(
                    "UPDATE teams AS t SET
                        name = COALESCE($2, t.name),
                        monthly_budget_usd = CASE WHEN $3 THEN $4 ELSE t.monthly_budget_usd END,
                        rpm = CASE WHEN $5 THEN $6 ELSE t.rpm END,
                        tpm = CASE WHEN $7 THEN $8 ELSE t.tpm END,
                        pii_mode = COALESCE($9, t.pii_mode),
                        cache_enabled = COALESCE($10, t.cache_enabled),
                        allowed_models = CASE WHEN $11 THEN $12 ELSE t.allowed_models END,
                        updated_at = now()
                     WHERE t.id = $1 RETURNING {TEAM_COLS}"
                ),
                &[
                    &id,
                    &input.name,
                    &input.monthly_budget_usd.is_some(),
                    &input.monthly_budget_usd.flatten(),
                    &input.rpm.is_some(),
                    &input.rpm.flatten(),
                    &input.tpm.is_some(),
                    &input.tpm.flatten(),
                    &input.pii_mode.map(|p| p.as_str()),
                    &input.cache_enabled,
                    &input.allowed_models.is_some(),
                    &input.allowed_models.clone().flatten(),
                ],
            )
            .await?;
        self.invalidate_cache();
        Ok(row.as_ref().map(row_to_team))
    }

    pub async fn get_team(&self, id: Uuid) -> anyhow::Result<Option<Team>> {
        let client = self.pool.get().await?;
        let row = client
            .query_opt(&format!("SELECT {TEAM_COLS} FROM teams t WHERE t.id = $1"), &[&id])
            .await?;
        Ok(row.as_ref().map(row_to_team))
    }

    pub async fn list_teams(&self) -> anyhow::Result<Vec<Team>> {
        let client = self.pool.get().await?;
        let rows = client
            .query(&format!("SELECT {TEAM_COLS} FROM teams t ORDER BY t.name"), &[])
            .await?;
        Ok(rows.iter().map(row_to_team).collect())
    }

    pub async fn create_key(&self, team_id: Uuid, name: &str) -> anyhow::Result<Option<NewKey>> {
        let key = new_api_key();
        let client = self.pool.get().await?;
        let row = client
            .query_opt(
                "INSERT INTO api_keys (team_id, name, key_hash, key_prefix)
                 SELECT id, $2, $3, $4 FROM teams WHERE id = $1 RETURNING id",
                &[&team_id, &name, &sha256_hex(key.as_bytes()), &key[..12].to_string()],
            )
            .await?;
        Ok(row.map(|r| NewKey {
            id: r.get::<_, Uuid>(0).to_string(),
            team_id: team_id.to_string(),
            name: name.to_string(),
            key,
        }))
    }

    pub async fn list_keys(&self, team_id: Uuid) -> anyhow::Result<Vec<KeyInfo>> {
        let client = self.pool.get().await?;
        let rows = client
            .query(
                "SELECT id, team_id, name, key_prefix, created_at::text AS created_at, revoked_at IS NOT NULL AS revoked
                 FROM api_keys WHERE team_id = $1 ORDER BY created_at",
                &[&team_id],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| KeyInfo {
                id: r.get::<_, Uuid>("id").to_string(),
                team_id: r.get::<_, Uuid>("team_id").to_string(),
                name: r.get("name"),
                prefix: r.get("key_prefix"),
                created_at: r.get("created_at"),
                revoked: r.get("revoked"),
            })
            .collect())
    }

    pub async fn revoke_key(&self, key_id: Uuid) -> anyhow::Result<bool> {
        let client = self.pool.get().await?;
        let n = client
            .execute(
                "UPDATE api_keys SET revoked_at = now() WHERE id = $1 AND revoked_at IS NULL",
                &[&key_id],
            )
            .await?;
        self.invalidate_cache();
        Ok(n == 1)
    }

    async fn lookup(&self, hash: &str) -> anyhow::Result<Option<Principal>> {
        let client = self.pool.get().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT {TEAM_COLS}, k.id AS key_id FROM api_keys k JOIN teams t ON t.id = k.team_id
                     WHERE k.key_hash = $1 AND k.revoked_at IS NULL"
                ),
                &[&hash],
            )
            .await?;
        Ok(row.map(|r| Principal {
            team: Arc::new(row_to_team(&r)),
            key_id: r.get::<_, Uuid>("key_id").to_string(),
        }))
    }
}

#[async_trait]
impl KeyStore for PgStore {
    async fn authenticate(&self, api_key: &str) -> anyhow::Result<Option<Principal>> {
        let hash = sha256_hex(api_key.as_bytes());
        if let Some((p, at)) = self.cache.lock().get(&hash) {
            let ttl = if p.is_some() { POSITIVE_TTL } else { NEGATIVE_TTL };
            if at.elapsed() < ttl {
                return Ok(p.clone());
            }
        }
        let p = self.lookup(&hash).await?;
        let mut cache = self.cache.lock();
        if cache.len() > 100_000 {
            cache.clear();
        }
        cache.insert(hash, (p.clone(), Instant::now()));
        Ok(p)
    }
}
