//! Teams and virtual API keys. Clients authenticate with a gateway key; provider keys
//! never leave the gateway.

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use serde::Serialize;

use crate::{
    config::{PiiMode, StaticTeam},
    util::sha256_hex,
};

#[derive(Debug, Clone, Serialize)]
pub struct Team {
    pub id: String,
    pub name: String,
    pub monthly_budget_usd: Option<f64>,
    pub rpm: Option<u32>,
    pub tpm: Option<u32>,
    pub pii_mode: PiiMode,
    pub cache_enabled: bool,
    pub allowed_models: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Principal {
    pub team: Arc<Team>,
    pub key_id: String,
}

#[async_trait]
pub trait KeyStore: Send + Sync {
    async fn authenticate(&self, api_key: &str) -> anyhow::Result<Option<Principal>>;
}

pub fn static_team(t: &StaticTeam) -> Team {
    Team {
        id: format!("static-{}", t.name),
        name: t.name.clone(),
        monthly_budget_usd: t.monthly_budget_usd,
        rpm: t.rpm,
        tpm: t.tpm,
        pii_mode: t.pii_mode,
        cache_enabled: t.cache_enabled,
        allowed_models: t.allowed_models.clone(),
    }
}

/// Keys from the config file (`static_teams`), hashed in memory.
pub struct StaticKeyStore {
    by_hash: HashMap<String, Principal>,
}

impl StaticKeyStore {
    pub fn new(teams: &[StaticTeam]) -> Self {
        let mut by_hash = HashMap::new();
        for t in teams {
            let team = Arc::new(static_team(t));
            for k in &t.api_keys {
                let hash = sha256_hex(k.as_bytes());
                by_hash.insert(
                    hash.clone(),
                    Principal {
                        team: team.clone(),
                        key_id: hash[..12].to_string(),
                    },
                );
            }
        }
        Self { by_hash }
    }
}

#[async_trait]
impl KeyStore for StaticKeyStore {
    async fn authenticate(&self, api_key: &str) -> anyhow::Result<Option<Principal>> {
        Ok(self.by_hash.get(&sha256_hex(api_key.as_bytes())).cloned())
    }
}

/// Extracts the key from `Authorization: Bearer ...` or `x-api-key` (Anthropic SDK style).
pub fn extract_key(headers: &axum::http::HeaderMap) -> Option<String> {
    if let Some(v) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        let v = v.trim();
        if let Some(k) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            return Some(k.trim().to_string());
        }
    }
    headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
}

/// Tries each store in order (config-file keys first, then Postgres).
pub struct ChainKeyStore(pub Vec<Arc<dyn KeyStore>>);

#[async_trait]
impl KeyStore for ChainKeyStore {
    async fn authenticate(&self, api_key: &str) -> anyhow::Result<Option<Principal>> {
        for s in &self.0 {
            if let Some(p) = s.authenticate(api_key).await? {
                return Ok(Some(p));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn static_store_authenticates_by_hash() {
        let s = StaticKeyStore::new(&[StaticTeam {
            name: "a".into(),
            api_keys: vec!["k1".into()],
            monthly_budget_usd: Some(5.0),
            rpm: None,
            tpm: None,
            pii_mode: PiiMode::Redact,
            cache_enabled: true,
            allowed_models: None,
        }]);
        let p = s.authenticate("k1").await.unwrap().unwrap();
        assert_eq!(p.team.name, "a");
        assert!(s.authenticate("k2").await.unwrap().is_none());
    }

    #[test]
    fn extracts_keys() {
        let mut h = axum::http::HeaderMap::new();
        h.insert("authorization", "Bearer  abc ".parse().unwrap());
        assert_eq!(extract_key(&h).unwrap(), "abc");
        let mut h = axum::http::HeaderMap::new();
        h.insert("x-api-key", "xyz".parse().unwrap());
        assert_eq!(extract_key(&h).unwrap(), "xyz");
    }
}
