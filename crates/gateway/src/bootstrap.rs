//! Wires the configured backends into an `AppState`.

use std::sync::Arc;

use crate::{
    config::Config,
    keys::{KeyStore, StaticKeyStore},
    router::Router,
    server::{AppState, Shared},
    telemetry::usage::UsageSink,
};

pub struct Overrides {
    /// Replace the usage sink (tests capture events in memory).
    pub usage: Option<UsageSink>,
}

pub async fn build(cfg: Config, overrides: Overrides) -> anyhow::Result<Shared> {
    let cfg = Arc::new(cfg);
    let router = Router::new(&cfg)?;
    let keys: Arc<dyn KeyStore> = Arc::new(StaticKeyStore::new(&cfg.static_teams));
    let usage = overrides.usage.unwrap_or_else(UsageSink::noop);
    Ok(Arc::new(AppState {
        cfg,
        router,
        keys,
        usage,
    }))
}
