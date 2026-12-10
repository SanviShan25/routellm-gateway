//! Turns a requested model name into an ordered list of deployments to try.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use serde::Serialize;

use crate::{
    config::{BreakerConfig, Config, Policy, RouteConfig},
    providers::Provider,
};

pub struct Deployment {
    pub id: String,
    pub provider: Arc<Provider>,
    pub upstream_model: String,
    pub input_per_mtok: f64,
    pub output_per_mtok: f64,
    pub quality: u32,
}

impl Deployment {
    pub fn cost_usd(&self, prompt_tokens: u32, completion_tokens: u32) -> f64 {
        (prompt_tokens as f64 * self.input_per_mtok + completion_tokens as f64 * self.output_per_mtok) / 1e6
    }

    /// Price per million tokens for this request's expected input/output mix.
    fn blended_price(&self, est_in: u32, est_out: u32) -> f64 {
        let total = (est_in + est_out).max(1) as f64;
        (est_in as f64 * self.input_per_mtok + est_out as f64 * self.output_per_mtok) / total
    }
}

/// Classic consecutive-failure circuit breaker per deployment.
pub struct Breaker {
    cfg: BreakerConfig,
    state: Mutex<HashMap<String, BreakerState>>,
}

#[derive(Default, Clone)]
struct BreakerState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

#[derive(Debug, Serialize)]
pub struct BreakerSnapshot {
    pub deployment: String,
    pub consecutive_failures: u32,
    pub open: bool,
    pub open_for_ms: u64,
}

impl Breaker {
    pub fn new(cfg: BreakerConfig) -> Self {
        Self {
            cfg,
            state: Mutex::new(HashMap::new()),
        }
    }

    /// Closed, or open but past its cooldown (half-open: let a trial request through).
    pub fn is_available(&self, id: &str) -> bool {
        match self.state.lock().get(id).and_then(|s| s.open_until) {
            Some(until) => Instant::now() >= until,
            None => true,
        }
    }

    pub fn record_success(&self, id: &str) {
        if let Some(s) = self.state.lock().get_mut(id) {
            *s = BreakerState::default();
        }
    }

    pub fn record_failure(&self, id: &str) {
        let mut map = self.state.lock();
        let s = map.entry(id.to_string()).or_default();
        s.consecutive_failures += 1;
        if s.consecutive_failures >= self.cfg.failure_threshold {
            s.open_until = Some(Instant::now() + Duration::from_millis(self.cfg.cooldown_ms));
        }
    }

    pub fn snapshot(&self) -> Vec<BreakerSnapshot> {
        let now = Instant::now();
        let mut out: Vec<_> = self
            .state
            .lock()
            .iter()
            .map(|(k, s)| {
                let open_for = s
                    .open_until
                    .map(|u| u.saturating_duration_since(now))
                    .unwrap_or_default();
                BreakerSnapshot {
                    deployment: k.clone(),
                    consecutive_failures: s.consecutive_failures,
                    open: !open_for.is_zero(),
                    open_for_ms: open_for.as_millis() as u64,
                }
            })
            .collect();
        out.sort_by(|a, b| a.deployment.cmp(&b.deployment));
        out
    }
}

pub struct Router {
    pub deployments: HashMap<String, Arc<Deployment>>,
    pub routes: HashMap<String, RouteConfig>,
    pub breaker: Breaker,
}

pub struct Plan {
    pub candidates: Vec<Arc<Deployment>>,
    pub policy: Policy,
}

impl Router {
    pub fn new(cfg: &Config) -> anyhow::Result<Self> {
        let mut providers = HashMap::new();
        for p in &cfg.providers {
            providers.insert(p.name.clone(), Arc::new(Provider::new(p)?));
        }
        let deployments = cfg
            .models
            .iter()
            .map(|m| {
                let d = Deployment {
                    id: m.id.clone(),
                    provider: providers[&m.provider].clone(),
                    upstream_model: m.upstream_model.clone().unwrap_or_else(|| m.id.clone()),
                    input_per_mtok: m.input_per_mtok,
                    output_per_mtok: m.output_per_mtok,
                    quality: m.quality,
                };
                (m.id.clone(), Arc::new(d))
            })
            .collect();
        let routes = cfg.routes.iter().map(|r| (r.name.clone(), r.clone())).collect();
        Ok(Self {
            deployments,
            routes,
            breaker: Breaker::new(cfg.breaker.clone()),
        })
    }

    pub fn model_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.routes.keys().chain(self.deployments.keys()).cloned().collect();
        names.sort();
        names
    }

    /// Ordered candidates for a request, or `None` if the model name is unknown.
    pub fn plan(&self, model: &str, policy_override: Option<Policy>, est_in: u32, est_out: u32) -> Option<Plan> {
        if let Some(route) = self.routes.get(model) {
            let policy = policy_override.unwrap_or(route.policy);
            let all: Vec<Arc<Deployment>> = route.candidates.iter().map(|c| self.deployments[c].clone()).collect();
            let mut ordered = order(all, policy, route, est_in, est_out);
            // Healthy deployments first; tripped ones stay as a last resort.
            ordered.sort_by_key(|d| !self.breaker.is_available(&d.id));
            return Some(Plan {
                candidates: ordered,
                policy,
            });
        }
        self.deployments.get(model).map(|d| Plan {
            candidates: vec![d.clone()],
            policy: Policy::Ordered,
        })
    }
}

fn order(
    mut all: Vec<Arc<Deployment>>,
    policy: Policy,
    route: &RouteConfig,
    est_in: u32,
    est_out: u32,
) -> Vec<Arc<Deployment>> {
    let cost = |d: &Deployment| d.blended_price(est_in, est_out);
    match policy {
        Policy::Ordered => all,
        Policy::Cheapest => {
            let min_q = route.min_quality.unwrap_or(0);
            let eligible: Vec<_> = all.iter().filter(|d| d.quality >= min_q).cloned().collect();
            let mut v = if eligible.is_empty() { all } else { eligible };
            v.sort_by(|a, b| cost(a).total_cmp(&cost(b)).then(b.quality.cmp(&a.quality)));
            v
        }
        Policy::Best => {
            if let Some(cap) = route.max_price_per_mtok {
                let eligible: Vec<_> = all.iter().filter(|d| cost(d) <= cap).cloned().collect();
                if !eligible.is_empty() {
                    all = eligible;
                }
            }
            all.sort_by(|a, b| b.quality.cmp(&a.quality).then(cost(a).total_cmp(&cost(b))));
            all
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> Config {
        Config::from_yaml(
            r#"
providers:
  - { name: p, kind: openai, base_url: "http://localhost:1/v1" }
models:
  - { id: cheap-bad,  provider: p, input_per_mtok: 0.05, output_per_mtok: 0.1, quality: 40 }
  - { id: cheap-ok,   provider: p, input_per_mtok: 0.15, output_per_mtok: 0.6, quality: 70 }
  - { id: mid,        provider: p, input_per_mtok: 0.8,  output_per_mtok: 4,   quality: 80 }
  - { id: premium,    provider: p, input_per_mtok: 3,    output_per_mtok: 15,  quality: 95 }
routes:
  - { name: auto, policy: cheapest, min_quality: 60, candidates: [premium, mid, cheap-ok, cheap-bad] }
  - { name: smart, policy: best, max_price_per_mtok: 5, candidates: [cheap-ok, premium, mid] }
  - { name: fixed, policy: ordered, candidates: [mid, cheap-ok] }
breaker: { failure_threshold: 2, cooldown_ms: 60000 }
"#,
        )
        .unwrap()
    }

    fn ids(p: &Plan) -> Vec<&str> {
        p.candidates.iter().map(|d| d.id.as_str()).collect()
    }

    #[test]
    fn cheapest_respects_min_quality() {
        let r = Router::new(&cfg()).unwrap();
        assert_eq!(
            ids(&r.plan("auto", None, 1000, 200).unwrap()),
            vec!["cheap-ok", "mid", "premium"]
        );
    }

    #[test]
    fn best_respects_price_cap() {
        let r = Router::new(&cfg()).unwrap();
        // premium blended at 1000 in/200 out = (3000+3000)/1200 = 5.0 -> within the cap
        assert_eq!(
            ids(&r.plan("smart", None, 1000, 200).unwrap()),
            vec!["premium", "mid", "cheap-ok"]
        );
        // output-heavy request makes premium too expensive
        assert_eq!(ids(&r.plan("smart", None, 100, 2000).unwrap()), vec!["mid", "cheap-ok"]);
    }

    #[test]
    fn ordered_and_direct_and_override() {
        let r = Router::new(&cfg()).unwrap();
        assert_eq!(ids(&r.plan("fixed", None, 10, 10).unwrap()), vec!["mid", "cheap-ok"]);
        assert_eq!(ids(&r.plan("premium", None, 10, 10).unwrap()), vec!["premium"]);
        assert_eq!(
            ids(&r.plan("fixed", Some(Policy::Cheapest), 10, 10).unwrap()),
            vec!["cheap-ok", "mid"]
        );
        assert!(r.plan("unknown", None, 10, 10).is_none());
    }

    #[test]
    fn tripped_breaker_moves_deployment_last() {
        let r = Router::new(&cfg()).unwrap();
        r.breaker.record_failure("cheap-ok");
        assert_eq!(ids(&r.plan("auto", None, 1000, 200).unwrap())[0], "cheap-ok"); // below threshold
        r.breaker.record_failure("cheap-ok");
        assert!(!r.breaker.is_available("cheap-ok"));
        assert_eq!(
            ids(&r.plan("auto", None, 1000, 200).unwrap()),
            vec!["mid", "premium", "cheap-ok"]
        );
        r.breaker.record_success("cheap-ok");
        assert!(r.breaker.is_available("cheap-ok"));
    }

    #[test]
    fn cost_math() {
        let r = Router::new(&cfg()).unwrap();
        let d = &r.deployments["premium"];
        assert!((d.cost_usd(1_000_000, 0) - 3.0).abs() < 1e-9);
        assert!((d.cost_usd(1000, 1000) - 0.018).abs() < 1e-9);
    }
}
