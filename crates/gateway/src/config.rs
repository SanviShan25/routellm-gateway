//! Gateway configuration, loaded from YAML with `${VAR}` / `${VAR:-default}` expansion.

use std::collections::HashMap;

use anyhow::{bail, Context};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    pub providers: Vec<ProviderConfig>,
    pub models: Vec<ModelConfig>,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub retry: RetryConfig,
    #[serde(default)]
    pub breaker: BreakerConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub pii: PiiConfig,
    #[serde(default)]
    pub limits: LimitDefaults,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub telemetry: TelemetryConfig,
    /// Teams defined in the file. Used when no Postgres is configured (local dev, tests).
    #[serde(default)]
    pub static_teams: Vec<StaticTeam>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "d_listen")]
    pub listen: String,
    /// Bearer token for the /admin API. Empty disables the admin API.
    #[serde(default)]
    pub admin_key: String,
    /// Whole-request deadline, including retries.
    #[serde(default = "d_request_timeout")]
    pub request_timeout_ms: u64,
}
fn d_listen() -> String {
    "0.0.0.0:8080".into()
}
fn d_request_timeout() -> u64 {
    120_000
}
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: d_listen(),
            admin_key: String::new(),
            request_timeout_ms: d_request_timeout(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ProviderKind {
    /// Any OpenAI-compatible Chat Completions API (OpenAI, Groq, Together, Ollama, vLLM...).
    Openai,
    /// Anthropic Messages API.
    Anthropic,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    pub name: String,
    pub kind: ProviderKind,
    /// Base URL including the version segment, e.g. `https://api.openai.com/v1`.
    pub base_url: String,
    #[serde(default)]
    pub api_key: String,
    /// Per-attempt timeout to first byte (and whole body for non-streaming calls).
    #[serde(default = "d_provider_timeout")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}
fn d_provider_timeout() -> u64 {
    30_000
}

/// A concrete deployment: one model on one provider, with its price and a quality score.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelConfig {
    /// Name clients may request directly; also used in route candidate lists.
    pub id: String,
    pub provider: String,
    /// Model name sent upstream (defaults to `id`).
    #[serde(default)]
    pub upstream_model: Option<String>,
    /// USD per million input tokens.
    pub input_per_mtok: f64,
    /// USD per million output tokens.
    pub output_per_mtok: f64,
    /// Relative quality score 0-100 (from your own evals or public leaderboards).
    #[serde(default = "d_quality")]
    pub quality: u32,
}
fn d_quality() -> u32 {
    50
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    /// Cheapest candidate whose quality >= min_quality.
    Cheapest,
    /// Highest quality candidate whose blended price <= max_price_per_mtok.
    Best,
    /// Candidates in the order listed.
    Ordered,
}

impl std::str::FromStr for Policy {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        match s {
            "cheapest" => Ok(Policy::Cheapest),
            "best" => Ok(Policy::Best),
            "ordered" => Ok(Policy::Ordered),
            _ => Err(()),
        }
    }
}

/// A virtual model name that maps to several deployments plus a policy.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    pub name: String,
    pub policy: Policy,
    pub candidates: Vec<String>,
    #[serde(default)]
    pub min_quality: Option<u32>,
    /// Blended price cap (USD per million tokens, input and output averaged by the
    /// request's expected token mix).
    #[serde(default)]
    pub max_price_per_mtok: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryConfig {
    /// Attempts per candidate before moving to the next one.
    #[serde(default = "d_one")]
    pub attempts_per_candidate: u32,
    /// Upper bound on attempts across all candidates.
    #[serde(default = "d_max_attempts")]
    pub max_total_attempts: u32,
    #[serde(default = "d_backoff")]
    pub backoff_ms: u64,
}
fn d_one() -> u32 {
    1
}
fn d_max_attempts() -> u32 {
    4
}
fn d_backoff() -> u64 {
    50
}
impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            attempts_per_candidate: 1,
            max_total_attempts: d_max_attempts(),
            backoff_ms: d_backoff(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BreakerConfig {
    #[serde(default = "d_breaker_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "d_breaker_cooldown")]
    pub cooldown_ms: u64,
}
fn d_breaker_threshold() -> u32 {
    5
}
fn d_breaker_cooldown() -> u64 {
    30_000
}
impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: d_breaker_threshold(),
            cooldown_ms: d_breaker_cooldown(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum EmbedderConfig {
    /// Local feature-hashing embedder: no model download, catches near-duplicate
    /// phrasing (case, punctuation, word order, filler words). Not truly semantic.
    Hash {
        #[serde(default = "d_dims")]
        dims: usize,
    },
    /// Any OpenAI-compatible /embeddings endpoint (OpenAI, Ollama, TEI...).
    Openai {
        base_url: String,
        model: String,
        #[serde(default)]
        api_key: String,
        #[serde(default = "d_embed_timeout")]
        timeout_ms: u64,
    },
}
fn d_dims() -> usize {
    512
}
fn d_embed_timeout() -> u64 {
    2_000
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "d_embedder")]
    pub embedder: EmbedderConfig,
    /// Cosine similarity needed for a semantic hit.
    #[serde(default = "d_threshold")]
    pub similarity_threshold: f32,
    #[serde(default = "d_ttl")]
    pub ttl_seconds: u64,
    #[serde(default = "d_max_entries")]
    pub max_entries_per_namespace: usize,
    /// Requests with a higher temperature are not cached (they ask for variety).
    #[serde(default = "d_max_temp")]
    pub max_temperature: f64,
}
fn d_embedder() -> EmbedderConfig {
    EmbedderConfig::Hash { dims: d_dims() }
}
fn d_threshold() -> f32 {
    0.9
}
fn d_ttl() -> u64 {
    86_400
}
fn d_max_entries() -> usize {
    50_000
}
fn d_max_temp() -> f64 {
    1.0
}
impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            embedder: d_embedder(),
            similarity_threshold: d_threshold(),
            ttl_seconds: d_ttl(),
            max_entries_per_namespace: d_max_entries(),
            max_temperature: d_max_temp(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PiiMode {
    Off,
    #[default]
    Redact,
    Block,
}

impl std::str::FromStr for PiiMode {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        match s {
            "off" => Ok(PiiMode::Off),
            "redact" => Ok(PiiMode::Redact),
            "block" => Ok(PiiMode::Block),
            _ => Err(()),
        }
    }
}

impl PiiMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            PiiMode::Off => "off",
            PiiMode::Redact => "redact",
            PiiMode::Block => "block",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiiConfig {
    /// Presidio analyzer base URL, e.g. `http://presidio-analyzer:3000`. Optional.
    #[serde(default)]
    pub presidio_url: Option<String>,
    #[serde(default = "d_presidio_entities")]
    pub presidio_entities: Vec<String>,
    #[serde(default = "d_presidio_score")]
    pub presidio_score_threshold: f64,
    #[serde(default = "d_presidio_timeout")]
    pub presidio_timeout_ms: u64,
    /// If Presidio is down: true = continue with built-in detectors, false = reject.
    #[serde(default = "d_true")]
    pub fail_open: bool,
}
fn d_presidio_entities() -> Vec<String> {
    vec!["PERSON".into(), "LOCATION".into()]
}
fn d_presidio_score() -> f64 {
    0.6
}
fn d_presidio_timeout() -> u64 {
    800
}
fn d_true() -> bool {
    true
}
impl Default for PiiConfig {
    fn default() -> Self {
        Self {
            presidio_url: None,
            presidio_entities: d_presidio_entities(),
            presidio_score_threshold: d_presidio_score(),
            presidio_timeout_ms: d_presidio_timeout(),
            fail_open: true,
        }
    }
}

/// Defaults applied to teams that do not set their own values.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitDefaults {
    #[serde(default = "d_rpm")]
    pub rpm: u32,
    #[serde(default = "d_tpm")]
    pub tpm: u32,
    /// Output tokens assumed when the request does not set max_tokens.
    #[serde(default = "d_default_max_tokens")]
    pub default_max_tokens: u32,
}
fn d_rpm() -> u32 {
    600
}
fn d_tpm() -> u32 {
    200_000
}
fn d_default_max_tokens() -> u32 {
    512
}
impl Default for LimitDefaults {
    fn default() -> Self {
        Self {
            rpm: d_rpm(),
            tpm: d_tpm(),
            default_max_tokens: d_default_max_tokens(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    /// Redis URL. Without it, rate limits, spend and cache live in process memory.
    #[serde(default)]
    pub redis_url: Option<String>,
    /// Postgres URL. Without it, teams come from `static_teams`.
    #[serde(default)]
    pub postgres_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    #[serde(default = "d_service")]
    pub service_name: String,
    /// OTLP/HTTP endpoint, e.g. `http://otel-collector:4318`. Optional.
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    #[serde(default)]
    pub clickhouse: Option<ClickHouseConfig>,
    #[serde(default = "d_log_format")]
    pub log_format: String,
}
fn d_service() -> String {
    "routellm-gateway".into()
}
fn d_log_format() -> String {
    "text".into()
}
impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            service_name: d_service(),
            otlp_endpoint: None,
            clickhouse: None,
            log_format: d_log_format(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClickHouseConfig {
    /// HTTP interface, e.g. `http://clickhouse:8123`.
    pub url: String,
    #[serde(default = "d_ch_db")]
    pub database: String,
    #[serde(default = "d_ch_table")]
    pub table: String,
    #[serde(default = "d_ch_user")]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "d_ch_batch")]
    pub batch_size: usize,
    #[serde(default = "d_ch_flush")]
    pub flush_interval_ms: u64,
}
fn d_ch_db() -> String {
    "routellm".into()
}
fn d_ch_table() -> String {
    "requests".into()
}
fn d_ch_user() -> String {
    "default".into()
}
fn d_ch_batch() -> usize {
    500
}
fn d_ch_flush() -> u64 {
    2_000
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StaticTeam {
    pub name: String,
    pub api_keys: Vec<String>,
    #[serde(default)]
    pub monthly_budget_usd: Option<f64>,
    #[serde(default)]
    pub rpm: Option<u32>,
    #[serde(default)]
    pub tpm: Option<u32>,
    #[serde(default)]
    pub pii_mode: PiiMode,
    #[serde(default = "d_true")]
    pub cache_enabled: bool,
    #[serde(default)]
    pub allowed_models: Option<Vec<String>>,
}

/// Replaces `${VAR}` and `${VAR:-default}` with environment values.
pub fn expand_env(input: &str) -> anyhow::Result<String> {
    let re = regex::Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}").unwrap();
    let mut missing = Vec::new();
    let out = re.replace_all(input, |c: &regex::Captures| {
        let name = &c[1];
        match (std::env::var(name), c.get(2)) {
            (Ok(v), _) => v,
            (Err(_), Some(d)) => d.as_str().to_string(),
            (Err(_), None) => {
                missing.push(name.to_string());
                String::new()
            }
        }
    });
    if !missing.is_empty() {
        bail!("environment variables not set: {}", missing.join(", "));
    }
    Ok(out.into_owned())
}

impl Config {
    pub fn from_yaml(text: &str) -> anyhow::Result<Self> {
        let expanded = expand_env(text)?;
        let cfg: Config = serde_yaml::from_str(&expanded).context("parsing gateway config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load(path: &str) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
        Self::from_yaml(&text)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        let providers: Vec<&str> = self.providers.iter().map(|p| p.name.as_str()).collect();
        let mut model_ids = std::collections::HashSet::new();
        for m in &self.models {
            if !providers.contains(&m.provider.as_str()) {
                bail!("model {} references unknown provider {}", m.id, m.provider);
            }
            if !model_ids.insert(m.id.as_str()) {
                bail!("duplicate model id {}", m.id);
            }
        }
        for r in &self.routes {
            if model_ids.contains(r.name.as_str()) {
                bail!("route {} has the same name as a model", r.name);
            }
            if r.candidates.is_empty() {
                bail!("route {} has no candidates", r.name);
            }
            for c in &r.candidates {
                if !model_ids.contains(c.as_str()) {
                    bail!("route {} references unknown model {}", r.name, c);
                }
            }
        }
        if !(0.0..=1.0).contains(&self.cache.similarity_threshold) {
            bail!("cache.similarity_threshold must be between 0 and 1");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: &str = r#"
providers:
  - { name: p1, kind: openai, base_url: "http://x/v1", api_key: "${TEST_CFG_KEY:-dflt}" }
models:
  - { id: m1, provider: p1, input_per_mtok: 1, output_per_mtok: 2 }
routes:
  - { name: auto, policy: cheapest, candidates: [m1] }
"#;

    #[test]
    fn parses_minimal_config_with_defaults() {
        let c = Config::from_yaml(MIN).unwrap();
        assert_eq!(c.providers[0].api_key, "dflt");
        assert_eq!(c.retry.max_total_attempts, 4);
        assert!(!c.cache.enabled);
        assert_eq!(c.routes[0].policy, Policy::Cheapest);
    }

    #[test]
    fn rejects_unknown_model_in_route() {
        let bad = MIN.replace("candidates: [m1]", "candidates: [nope]");
        assert!(Config::from_yaml(&bad).is_err());
    }

    #[test]
    fn shipped_config_files_parse() {
        for f in ["gateway.docker.yaml", "gateway.local.yaml"] {
            let path = format!("{}/../../config/{f}", env!("CARGO_MANIFEST_DIR"));
            let cfg = Config::load(&path).unwrap_or_else(|e| panic!("{f}: {e:#}"));
            assert!(cfg.cache.enabled, "{f}");
            assert!(cfg.routes.iter().any(|r| r.name == "auto"), "{f}");
        }
    }

    #[test]
    fn missing_env_without_default_is_an_error() {
        assert!(expand_env("${SURELY_NOT_SET_12345}").is_err());
        assert_eq!(expand_env("a${SURELY_NOT_SET_12345:-b}c").unwrap(), "abc");
    }
}
