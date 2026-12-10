//! Per-team rate limits (requests and tokens per minute) and monthly USD budgets.
//!
//! Both rate limits are token buckets that refill continuously; the Redis version checks
//! and consumes both buckets in one Lua script so that a request is either fully admitted
//! or not charged at all, and every gateway replica shares the same counters.

use std::{collections::HashMap, time::Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use redis::aio::ConnectionManager;

use crate::{
    config::LimitDefaults,
    keys::Team,
    util::{month_key, secs_until_next_month, unix_now},
};

#[derive(Debug, Clone, PartialEq)]
pub enum Admission {
    Ok,
    RateLimited { retry_after_ms: u64, limit: &'static str },
    BudgetExceeded { spent_usd: f64, budget_usd: f64 },
}

#[async_trait]
pub trait Limiter: Send + Sync {
    /// Checks the budget, then consumes one request and `tokens` estimated tokens.
    async fn admit(&self, team: &Team, tokens: u32, defaults: &LimitDefaults) -> anyhow::Result<Admission>;
    /// Corrects the token bucket once the real usage is known (`delta` = actual - estimate).
    async fn adjust_tokens(&self, team_id: &str, delta: i64) -> anyhow::Result<()>;
    /// Adds spend for the current month and returns the new total.
    async fn add_spend(&self, team_id: &str, usd: f64) -> anyhow::Result<f64>;
    async fn spend(&self, team_id: &str) -> anyhow::Result<f64>;
}

fn limits(team: &Team, d: &LimitDefaults) -> (f64, f64) {
    (
        team.rpm.unwrap_or(d.rpm).max(1) as f64,
        team.tpm.unwrap_or(d.tpm).max(1) as f64,
    )
}

// ---------------------------------------------------------------------------------------
// In-memory (single replica, dev and tests)
// ---------------------------------------------------------------------------------------

struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn refill(&mut self, cap: f64, now: Instant) {
        let per_ms = cap / 60_000.0;
        self.tokens = (self.tokens + now.duration_since(self.at).as_millis() as f64 * per_ms).min(cap);
        self.at = now;
    }
}

#[derive(Default)]
pub struct MemoryLimiter {
    buckets: Mutex<HashMap<String, Bucket>>,
    spend: Mutex<HashMap<String, f64>>,
}

impl MemoryLimiter {
    fn spend_key(team_id: &str) -> String {
        format!("{team_id}:{}", month_key(unix_now()))
    }
}

#[async_trait]
impl Limiter for MemoryLimiter {
    async fn admit(&self, team: &Team, tokens: u32, d: &LimitDefaults) -> anyhow::Result<Admission> {
        if let Some(budget) = team.monthly_budget_usd {
            let spent = self.spend(&team.id).await?;
            if spent >= budget {
                return Ok(Admission::BudgetExceeded {
                    spent_usd: spent,
                    budget_usd: budget,
                });
            }
        }
        let (rpm, tpm) = limits(team, d);
        let cost = (tokens as f64).min(tpm);
        let now = Instant::now();
        let rpm_key = format!("{}:rpm", team.id);
        let tpm_key = format!("{}:tpm", team.id);
        let mut b = self.buckets.lock();

        let r = b.entry(rpm_key.clone()).or_insert(Bucket { tokens: rpm, at: now });
        r.refill(rpm, now);
        if r.tokens < 1.0 {
            let wait = ((1.0 - r.tokens) / (rpm / 60_000.0)).ceil() as u64;
            return Ok(Admission::RateLimited {
                retry_after_ms: wait,
                limit: "requests",
            });
        }
        let t = b.entry(tpm_key).or_insert(Bucket { tokens: tpm, at: now });
        t.refill(tpm, now);
        if t.tokens < cost {
            let wait = ((cost - t.tokens) / (tpm / 60_000.0)).ceil() as u64;
            return Ok(Admission::RateLimited {
                retry_after_ms: wait,
                limit: "tokens",
            });
        }
        // Both buckets allow it: consume from both.
        t.tokens -= cost;
        if let Some(r) = b.get_mut(&rpm_key) {
            r.tokens -= 1.0;
        }
        Ok(Admission::Ok)
    }

    async fn adjust_tokens(&self, team_id: &str, delta: i64) -> anyhow::Result<()> {
        if let Some(t) = self.buckets.lock().get_mut(&format!("{team_id}:tpm")) {
            t.tokens -= delta as f64;
        }
        Ok(())
    }

    async fn add_spend(&self, team_id: &str, usd: f64) -> anyhow::Result<f64> {
        let mut s = self.spend.lock();
        let v = s.entry(Self::spend_key(team_id)).or_insert(0.0);
        *v += usd;
        Ok(*v)
    }

    async fn spend(&self, team_id: &str) -> anyhow::Result<f64> {
        Ok(self.spend.lock().get(&Self::spend_key(team_id)).copied().unwrap_or(0.0))
    }
}

// ---------------------------------------------------------------------------------------
// Redis (shared across replicas)
// ---------------------------------------------------------------------------------------

/// KEYS: rpm bucket, tpm bucket. ARGV: rpm cap, tpm cap, token cost.
/// Returns {admitted (0/1), retry_after_ms, which-limit}.
const ADMIT_LUA: &str = r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function load(key, cap)
  local v = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens, ts = tonumber(v[1]), tonumber(v[2])
  if tokens == nil then tokens, ts = cap, now end
  local rate = cap / 60000.0
  tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
  return tokens, rate
end
local rpm_cap, tpm_cap, cost = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
if cost > tpm_cap then cost = tpm_cap end
local r, r_rate = load(KEYS[1], rpm_cap)
local k, k_rate = load(KEYS[2], tpm_cap)
if r < 1 then return {0, math.ceil((1 - r) / r_rate), 'requests'} end
if k < cost then return {0, math.ceil((cost - k) / k_rate), 'tokens'} end
redis.call('HSET', KEYS[1], 'tokens', tostring(r - 1), 'ts', tostring(now))
redis.call('HSET', KEYS[2], 'tokens', tostring(k - cost), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], 120000)
redis.call('PEXPIRE', KEYS[2], 120000)
return {1, 0, ''}
"#;

/// Adds ARGV[1] to a live token bucket (an expired bucket is full anyway).
const ADJUST_LUA: &str = r#"
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('HINCRBYFLOAT', KEYS[1], 'tokens', ARGV[1])
end
return 0
"#;

pub struct RedisLimiter {
    conn: ConnectionManager,
    admit: redis::Script,
    adjust: redis::Script,
    prefix: String,
}

impl RedisLimiter {
    pub fn new(conn: ConnectionManager) -> Self {
        Self::with_prefix(conn, "rl")
    }

    pub fn with_prefix(conn: ConnectionManager, prefix: &str) -> Self {
        Self {
            conn,
            admit: redis::Script::new(ADMIT_LUA),
            adjust: redis::Script::new(ADJUST_LUA),
            prefix: prefix.into(),
        }
    }

    fn spend_key(&self, team_id: &str) -> String {
        format!("{}:spend:{team_id}:{}", self.prefix, month_key(unix_now()))
    }
}

#[async_trait]
impl Limiter for RedisLimiter {
    async fn admit(&self, team: &Team, tokens: u32, d: &LimitDefaults) -> anyhow::Result<Admission> {
        if let Some(budget) = team.monthly_budget_usd {
            let spent = self.spend(&team.id).await?;
            if spent >= budget {
                return Ok(Admission::BudgetExceeded {
                    spent_usd: spent,
                    budget_usd: budget,
                });
            }
        }
        let (rpm, tpm) = limits(team, d);
        let mut conn = self.conn.clone();
        let (ok, wait, which): (i64, i64, String) = self
            .admit
            .key(format!("{}:rpm:{}", self.prefix, team.id))
            .key(format!("{}:tpm:{}", self.prefix, team.id))
            .arg(rpm)
            .arg(tpm)
            .arg(tokens)
            .invoke_async(&mut conn)
            .await?;
        Ok(if ok == 1 {
            Admission::Ok
        } else {
            Admission::RateLimited {
                retry_after_ms: wait.max(1) as u64,
                limit: if which == "requests" { "requests" } else { "tokens" },
            }
        })
    }

    async fn adjust_tokens(&self, team_id: &str, delta: i64) -> anyhow::Result<()> {
        if delta == 0 {
            return Ok(());
        }
        let mut conn = self.conn.clone();
        let _: i64 = self
            .adjust
            .key(format!("{}:tpm:{team_id}", self.prefix))
            .arg(-delta)
            .invoke_async(&mut conn)
            .await?;
        Ok(())
    }

    async fn add_spend(&self, team_id: &str, usd: f64) -> anyhow::Result<f64> {
        let key = self.spend_key(team_id);
        let mut conn = self.conn.clone();
        let ttl = secs_until_next_month(unix_now()) + 7 * 86_400;
        let (total, _): (f64, i64) = redis::pipe()
            .atomic()
            .cmd("INCRBYFLOAT")
            .arg(&key)
            .arg(usd)
            .cmd("EXPIRE")
            .arg(&key)
            .arg(ttl)
            .query_async(&mut conn)
            .await?;
        Ok(total)
    }

    async fn spend(&self, team_id: &str) -> anyhow::Result<f64> {
        let mut conn = self.conn.clone();
        let v: Option<f64> = redis::cmd("GET")
            .arg(self.spend_key(team_id))
            .query_async(&mut conn)
            .await?;
        Ok(v.unwrap_or(0.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PiiMode;

    fn team(id: &str, rpm: u32, tpm: u32, budget: Option<f64>) -> Team {
        Team {
            id: id.into(),
            name: id.into(),
            monthly_budget_usd: budget,
            rpm: Some(rpm),
            tpm: Some(tpm),
            pii_mode: PiiMode::Off,
            cache_enabled: true,
            allowed_models: None,
        }
    }

    async fn exercise(l: &dyn Limiter, prefix: &str) {
        let d = LimitDefaults::default();
        // RPM 3: the 4th request is rejected with a retry hint of ~20s.
        let t = team(&format!("{prefix}-rpm"), 3, 1_000_000, None);
        for _ in 0..3 {
            assert_eq!(l.admit(&t, 10, &d).await.unwrap(), Admission::Ok);
        }
        match l.admit(&t, 10, &d).await.unwrap() {
            Admission::RateLimited { retry_after_ms, limit } => {
                assert_eq!(limit, "requests");
                assert!(retry_after_ms > 15_000 && retry_after_ms <= 20_001, "{retry_after_ms}");
            }
            other => panic!("{other:?}"),
        }
        // TPM 1000: 600 + 600 does not fit.
        let t = team(&format!("{prefix}-tpm"), 2, 1000, None);
        assert_eq!(l.admit(&t, 600, &d).await.unwrap(), Admission::Ok);
        assert!(matches!(
            l.admit(&t, 600, &d).await.unwrap(),
            Admission::RateLimited { limit: "tokens", .. }
        ));
        // Actual usage was only 100: refunding 500 lets the next one fit. That it is still
        // admitted under RPM 2 proves the rejected request did not consume a request slot.
        l.adjust_tokens(&t.id, 100 - 600).await.unwrap();
        assert_eq!(l.admit(&t, 600, &d).await.unwrap(), Admission::Ok);
        // Budget: blocks once spend reaches the budget.
        let t = team(&format!("{prefix}-budget"), 100, 1_000_000, Some(0.01));
        assert_eq!(l.admit(&t, 1, &d).await.unwrap(), Admission::Ok);
        let total = l.add_spend(&t.id, 0.006).await.unwrap();
        assert!((total - 0.006).abs() < 1e-9);
        assert_eq!(l.admit(&t, 1, &d).await.unwrap(), Admission::Ok);
        l.add_spend(&t.id, 0.006).await.unwrap();
        assert!(matches!(
            l.admit(&t, 1, &d).await.unwrap(),
            Admission::BudgetExceeded { .. }
        ));
        assert!((l.spend(&t.id).await.unwrap() - 0.012).abs() < 1e-9);
    }

    #[tokio::test]
    async fn memory_limiter() {
        exercise(&MemoryLimiter::default(), "mem").await;
    }

    /// Runs against a real Redis when REDIS_URL is set (CI and `make test-integration`).
    #[tokio::test]
    async fn redis_limiter() {
        let Ok(url) = std::env::var("REDIS_URL") else {
            eprintln!("REDIS_URL not set; skipping");
            return;
        };
        let conn = redis::Client::open(url)
            .unwrap()
            .get_connection_manager()
            .await
            .unwrap();
        let prefix = format!("test-{}", uuid::Uuid::new_v4().simple());
        exercise(&RedisLimiter::with_prefix(conn, &prefix), "redis").await;
    }
}
