//! One analytics event per request. Shipped to ClickHouse in batches.

use std::sync::Arc;

use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Default, Serialize)]
pub struct UsageEvent {
    /// Milliseconds since the Unix epoch.
    pub ts_ms: u64,
    pub request_id: String,
    pub trace_id: String,
    pub team_id: String,
    pub team_name: String,
    pub key_id: String,
    /// Model name the client asked for (a route or a concrete model).
    pub requested_model: String,
    pub policy: String,
    /// Deployment that answered (empty when none did).
    pub deployment: String,
    pub provider: String,
    pub upstream_model: String,
    /// ok | error | rate_limited | budget_exceeded | pii_blocked | client_disconnected
    pub status: String,
    pub http_status: u16,
    pub error_code: String,
    /// hit | miss | bypass | disabled
    pub cache: String,
    pub cache_similarity: f32,
    pub stream: bool,
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub cost_usd: f64,
    /// For cache hits: what the call would have cost.
    pub saved_usd: f64,
    pub latency_ms: u32,
    pub upstream_latency_ms: u32,
    pub ttft_ms: u32,
    /// Time spent inside the gateway itself: latency minus time waiting on providers.
    pub overhead_ms: f32,
    pub attempts: u8,
    pub fallback: bool,
    pub pii_entities: u16,
    pub pii_types: Vec<String>,
}

#[derive(Clone, Default)]
pub struct UsageSink {
    tx: Option<mpsc::Sender<UsageEvent>>,
    captured: Option<Arc<Mutex<Vec<UsageEvent>>>>,
    dropped: Arc<std::sync::atomic::AtomicU64>,
}

impl UsageSink {
    pub fn noop() -> Self {
        Self::default()
    }

    pub fn channel(tx: mpsc::Sender<UsageEvent>) -> Self {
        Self {
            tx: Some(tx),
            ..Default::default()
        }
    }

    /// Keeps events in memory (tests and the local demo).
    pub fn capture() -> (Self, Arc<Mutex<Vec<UsageEvent>>>) {
        let store = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                captured: Some(store.clone()),
                ..Default::default()
            },
            store,
        )
    }

    pub fn emit(&self, ev: UsageEvent) {
        tracing::info!(
            target: "usage",
            request_id = %ev.request_id, team = %ev.team_name, model = %ev.requested_model,
            deployment = %ev.deployment, status = %ev.status, cache = %ev.cache,
            prompt_tokens = ev.prompt_tokens, completion_tokens = ev.completion_tokens,
            cost_usd = ev.cost_usd, latency_ms = ev.latency_ms, overhead_ms = ev.overhead_ms,
            attempts = ev.attempts, "request finished"
        );
        if let Some(c) = &self.captured {
            c.lock().push(ev.clone());
        }
        if let Some(tx) = &self.tx {
            // Never block a request on analytics: drop the event if the buffer is full.
            if tx.try_send(ev).is_err() {
                self.dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::Relaxed)
    }
}
