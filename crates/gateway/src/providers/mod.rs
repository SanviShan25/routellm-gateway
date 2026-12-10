//! Upstream LLM providers. Every adapter takes an OpenAI-format request and returns
//! OpenAI-format responses / stream chunks, so the rest of the gateway only speaks one
//! dialect.

pub mod anthropic;
pub mod openai;
pub mod sse;

use std::{pin::Pin, time::Duration};

use axum::http::StatusCode;
use futures::{Stream, StreamExt};
use serde_json::Value;

use crate::{
    api::ChatRequest,
    config::{ProviderConfig, ProviderKind},
};

#[derive(Debug, Clone)]
pub enum ProviderError {
    /// The provider answered with an error status.
    Http { status: u16, body: String },
    /// No response (or no next chunk) within the timeout.
    Timeout,
    /// Connection refused / reset / DNS failure.
    Network(String),
    /// The provider sent something we could not understand, or the stream broke.
    Protocol(String),
    /// The request uses a feature this adapter cannot translate.
    Unsupported(String),
}

impl ProviderError {
    /// Whether trying another candidate could succeed. 400/413/422 mean the request
    /// itself is bad, so every provider would reject it.
    pub fn should_failover(&self) -> bool {
        !matches!(
            self,
            ProviderError::Http {
                status: 400 | 413 | 422,
                ..
            }
        )
    }

    /// Whether this failure says something about the provider's health (feeds the
    /// circuit breaker). Client errors and unsupported features do not.
    pub fn counts_against_provider(&self) -> bool {
        match self {
            ProviderError::Http { status, .. } => {
                *status == 401 || *status == 403 || *status == 408 || *status == 429 || *status >= 500
            }
            ProviderError::Unsupported(_) => false,
            _ => true,
        }
    }

    pub fn client_status(&self) -> StatusCode {
        match self {
            ProviderError::Http { status, .. } if *status < 500 && *status != 401 && *status != 403 => {
                StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY)
            }
            ProviderError::Timeout => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::BAD_GATEWAY,
        }
    }

    pub fn code(&self) -> String {
        match self {
            ProviderError::Http { status, .. } => format!("http_{status}"),
            ProviderError::Timeout => "timeout".into(),
            ProviderError::Network(_) => "network".into(),
            ProviderError::Protocol(_) => "protocol".into(),
            ProviderError::Unsupported(_) => "unsupported".into(),
        }
    }
}

impl std::fmt::Display for ProviderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProviderError::Http { status, body } => {
                let snippet: String = body.chars().take(300).collect();
                write!(f, "upstream returned {status}: {snippet}")
            }
            ProviderError::Timeout => write!(f, "upstream timed out"),
            ProviderError::Network(e) => write!(f, "network error: {e}"),
            ProviderError::Protocol(e) => write!(f, "protocol error: {e}"),
            ProviderError::Unsupported(e) => write!(f, "unsupported by provider: {e}"),
        }
    }
}

impl From<reqwest::Error> for ProviderError {
    fn from(e: reqwest::Error) -> Self {
        if e.is_timeout() {
            ProviderError::Timeout
        } else if e.is_connect() || e.is_request() {
            ProviderError::Network(e.to_string())
        } else {
            ProviderError::Protocol(e.to_string())
        }
    }
}

/// OpenAI `chat.completion.chunk` objects (and possibly a final usage-only chunk).
pub type ChunkStream = Pin<Box<dyn Stream<Item = Result<Value, ProviderError>> + Send>>;

pub enum Upstream {
    /// An OpenAI `chat.completion` object.
    Full(Value),
    Stream(ChunkStream),
}

pub struct Provider {
    pub name: String,
    pub kind: ProviderKind,
    base_url: String,
    api_key: String,
    timeout: Duration,
    headers: Vec<(String, String)>,
    client: reqwest::Client,
}

impl Provider {
    pub fn new(cfg: &ProviderConfig) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(64)
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            name: cfg.name.clone(),
            kind: cfg.kind,
            base_url: cfg.base_url.trim_end_matches('/').to_string(),
            api_key: cfg.api_key.clone(),
            timeout: Duration::from_millis(cfg.timeout_ms),
            headers: cfg.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            client,
        })
    }

    pub async fn chat(&self, req: &ChatRequest, upstream_model: &str) -> Result<Upstream, ProviderError> {
        let stream = req.stream();
        let (url, body, mut builder) = match self.kind {
            ProviderKind::Openai => {
                let body = openai::build_request(req, upstream_model);
                let url = format!("{}/chat/completions", self.base_url);
                let mut b = self.client.post(&url);
                if !self.api_key.is_empty() {
                    b = b.bearer_auth(&self.api_key);
                }
                (url, body, b)
            }
            ProviderKind::Anthropic => {
                let body = anthropic::build_request(req, upstream_model)?;
                let url = format!("{}/messages", self.base_url);
                let b = self
                    .client
                    .post(&url)
                    .header("x-api-key", &self.api_key)
                    .header("anthropic-version", anthropic::API_VERSION);
                (url, body, b)
            }
        };
        for (k, v) in &self.headers {
            builder = builder.header(k, v);
        }
        tracing::debug!(provider = %self.name, %url, stream, "upstream request");

        let send = builder.json(&body).send();
        let resp = tokio::time::timeout(self.timeout, send)
            .await
            .map_err(|_| ProviderError::Timeout)??;
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            let body = tokio::time::timeout(self.timeout, resp.text())
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default();
            return Err(ProviderError::Http { status, body });
        }

        if !stream {
            let v: Value = tokio::time::timeout(self.timeout, resp.json())
                .await
                .map_err(|_| ProviderError::Timeout)?
                .map_err(|e| ProviderError::Protocol(e.to_string()))?;
            return match self.kind {
                ProviderKind::Openai => openai::normalize_response(v, upstream_model),
                ProviderKind::Anthropic => anthropic::to_openai_response(&v),
            }
            .map(Upstream::Full);
        }

        // Streaming: an idle timeout between chunks protects against hung connections.
        let idle = self.timeout;
        let bytes = resp.bytes_stream().map(|r| r.map_err(ProviderError::from));
        let bytes = idle_timeout(bytes, idle);
        let events = sse::events(bytes);
        let chunks: ChunkStream = match self.kind {
            ProviderKind::Openai => Box::pin(openai::chunk_stream(events)),
            ProviderKind::Anthropic => Box::pin(anthropic::chunk_stream(events)),
        };
        Ok(Upstream::Stream(chunks))
    }
}

fn idle_timeout<S>(s: S, idle: Duration) -> impl Stream<Item = Result<bytes::Bytes, ProviderError>> + Send + 'static
where
    S: Stream<Item = Result<bytes::Bytes, ProviderError>> + Send + 'static,
{
    async_stream::stream! {
        let mut s = Box::pin(s);
        loop {
            match tokio::time::timeout(idle, s.next()).await {
                Ok(Some(item)) => yield item,
                Ok(None) => break,
                Err(_) => { yield Err(ProviderError::Timeout); break; }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failover_classification() {
        assert!(!ProviderError::Http {
            status: 400,
            body: String::new()
        }
        .should_failover());
        assert!(ProviderError::Http {
            status: 429,
            body: String::new()
        }
        .should_failover());
        assert!(ProviderError::Http {
            status: 401,
            body: String::new()
        }
        .should_failover());
        assert!(ProviderError::Timeout.should_failover());
        assert!(!ProviderError::Unsupported("x".into()).counts_against_provider());
        assert!(ProviderError::Http {
            status: 503,
            body: String::new()
        }
        .counts_against_provider());
        assert!(!ProviderError::Http {
            status: 404,
            body: String::new()
        }
        .counts_against_provider());
        // Provider-side auth failures are the gateway's problem, not the client's.
        assert_eq!(
            ProviderError::Http {
                status: 401,
                body: String::new()
            }
            .client_status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            ProviderError::Http {
                status: 400,
                body: String::new()
            }
            .client_status(),
            StatusCode::BAD_REQUEST
        );
    }
}
