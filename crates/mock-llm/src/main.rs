use mock_llm::{app, MockConfig};

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

#[tokio::main]
async fn main() {
    let cfg = MockConfig {
        latency_ms: env_u64("MOCK_LATENCY_MS", 0),
        token_delay_ms: env_u64("MOCK_TOKEN_DELAY_MS", 0),
    };
    let addr = std::env::var("MOCK_LISTEN").unwrap_or_else(|_| "0.0.0.0:9000".into());
    let (router, _) = app(cfg.clone());
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    eprintln!("mock-llm listening on {addr} ({cfg:?})");
    axum::serve(listener, router).await.unwrap();
}
