use gateway::{bootstrap, config::Config, server, telemetry};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let path = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("ROUTELLM_CONFIG").ok())
        .unwrap_or_else(|| "config/gateway.yaml".into());
    let cfg = Config::load(&path)?;
    let _guard = telemetry::otel::init(&cfg.telemetry)?;
    let listen = cfg.server.listen.clone();
    let state = bootstrap::build(cfg, bootstrap::Overrides { usage: None }).await?;
    let app = server::app(state);
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    tracing::info!(%listen, config = %path, "routellm-gateway listening");
    axum::serve(listener, app).with_graceful_shutdown(shutdown()).await?;
    Ok(())
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
    tracing::info!("shutting down");
}
