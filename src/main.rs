mod api;
mod upstream;

use std::{net::SocketAddr, time::Duration};

use anyhow::Result;
use tracing::{info, level_filters::LevelFilter};
use tracing_subscriber::{filter::Targets, prelude::*};

use crate::api::AppState;

/// Read from env vars of the same name in upper case (LISTEN_ADDR, ...).
#[derive(serde::Deserialize, Debug)]
#[serde(default)]
struct Config {
    listen_addr: SocketAddr,
    upstream_url: String,
    /// Below Home Assistant's 10 s REST timeout, so it gets our 502, not its own timeout.
    upstream_timeout_s: u64,
    /// A lot the operator hasn't updated for this long is reported as stale.
    stale_after_s: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([0, 0, 0, 0], 8096)),
            upstream_url: "https://gd.zaparkuj.pl/api/spots.php".into(),
            upstream_timeout_s: 5,
            stale_after_s: 900,
        }
    }
}

// A request a minute from Home Assistant: a single thread is plenty.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    // RUST_LOG takes `level` or `level,target=level,...` (no span/regex filters).
    let filter = std::env::var("RUST_LOG")
        .ok()
        .and_then(|s| s.parse::<Targets>().ok())
        .unwrap_or_else(|| Targets::new().with_default(LevelFilter::INFO));
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(filter)
        .init();
    // Logs the panic before `panic = "abort"` ends the process.
    std::panic::set_hook(Box::new(|info| tracing::error!("{info}")));
    // ring is deprecated only for lacking post-quantum key exchange, which is
    // irrelevant for fetching public parking counts; aws-lc-rs adds ~0.4 MB.
    #[allow(deprecated)]
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("installing rustls crypto provider");

    let cfg: Config = envy::from_env()?;
    info!(?cfg, "starting v{}", env!("CARGO_PKG_VERSION"));

    let state = AppState {
        client: reqwest::Client::builder()
            .timeout(Duration::from_secs(cfg.upstream_timeout_s))
            .user_agent(concat!("parking-data-proxy/", env!("CARGO_PKG_VERSION")))
            .build()?,
        upstream_url: cfg.upstream_url.into(),
        stale_after: Duration::from_secs(cfg.stale_after_s),
        upstream_failing: Default::default(),
    };
    let listener = tokio::net::TcpListener::bind(cfg.listen_addr).await?;
    info!("listening on {}", cfg.listen_addr);
    axum::serve(listener, api::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    info!("shut down");
    Ok(())
}

/// Ctrl+C or SIGTERM (`podman stop`, systemd, launchd).
#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut term = signal(SignalKind::terminate()).expect("installing SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    info!("shutting down");
}

/// Ctrl+C, Ctrl+Break, closing the console window, or system shutdown.
#[cfg(windows)]
async fn shutdown_signal() {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

    let mut interrupt = ctrl_c().expect("installing Ctrl+C handler");
    let mut brk = ctrl_break().expect("installing Ctrl+Break handler");
    let mut close = ctrl_close().expect("installing console close handler");
    let mut shutdown = ctrl_shutdown().expect("installing shutdown handler");
    tokio::select! {
        _ = interrupt.recv() => {}
        _ = brk.recv() => {}
        _ = close.recv() => {}
        _ = shutdown.recv() => {}
    }
    info!("shutting down");
}
