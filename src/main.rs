mod api;
mod upstream;

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use anyhow::Result;
use chrono::Utc;
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
    time::{MissedTickBehavior, interval},
};
use tracing::{debug, info, level_filters::LevelFilter, warn};
use tracing_subscriber::{filter::Targets, prelude::*};

use crate::api::{AppState, Snapshot};

/// Read from env vars of the same name in upper case (LISTEN_ADDR, ...).
#[derive(serde::Deserialize, Debug, Clone)]
#[serde(default)]
struct Config {
    listen_addr: SocketAddr,
    upstream_url: String,
    poll_interval_s: u64,
    upstream_timeout_s: u64,
    /// A lot the operator hasn't updated for this long is reported as stale.
    stale_after_s: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: SocketAddr::from(([0, 0, 0, 0], 8096)),
            upstream_url: "https://gd.zaparkuj.pl/api/spots.php".into(),
            poll_interval_s: 60,
            upstream_timeout_s: 10,
            stale_after_s: 900,
        }
    }
}

// One poll a minute and a few requests: a single thread is plenty.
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

    let (tx, rx) = watch::channel(Snapshot::default());
    tokio::spawn(poll(tx, cfg.clone()));

    let state = AppState {
        snapshot: rx,
        stale_after: Duration::from_secs(cfg.stale_after_s),
    };
    let listener = tokio::net::TcpListener::bind(cfg.listen_addr).await?;
    info!("listening on {}", cfg.listen_addr);
    axum::serve(listener, api::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    info!("shut down");
    Ok(())
}

async fn poll(tx: watch::Sender<Snapshot>, cfg: Config) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(cfg.upstream_timeout_s))
        .user_agent(concat!("parking-data-proxy/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("building HTTP client");
    let stale_after = Duration::from_secs(cfg.stale_after_s);
    let mut tick = interval(Duration::from_secs(cfg.poll_interval_s));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // slug -> stale, from the previous successful fetch
    let mut seen: Option<BTreeMap<String, bool>> = None;

    loop {
        tick.tick().await;
        let now = Utc::now();
        match upstream::fetch(&client, &cfg.upstream_url).await {
            Ok(lots) => {
                // Log only transitions, so the log stays quiet in steady state.
                let mut current = BTreeMap::new();
                for lot in &lots {
                    let (slug, stale) = (lot.slug(), lot.is_stale(now, stale_after));
                    let was = seen.as_ref().map(|s| s.get(&slug).copied());
                    match (was, stale) {
                        (Some(None), _) => info!("new lot {slug:?}"),
                        (Some(Some(true)), false) => info!("lot {slug:?} is updating again"),
                        _ => {}
                    }
                    if stale && was.flatten() != Some(true) {
                        warn!("lot {slug:?} is stale, last updated {}", lot.updated);
                    }
                    current.insert(slug, stale);
                }
                match &seen {
                    None => info!("tracking lots: {:?}", current.keys().collect::<Vec<_>>()),
                    Some(prev) => prev
                        .keys()
                        .filter(|slug| !current.contains_key(*slug))
                        .for_each(|slug| warn!("lot {slug:?} is no longer reported by upstream")),
                }
                seen = Some(current);
                debug!(?lots, "fetched");

                tx.send_modify(|s| {
                    if let Some(since) = s.failing_since {
                        info!("upstream recovered, was failing since {since}");
                    }
                    *s = Snapshot {
                        lots,
                        last_success: Some(now),
                        last_attempt: Some(now),
                        ..Default::default()
                    };
                });
            }
            // Keep serving the previous readings; consumers can tell they're old
            // from `fetched_at` and the per-lot `stale` flag.
            Err(e) => tx.send_modify(|s| {
                if s.failing_since.is_none() {
                    warn!("upstream fetch failed: {e:#}");
                    s.failing_since = Some(now);
                } else {
                    debug!("upstream still failing: {e:#}");
                }
                s.last_attempt = Some(now);
                s.last_error = Some(format!("{e:#}"));
            }),
        }
    }
}

async fn shutdown_signal() {
    let mut term = signal(SignalKind::terminate()).expect("installing SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    info!("shutting down");
}
