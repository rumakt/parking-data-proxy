mod api;
mod upstream;

use std::{collections::BTreeMap, io::IsTerminal, net::SocketAddr, time::Duration};

use anyhow::{Result, bail};
use chrono::Utc;
use clap::Parser;
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
    time::{MissedTickBehavior, interval},
};
use tracing::{debug, info, level_filters::LevelFilter, warn};
use tracing_subscriber::EnvFilter;

use crate::api::{AppState, Snapshot};

/// Polls gd.zaparkuj.pl and serves the parking data as a REST API.
#[derive(Parser, Debug, Clone)]
#[command(version)]
struct Config {
    #[arg(long, env, default_value = "0.0.0.0:8096")]
    listen_addr: SocketAddr,
    #[arg(long, env, default_value = "https://gd.zaparkuj.pl/api/spots.php")]
    upstream_url: String,
    #[arg(long, env, default_value_t = 60)]
    poll_interval_s: u64,
    #[arg(long, env, default_value_t = 10)]
    upstream_timeout_s: u64,
    /// A lot the operator hasn't updated for this long is reported as stale.
    #[arg(long, env, default_value_t = 900)]
    stale_after_s: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(LevelFilter::INFO.into())
                .from_env_lossy(),
        )
        // No colour escapes when stdout goes to journald / podman logs.
        .with_ansi(std::io::stdout().is_terminal())
        .init();
    std::panic::set_hook(Box::new(tracing_panic::panic_hook));

    let cfg = Config::parse();
    info!(?cfg, "starting v{}", env!("CARGO_PKG_VERSION"));

    let (tx, rx) = watch::channel(Snapshot::default());
    let poller = tokio::spawn(poll(tx, cfg.clone()));

    let state = AppState {
        snapshot: rx,
        stale_after: Duration::from_secs(cfg.stale_after_s),
    };
    let listener = tokio::net::TcpListener::bind(cfg.listen_addr).await?;
    info!("listening on {}", cfg.listen_addr);
    let server =
        axum::serve(listener, api::router(state)).with_graceful_shutdown(shutdown_signal());

    tokio::select! {
        res = server.into_future() => res?,
        // The poller never returns. If it panics, exit non-zero so the supervisor
        // restarts us instead of serving frozen data forever.
        _ = poller => bail!("polling task died"),
    }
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
