use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;
use tower_http::trace::{DefaultOnFailure, TraceLayer};
use tracing::{Level, debug, info, warn};

use crate::upstream::{self, Lot};

/// Every request is answered from a fresh upstream fetch; nothing is cached.
#[derive(Clone)]
pub struct AppState {
    pub client: reqwest::Client,
    pub upstream_url: Arc<str>,
    pub stale_after: Duration,
    /// Only so an outage is logged once, not on every request.
    pub upstream_failing: Arc<AtomicBool>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/api/v1/lots", get(list_lots))
        .route("/api/v1/lots/{slug}", get(get_lot))
        // Error responses are 404 and 502; upstream failures are already logged
        // (once per outage) by `fetch`, so don't log each one at ERROR.
        .layer(TraceLayer::new_for_http().on_failure(DefaultOnFailure::new().level(Level::DEBUG)))
        .with_state(state)
}

#[derive(Serialize)]
struct LotView<'a> {
    slug: String,
    #[serde(flatten)]
    lot: &'a Lot,
    age_seconds: i64,
    /// True when the operator hasn't updated this lot within STALE_AFTER_S.
    stale: bool,
}

impl<'a> LotView<'a> {
    fn new(lot: &'a Lot, now: DateTime<Utc>, stale_after: Duration) -> Self {
        Self {
            slug: lot.slug(),
            lot,
            age_seconds: lot.age(now).num_seconds(),
            stale: lot.is_stale(now, stale_after),
        }
    }
}

#[derive(Serialize)]
struct LotsView<'a> {
    lots: Vec<LotView<'a>>,
}

fn error(code: StatusCode, msg: &str) -> Response {
    (code, Json(json!({ "error": msg }))).into_response()
}

impl AppState {
    async fn fetch(&self) -> Result<Vec<Lot>, Response> {
        match upstream::fetch(&self.client, &self.upstream_url).await {
            Ok(lots) => {
                if self.upstream_failing.swap(false, Relaxed) {
                    info!("upstream recovered");
                }
                Ok(lots)
            }
            Err(e) => {
                if self.upstream_failing.swap(true, Relaxed) {
                    debug!("upstream still failing: {e:#}");
                } else {
                    warn!("upstream fetch failed: {e:#}");
                }
                Err(error(StatusCode::BAD_GATEWAY, &format!("upstream: {e:#}")))
            }
        }
    }
}

async fn list_lots(State(st): State<AppState>) -> Result<Response, Response> {
    let lots = st.fetch().await?;
    let now = Utc::now();
    let lots = lots
        .iter()
        .map(|l| LotView::new(l, now, st.stale_after))
        .collect();
    Ok(Json(LotsView { lots }).into_response())
}

async fn get_lot(
    State(st): State<AppState>,
    Path(slug): Path<String>,
) -> Result<Response, Response> {
    let lots = st.fetch().await?;
    match lots.iter().find(|l| l.slug() == slug) {
        Some(l) => Ok(Json(LotView::new(l, Utc::now(), st.stale_after)).into_response()),
        None => Err(error(StatusCode::NOT_FOUND, "unknown lot")),
    }
}
