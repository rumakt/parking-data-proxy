use std::time::Duration;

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
use tokio::sync::watch;
use tower_http::trace::{DefaultOnFailure, TraceLayer};
use tracing::Level;

use crate::upstream::Lot;

#[derive(Debug, Default)]
pub struct Snapshot {
    pub lots: Vec<Lot>,
    pub last_success: Option<DateTime<Utc>>,
    pub last_attempt: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub failing_since: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct AppState {
    pub snapshot: watch::Receiver<Snapshot>,
    pub stale_after: Duration,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/api/v1/status", get(status))
        .route("/api/v1/lots", get(list_lots))
        .route("/api/v1/lots/{slug}", get(get_lot))
        // Our only error responses are 503 (no data yet) and 404, both expected and
        // already covered by the poller's logs, so don't log them at ERROR.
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

fn error(code: StatusCode, msg: &str) -> Response {
    (code, Json(json!({ "error": msg }))).into_response()
}

async fn status(State(st): State<AppState>) -> Response {
    let s = st.snapshot.borrow();
    Json(json!({
        "upstream_ok": s.last_success.is_some() && s.last_error.is_none(),
        "last_success": s.last_success,
        "last_attempt": s.last_attempt,
        "last_error": s.last_error,
        "failing_since": s.failing_since,
        "lots": s.lots.len(),
    }))
    .into_response()
}

async fn list_lots(State(st): State<AppState>) -> Response {
    let s = st.snapshot.borrow();
    if s.last_success.is_none() {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "no data fetched from upstream yet",
        );
    }
    let now = Utc::now();
    let lots: Vec<_> = s
        .lots
        .iter()
        .map(|l| LotView::new(l, now, st.stale_after))
        .collect();
    Json(json!({ "fetched_at": s.last_success, "lots": lots })).into_response()
}

async fn get_lot(State(st): State<AppState>, Path(slug): Path<String>) -> Response {
    let s = st.snapshot.borrow();
    if s.last_success.is_none() {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "no data fetched from upstream yet",
        );
    }
    match s.lots.iter().find(|l| l.slug() == slug) {
        Some(l) => Json(LotView::new(l, Utc::now(), st.stale_after)).into_response(),
        None => error(StatusCode::NOT_FOUND, "unknown lot"),
    }
}
