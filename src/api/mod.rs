/// HTTP API — Axum handlers
///
/// Endpoints:
///   POST /join           — enqueue a player for matching
///   GET  /metrics        — structured metrics snapshot (JSON)
///   GET  /health         — liveness probe
///   GET  /matches/recent — last N match results (for simulation validation)

use axum::{
    extract::{State, Query},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use serde::Deserialize;
use uuid::Uuid;
use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::mpsc;


use crate::engine::Engine;
use crate::metrics::MetricsSnapshot;
use crate::types::{JoinRequest, JoinResponse, MatchResult, Player, SKILL_MAX, SKILL_MIN};

/// Shared application state injected into every handler.
pub struct AppState {
    pub engine: Arc<Engine>,
    // Ring buffer of recent match results for the /matches/recent endpoint.
    // Protected by a Mutex because it's written by the match consumer task
    // and read by HTTP handlers.
    pub recent_matches: Arc<parking_lot::Mutex<std::collections::VecDeque<MatchResult>>>,
}

const RECENT_MATCH_BUFFER: usize = 1000;

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/join",           post(handle_join))
        .route("/metrics",        get(handle_metrics))
        .route("/health",         get(handle_health))
        .route("/matches/recent", get(handle_recent_matches))
        .with_state(state)
}

/// POST /join
/// Enqueues a player for matchmaking.
///
/// Validation: skill must be in [SKILL_MIN, SKILL_MAX].
/// Idempotency: if player_id is provided and already exists in the pool,
/// we return their current queue position (not implemented in this scope,
/// but the architecture supports it via a secondary id→shard index).
async fn handle_join(
    State(state): State<Arc<AppState>>,
    Json(req): Json<JoinRequest>,
) -> Result<Json<JoinResponse>, (StatusCode, String)> {
    // Validate skill range.
    if req.skill > SKILL_MAX || req.skill < SKILL_MIN {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("skill must be in [{}, {}]", SKILL_MIN, SKILL_MAX),
        ));
    }

    let player_id = req
        .player_id
        .as_deref()
        .and_then(|s| Uuid::parse_str(s).ok())
        .unwrap_or_else(Uuid::new_v4);

    let player = Player::new(player_id, req.skill);
    state.engine.pool.insert(player);

    let queue_depth = state.engine.pool.approx_depth().max(0) as usize;
    // Rough wait estimate: assume 1 match/second at current throughput.
    // In production this would use the p50 wait time from recent history.
    let matches_formed = state.engine.metrics.hot.matches_formed
        .load(std::sync::atomic::Ordering::Relaxed);
    let uptime = state.engine.metrics.get_snapshot().uptime_secs;
    let match_rate = if uptime > 1.0 { matches_formed as f64 / uptime } else { 1.0 };
    let players_ahead = queue_depth.saturating_sub(crate::types::MATCH_SIZE);
    let estimated_wait = if match_rate > 0.0 {
        Some((players_ahead as f64 / match_rate) / crate::types::MATCH_SIZE as f64)
    } else {
        None
    };

    Ok(Json(JoinResponse {
        player_id: player_id.to_string(),
        position_in_queue: Some(queue_depth),
        estimated_wait_secs: estimated_wait,
    }))
}

/// GET /metrics
async fn handle_metrics(
    State(state): State<Arc<AppState>>,
) -> Json<MetricsSnapshot> {
    Json(state.engine.metrics.get_snapshot())
}

/// GET /health
async fn handle_health() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
        "unix_ms": SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
    }))
}

#[derive(Deserialize)]
struct RecentQuery {
    limit: Option<usize>,
}

/// GET /matches/recent?limit=N
async fn handle_recent_matches(
    State(state): State<Arc<AppState>>,
    Query(q): Query<RecentQuery>,
) -> Json<Vec<MatchResult>> {
    let limit = q.limit.unwrap_or(20).min(RECENT_MATCH_BUFFER);
    let buf = state.recent_matches.lock();
    let matches: Vec<MatchResult> = buf.iter().rev().take(limit).cloned().collect();
    Json(matches)
}

/// Background task that drains the match output channel and stores results
/// in the recent_matches ring buffer.
pub async fn consume_matches(
    mut rx: mpsc::Receiver<MatchResult>,
    recent: Arc<parking_lot::Mutex<std::collections::VecDeque<MatchResult>>>,
) {
    while let Some(result) = rx.recv().await {
        tracing::debug!(
            match_id = %result.match_id,
            skill_delta = result.skill_delta,
            wait_ms_max = result.wait_ms_max,
            "match formed"
        );
        let mut buf = recent.lock();
        if buf.len() >= RECENT_MATCH_BUFFER {
            buf.pop_front();
        }
        buf.push_back(result);
    }
}
