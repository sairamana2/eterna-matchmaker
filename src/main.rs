mod api;
mod engine;
mod metrics;
mod types;

use std::collections::VecDeque;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use api::{AppState, build_router, consume_matches};
use engine::{Engine, pool::PlayerPool};
use metrics::Metrics;

const MATCH_CHANNEL_CAPACITY: usize = 65_536;

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "matchmaker=info,tower_http=warn".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    tracing::info!("Starting Eterna Matchmaker");
    tracing::info!(
        workers   = engine::N_WORKERS,
        shards    = types::NUM_SHARDS,
        bucket_w  = types::BUCKET_WIDTH,
        ttl_secs  = types::PLAYER_TTL_SECS,
        "Engine configuration"
    );

    let metrics = Metrics::new();
    let pool = PlayerPool::new(Arc::clone(&metrics));
    let (tx, rx) = mpsc::channel(MATCH_CHANNEL_CAPACITY);
    let engine = Engine::new(Arc::clone(&pool), Arc::clone(&metrics), tx);
    engine.spawn_all();

    let recent_matches = Arc::new(parking_lot::Mutex::new(VecDeque::new()));
    {
        let recent = Arc::clone(&recent_matches);
        tokio::spawn(consume_matches(rx, recent));
    }

    let app_state = Arc::new(AppState {
        engine: Arc::clone(&engine),
        recent_matches,
    });
    let router = build_router(app_state)
        .layer(tower_http::trace::TraceLayer::new_for_http());

    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".to_string());
    let listener = TcpListener::bind(&bind_addr).await.expect("failed to bind");
    tracing::info!("Listening on {}", bind_addr);

    axum::serve(listener, router).await.expect("server error");
}
