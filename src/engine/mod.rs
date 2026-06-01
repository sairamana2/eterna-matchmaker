pub mod pool;

/// Matching Engine
use std::sync::Arc;

use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::time::interval;
use uuid::Uuid;

use crate::types::{MatchResult, MatchedPlayer, Player, MATCH_SIZE, TEAM_SIZE};
use crate::metrics::Metrics;
use pool::PlayerPool;

pub const N_WORKERS: usize = 8;
pub const MIN_POOL_FOR_MATCH: i64 = MATCH_SIZE as i64;
pub const THIN_SLEEP:  Duration = Duration::from_millis(5);
pub const DRAIN_SLEEP: Duration = Duration::from_millis(1);

pub struct MatchCandidate {
    pub players: Vec<Arc<Player>>,
    pub oldest_join: Instant,
}

pub struct Engine {
    pub pool:    Arc<PlayerPool>,
    pub metrics: Arc<Metrics>,
    pub tx:      mpsc::Sender<MatchResult>,
}

impl Engine {
    pub fn new(pool: Arc<PlayerPool>, metrics: Arc<Metrics>, tx: mpsc::Sender<MatchResult>) -> Arc<Self> {
        Arc::new(Self { pool, metrics, tx })
    }

    pub fn spawn_all(self: &Arc<Self>) {
        for worker_id in 0..N_WORKERS {
            let engine = Arc::clone(self);
            tokio::task::spawn_blocking(move || engine.run_worker(worker_id));
        }
        {
            let engine = Arc::clone(self);
            tokio::spawn(async move {
                let mut ticker = interval(Duration::from_secs(10));
                loop {
                    ticker.tick().await;
                    let (evicted, reaped) = engine.pool.reap_expired();
                    if evicted > 0 || reaped > 0 {
                        tracing::debug!(evicted, reaped, "reaper cycle");
                    }
                }
            });
        }
        {
            let engine = Arc::clone(self);
            tokio::spawn(async move {
                let mut ticker = interval(Duration::from_secs(1));
                loop {
                    ticker.tick().await;
                    engine.metrics.sample();
                }
            });
        }
    }

    fn run_worker(&self, worker_id: usize) {
        let mut rng_state: u64 = 6364136223846793005u64
            .wrapping_mul(worker_id as u64 + 1)
            .wrapping_add(1442695040888963407);
        loop {
            if self.pool.approx_depth() < MIN_POOL_FOR_MATCH {
                std::thread::sleep(THIN_SLEEP);
                continue;
            }
            rng_state = rng_state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let anchor = (rng_state >> 33) as usize % crate::types::NUM_SHARDS;
            match self.pool.try_form_match(anchor) {
                Some(candidate) => self.finalize_match(candidate),
                None => std::thread::sleep(DRAIN_SLEEP),
            }
        }
    }

    fn finalize_match(&self, candidate: MatchCandidate) {
        let MatchCandidate { players, oldest_join } = candidate;
        let mut wait_us_total = 0u64;
        let mut team_a = Vec::with_capacity(TEAM_SIZE);
        let mut team_b = Vec::with_capacity(TEAM_SIZE);
        let mut wait_ms_max = 0u64;

        for (i, p) in players.iter().enumerate() {
            let wait_ms = p.wait_ms();
            let wait_us = p.joined_at.elapsed().as_micros() as u64;
            wait_us_total += wait_us;
            wait_ms_max = wait_ms_max.max(wait_ms);
            self.metrics.record_wait_sample(wait_us);
            let mp = MatchedPlayer { player_id: p.player_id.to_string(), skill: p.skill, wait_ms };
            if i % 2 == 0 { team_a.push(mp); } else { team_b.push(mp); }
            p.mark_matched();
        }

        let skill_delta = {
            let avg_a = team_a.iter().map(|p| p.skill as f64).sum::<f64>() / TEAM_SIZE as f64;
            let avg_b = team_b.iter().map(|p| p.skill as f64).sum::<f64>() / TEAM_SIZE as f64;
            (avg_a - avg_b).abs()
        };

        let result = MatchResult {
            match_id: Uuid::new_v4().to_string(),
            team_a,
            team_b,
            skill_delta,
            wait_ms_max,
            formed_at_unix_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
        };

        self.metrics.hot.record_match(wait_us_total, oldest_join);
        if let Err(e) = self.tx.try_send(result) {
            tracing::warn!("match channel full: {}", e);
        }
    }
}
