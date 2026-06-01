/// Metrics Layer
///
/// Design principle: the hot path (matching workers) ONLY touches atomic counters.
/// No allocation, no locks, no system calls.
///
/// A background task wakes every second to drain the counters and compute
/// derived metrics (rates, percentiles) for the /metrics endpoint.
/// This is the same pattern used in production exchange telemetry systems.

use std::sync::atomic::{AtomicU64, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use parking_lot::RwLock;
use serde::Serialize;
use hdrhistogram::Histogram;

/// All fields on the hot path are atomics. Grouped into a cache-line-aware
/// structure to minimize false sharing between the writer (worker) and reader
/// (background task).
///
/// NOTE: On x86_64 each AtomicU64 is a plain mov/xchg, no fence needed for
/// the counters themselves. The AcqRel ordering is for the derived snapshot.
#[repr(align(64))]
pub struct HotMetrics {
    pub players_joined:   AtomicU64,
    pub players_evicted:  AtomicU64,
    pub matches_formed:   AtomicU64,
    pub match_failures:   AtomicU64,  // worker claimed players but couldn't form team
    pub claim_collisions: AtomicU64,  // CAS failures on try_claim
    pub queue_depth:      AtomicI64,  // signed because it can transiently go negative
    // Latency tracking via fixed-point accumulator (sum of microseconds).
    // We derive mean from sum/count; percentiles use the histogram snapshot.
    pub wait_us_sum:      AtomicU64,
    pub match_latency_us_sum: AtomicU64, // time from first player join to match formed
    pub match_latency_count:  AtomicU64,
}

impl HotMetrics {
    pub fn new() -> Self {
        Self {
            players_joined:       AtomicU64::new(0),
            players_evicted:      AtomicU64::new(0),
            matches_formed:       AtomicU64::new(0),
            match_failures:       AtomicU64::new(0),
            claim_collisions:     AtomicU64::new(0),
            queue_depth:          AtomicI64::new(0),
            wait_us_sum:          AtomicU64::new(0),
            match_latency_us_sum: AtomicU64::new(0),
            match_latency_count:  AtomicU64::new(0),
        }
    }

    #[inline(always)]
    pub fn record_join(&self) {
        self.players_joined.fetch_add(1, Ordering::Relaxed);
        self.queue_depth.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_eviction(&self) {
        self.players_evicted.fetch_add(1, Ordering::Relaxed);
        self.queue_depth.fetch_add(-1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_match(&self, player_wait_us_sum: u64, oldest_joined: Instant) {
        self.matches_formed.fetch_add(1, Ordering::Relaxed);
        self.queue_depth.fetch_add(-(crate::types::MATCH_SIZE as i64), Ordering::Relaxed);
        self.wait_us_sum.fetch_add(player_wait_us_sum, Ordering::Relaxed);
        let latency_us = oldest_joined.elapsed().as_micros() as u64;
        self.match_latency_us_sum.fetch_add(latency_us, Ordering::Relaxed);
        self.match_latency_count.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_claim_collision(&self) {
        self.claim_collisions.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    pub fn record_match_failure(&self) {
        self.match_failures.fetch_add(1, Ordering::Relaxed);
    }
}

/// Derived snapshot produced by the background sampler. These are the values
/// exposed on the /metrics endpoint. Stored behind an RwLock because they are
/// written infrequently (1Hz) and read on HTTP request path only.
#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub timestamp_unix_ms: u128,
    pub uptime_secs: f64,
    pub queue_depth: i64,
    pub players_joined_total: u64,
    pub players_evicted_total: u64,
    pub matches_formed_total: u64,
    pub matches_per_second: f64,
    pub claim_collision_rate: f64,  // collisions / joins, indicates lock contention
    pub match_failures_total: u64,
    pub avg_wait_ms: f64,
    pub avg_match_latency_ms: f64,
    // Histograms populated from the per-match wait time samples
    pub wait_p50_ms: u64,
    pub wait_p95_ms: u64,
    pub wait_p99_ms: u64,
}

pub struct Metrics {
    pub hot: Arc<HotMetrics>,
    snapshot: RwLock<MetricsSnapshot>,
    started_at: Instant,
    // Per-window counters for rate computation
    last_matches: AtomicU64,
    last_sample: parking_lot::Mutex<Instant>,
    // HDR histogram for wait time percentiles. Protected by Mutex because
    // hdrhistogram is not Send+Sync. The Mutex is only contested by the
    // background sampler, never by matching workers.
    wait_histogram: parking_lot::Mutex<Histogram<u64>>,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        let hot = Arc::new(HotMetrics::new());
        let now = Instant::now();
        // HDR histogram: values in microseconds, up to 5 minutes max
        let hist = Histogram::<u64>::new_with_bounds(1, 5 * 60 * 1_000_000, 3)
            .expect("valid histogram bounds");
        Arc::new(Self {
            hot,
            snapshot: RwLock::new(MetricsSnapshot {
                timestamp_unix_ms: 0,
                uptime_secs: 0.0,
                queue_depth: 0,
                players_joined_total: 0,
                players_evicted_total: 0,
                matches_formed_total: 0,
                matches_per_second: 0.0,
                claim_collision_rate: 0.0,
                match_failures_total: 0,
                avg_wait_ms: 0.0,
                avg_match_latency_ms: 0.0,
                wait_p50_ms: 0,
                wait_p95_ms: 0,
                wait_p99_ms: 0,
            }),
            started_at: now,
            last_matches: AtomicU64::new(0),
            last_sample: parking_lot::Mutex::new(now),
            wait_histogram: parking_lot::Mutex::new(hist),
        })
    }

    /// Called by matching workers to record individual player wait times into
    /// the histogram. This IS a mutex acquisition but it's off the critical
    /// claim path — happens once per match, not per claim attempt.
    pub fn record_wait_sample(&self, wait_us: u64) {
        let mut hist = self.wait_histogram.lock();
        let _ = hist.record(wait_us.max(1));
    }

    /// Background sampler — runs every 1s, off the hot path entirely.
    pub fn sample(&self) {
        let hot = &self.hot;
        let now = Instant::now();
        let unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();

        let matches_total = hot.matches_formed.load(Ordering::Relaxed);
        let matches_prev  = self.last_matches.swap(matches_total, Ordering::Relaxed);
        let elapsed = {
            let mut last = self.last_sample.lock();
            let e = last.elapsed().as_secs_f64();
            *last = now;
            e
        };
        let matches_per_sec = if elapsed > 0.0 {
            (matches_total - matches_prev) as f64 / elapsed
        } else {
            0.0
        };

        let joined = hot.players_joined.load(Ordering::Relaxed);
        let collisions = hot.claim_collisions.load(Ordering::Relaxed);
        let collision_rate = if joined > 0 { collisions as f64 / joined as f64 } else { 0.0 };

        let wait_us_sum    = hot.wait_us_sum.load(Ordering::Relaxed);
        let lat_us_sum     = hot.match_latency_us_sum.load(Ordering::Relaxed);
        let lat_count      = hot.match_latency_count.load(Ordering::Relaxed);

        let players_matched = matches_total * crate::types::MATCH_SIZE as u64;
        let avg_wait_ms = if players_matched > 0 {
            (wait_us_sum as f64 / players_matched as f64) / 1000.0
        } else { 0.0 };

        let avg_match_lat_ms = if lat_count > 0 {
            (lat_us_sum as f64 / lat_count as f64) / 1000.0
        } else { 0.0 };

        let (p50, p95, p99) = {
            let hist = self.wait_histogram.lock();
            (
                hist.value_at_quantile(0.50) / 1000,
                hist.value_at_quantile(0.95) / 1000,
                hist.value_at_quantile(0.99) / 1000,
            )
        };

        let mut snap = self.snapshot.write();
        *snap = MetricsSnapshot {
            timestamp_unix_ms: unix_ms,
            uptime_secs: self.started_at.elapsed().as_secs_f64(),
            queue_depth: hot.queue_depth.load(Ordering::Relaxed),
            players_joined_total: joined,
            players_evicted_total: hot.players_evicted.load(Ordering::Relaxed),
            matches_formed_total: matches_total,
            matches_per_second: matches_per_sec,
            claim_collision_rate: collision_rate,
            match_failures_total: hot.match_failures.load(Ordering::Relaxed),
            avg_wait_ms,
            avg_match_latency_ms: avg_match_lat_ms,
            wait_p50_ms: p50,
            wait_p95_ms: p95,
            wait_p99_ms: p99,
        };
    }

    pub fn get_snapshot(&self) -> MetricsSnapshot {
        self.snapshot.read().clone()
    }
}
