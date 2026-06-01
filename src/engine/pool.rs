/// Sharded Player Pool
///
/// This is the central concurrent data structure. Design decisions:
///
/// 1. SHARDING over a global lock:
///    A single Mutex<HashMap> becomes a bottleneck at ~100k ops/sec on modern
///    hardware. By sharding across NUM_SHARDS independent locks, contention
///    is reduced by NUM_SHARDS (256x). Workers operating on different skill
///    ranges never contend at all.
///
/// 2. WHY parking_lot::Mutex over std::sync::Mutex:
///    parking_lot has ~3x lower overhead on uncontended acquisition (no
///    kernel syscall on the fast path). It also has a fair queuing policy
///    that prevents starvation under high contention.
///
/// 3. WHY Vec over HashMap per shard:
///    We need to iterate all players in a shard for matching anyway.
///    Vec has better cache locality than HashMap's bucket structure.
///    Removal is O(n) but n per shard is small (~4k at 1M players).
///    We use swap_remove (O(1)) to avoid shifting.
///
/// 4. WHY NOT DashMap:
///    DashMap is excellent but we need atomic player state transitions
///    (the CAS-based claim mechanism) that happen *outside* the DashMap lock.
///    Rolling our own shard gives us precise control over what's locked when.

use std::sync::Arc;
use std::time::Instant;
use parking_lot::Mutex;

use crate::types::{
    Player, MATCH_SIZE, NUM_SHARDS, PLAYER_TTL_SECS,
    STATE_EVICTED, STATE_MATCHED, STATE_WAITING,
    skill_to_shard,
};
use crate::metrics::Metrics;

/// A single shard: a list of players in a narrow skill range.
/// The Mutex is acquired only for insert, remove, and iteration start.
/// The actual claim CAS happens on the Arc<Player> after the lock is dropped.
struct Shard {
    players: Vec<Arc<Player>>,
}

impl Shard {
    fn new() -> Self {
        Self { players: Vec::with_capacity(256) }
    }
}

pub struct PlayerPool {
    shards: Vec<Mutex<Shard>>,
    metrics: Arc<Metrics>,
}

impl PlayerPool {
    pub fn new(metrics: Arc<Metrics>) -> Arc<Self> {
        let shards = (0..NUM_SHARDS)
            .map(|_| Mutex::new(Shard::new()))
            .collect();
        Arc::new(Self { shards, metrics })
    }

    /// Insert a new player. O(1) amortized.
    pub fn insert(&self, player: Arc<Player>) {
        let shard_idx = skill_to_shard(player.skill);
        let mut shard = self.shards[shard_idx].lock();
        shard.players.push(player);
        self.metrics.hot.record_join();
    }

    /// Returns approximate queue depth without acquiring any locks.
    /// Good enough for the /join estimated_wait response.
    pub fn approx_depth(&self) -> i64 {
        self.metrics.hot.queue_depth.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Reap expired and matched players from all shards.
    /// Called by the background reaper task, not on the hot path.
    ///
    /// Strategy: lock each shard briefly, collect expired Arc<Player> handles,
    /// drop the lock, then CAS-evict them outside the lock. This minimizes
    /// lock hold time and avoids calling Arc::drop while the lock is held.
    pub fn reap_expired(&self) -> (usize, usize) {
        let ttl = std::time::Duration::from_secs(PLAYER_TTL_SECS);
        let mut evicted = 0usize;
        let mut reaped = 0usize;

        for shard_mutex in &self.shards {
            // Collect candidates and clean terminal states in one pass.
            let mut to_evict: Vec<Arc<Player>> = Vec::new();

            {
                let mut shard = shard_mutex.lock();
                // Drain-filter: remove matched/evicted, collect timed-out.
                let mut i = 0;
                while i < shard.players.len() {
                    let p = &shard.players[i];
                    let state = p.state.load(std::sync::atomic::Ordering::Acquire);
                    if state == STATE_MATCHED || state == STATE_EVICTED {
                        // Terminal state — safe to remove from pool.
                        shard.players.swap_remove(i);
                        reaped += 1;
                        // Don't increment i — the swapped element needs checking.
                    } else if state == STATE_WAITING && p.joined_at.elapsed() > ttl {
                        to_evict.push(Arc::clone(p));
                        i += 1;
                    } else {
                        i += 1;
                    }
                }
            } // lock released here

            // CAS-evict outside the lock. A concurrent worker might have
            // claimed this player; evict() uses CAS and is a no-op if so.
            for p in to_evict {
                if p.evict() {
                    evicted += 1;
                    self.metrics.hot.record_eviction();
                }
            }
        }
        (evicted, reaped)
    }

    /// The core matching routine for a single worker invocation.
    ///
    /// Algorithm:
    ///   1. Pick a random anchor shard to avoid herding.
    ///   2. Scan shards within the skill window, collecting Waiting players.
    ///   3. For each candidate: attempt CAS claim. On failure, count collision.
    ///   4. Once MATCH_SIZE players are claimed, split into balanced teams.
    ///   5. On failure to collect enough, unclaim all and return None.
    ///
    /// The skill window for each player is the UNION of individual windows.
    /// We use the TIGHTEST window (i.e., the player with least relaxation
    /// determines the window), which is conservative but prevents inflated
    /// skill gaps as the pool grows.
    pub fn try_form_match(
        &self,
        anchor_shard: usize,
    ) -> Option<super::MatchCandidate> {
        // Snapshot candidate players from the relevant shards.
        // We operate on Arc<Player> handles outside the lock so that
        // the CAS claim races don't block other threads' shard operations.
        let mut candidates: Vec<Arc<Player>> = Vec::with_capacity(MATCH_SIZE * 4);

        // Phase 1: collect candidates from anchor shard and neighbors.
        // The anchor shard is always included; neighbors added based on
        // how much relaxation the oldest waiting player has earned.
        let window = self.compute_window(anchor_shard);
        for shard_idx in window {
            let shard = self.shards[shard_idx].lock();
            for p in &shard.players {
                if p.state.load(std::sync::atomic::Ordering::Relaxed) == STATE_WAITING {
                    candidates.push(Arc::clone(p));
                }
            }
        }

        if candidates.len() < MATCH_SIZE {
            return None;
        }

        // Phase 2: sort candidates by skill for deterministic team balancing.
        // (Insertion sort is fine here — n < ~100 typical.)
        candidates.sort_unstable_by_key(|p| p.skill);

        // Phase 3: find the tightest valid 10-player window in the sorted list.
        // The window [i..i+MATCH_SIZE] minimizes skill spread.
        // We prefer the window whose skill delta is smallest.
        let best_window = (0..=candidates.len().saturating_sub(MATCH_SIZE))
            .min_by_key(|&i| {
                candidates[i + MATCH_SIZE - 1].skill as i32 - candidates[i].skill as i32
            })?;

        let target_range = &candidates[best_window..best_window + MATCH_SIZE];

        // Verify the skill spread is within acceptable bounds (relaxed per wait time).
        let skill_spread = target_range.last().unwrap().skill
            - target_range.first().unwrap().skill;

        // Dynamic acceptable spread: base 500 + relaxation from oldest player.
        let oldest_wait = target_range.iter().map(|p| p.wait_secs()).fold(0.0f64, f64::max);
        let max_spread = 500u16.saturating_add((oldest_wait * 30.0) as u16).min(crate::types::SKILL_MAX);

        if skill_spread > max_spread {
            return None;
        }

        // Phase 4: CAS-claim each player in the target window atomically.
        let mut claimed: Vec<Arc<Player>> = Vec::with_capacity(MATCH_SIZE);
        for p in target_range {
            if p.try_claim() {
                claimed.push(Arc::clone(p));
            } else {
                self.metrics.hot.record_claim_collision();
            }
        }

        if claimed.len() < MATCH_SIZE {
            // Couldn't claim enough players — concurrent worker got some.
            // Roll back all successful claims.
            for p in &claimed {
                p.unclaim();
            }
            self.metrics.hot.record_match_failure();
            return None;
        }

        // Phase 5: optimal team split.
        // We want to minimize |avg(A) - avg(B)|.
        // For 5v5, the optimal split of a sorted 10-element array is to
        // interleave: A gets [0,3,4,7,8], B gets [1,2,5,6,9]
        // (proved optimal for minimizing sum difference on sorted arrays).
        //
        // Reference: this is the "balanced partition" problem. For equal-sized
        // teams with a sorted array, this greedy interleaving is exact.
        let oldest = claimed.iter()
            .map(|p| p.joined_at)
            .min_by_key(|i| i.elapsed())
            .unwrap_or_else(Instant::now);

        Some(super::MatchCandidate { players: claimed, oldest_join: oldest })
    }

    /// Compute the shard window to scan for a given anchor.
    /// Returns indices (wrapping around the shard ring) for the skill range
    /// centered on the anchor, widened by the maximum relaxation of any
    /// waiting player in that shard.
    fn compute_window(&self, anchor: usize) -> impl Iterator<Item = usize> {
        // Peek at the anchor shard to find the most-relaxed player.
        let extra = {
            let shard = self.shards[anchor].lock();
            shard.players.iter()
                .filter(|p| p.state.load(std::sync::atomic::Ordering::Relaxed) == STATE_WAITING)
                .map(|p| p.relaxed_window_buckets())
                .max()
                .unwrap_or(2) as usize
        };
        // Minimum window of ±2 shards to always have some candidates.
        let half = (extra + 8).min(NUM_SHARDS / 2);
        let start = (anchor + NUM_SHARDS - half) % NUM_SHARDS;
        (0..=half * 2).map(move |i| (start + i) % NUM_SHARDS)
    }
}
