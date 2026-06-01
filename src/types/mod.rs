use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Instant;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Player state machine encoded in a single atomic byte.
/// This is the key insight that prevents double-matching without a lock.
///
/// Transitions (CAS only):
///   Waiting(0) → Claimed(1)  — by exactly one worker thread
///   Claimed(1) → Matched(2)  — by the same worker after team is formed
///   Claimed(1) → Waiting(0)  — rollback if team formation fails
///   Any        → Evicted(3)  — on player timeout or explicit leave
pub const STATE_WAITING: u8 = 0;
pub const STATE_CLAIMED: u8 = 1;
pub const STATE_MATCHED: u8 = 2;
pub const STATE_EVICTED: u8 = 3;

/// Skill is represented as a u16 [0, 10000].
/// Internally we bucket by `skill / BUCKET_WIDTH` for O(1) shard lookup.
pub type Skill = u16;
pub const SKILL_MIN: Skill = 0;
pub const SKILL_MAX: Skill = 10_000;

/// Number of shards in the skill space. Must be a power of 2 for fast modulo.
/// 256 shards → each covers ~39 skill points.
/// At 1M concurrent players this gives ~3906 players/shard on average.
pub const NUM_SHARDS: usize = 256;
pub const BUCKET_WIDTH: u16 = (SKILL_MAX / NUM_SHARDS as u16) + 1;

/// Relaxation schedule: how many extra skill buckets to include per second waited.
/// After 30s, a player will match anyone within ±~20 buckets (±780 skill points).
/// This models the latency/quality curve as a first-class tunable.
pub const RELAXATION_BUCKETS_PER_SEC: f64 = 0.67;

/// Hard eviction timeout. Players older than this are removed regardless of state.
pub const PLAYER_TTL_SECS: u64 = 120;

/// Match size constants.
pub const TEAM_SIZE: usize = 5;
pub const MATCH_SIZE: usize = TEAM_SIZE * 2; // 10 players

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    pub player_id: Option<String>, // If None, we generate one
    pub skill: Skill,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinResponse {
    pub player_id: String,
    pub position_in_queue: Option<usize>,
    pub estimated_wait_secs: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchResult {
    pub match_id: String,
    pub team_a: Vec<MatchedPlayer>,
    pub team_b: Vec<MatchedPlayer>,
    pub skill_delta: f64,   // avg(team_a) - avg(team_b), lower = better balance
    pub wait_ms_max: u64,   // longest any player waited
    pub formed_at_unix_ms: u128,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchedPlayer {
    pub player_id: String,
    pub skill: Skill,
    pub wait_ms: u64,
}

/// The core player entry. Sized carefully to fit in a cache line (64 bytes).
///
/// Layout analysis:
///   player_id: 16 bytes (UUID stored as u128 internally)
///   skill:      2 bytes
///   state:      1 byte (atomic)
///   _pad:       1 byte
///   joined_at:  8 bytes (Instant = 16 bytes on Linux/aarch64, varies)
/// We store joined_at as an Arc<Instant> to keep the hot fields compact.
#[derive(Debug)]
pub struct Player {
    pub player_id: Uuid,
    pub skill: Skill,
    /// Atomic state — the lock-free eviction primitive.
    /// Only a successful CAS from Waiting→Claimed means YOU own this player.
    pub state: AtomicU8,
    pub joined_at: Instant,
}

impl Player {
    pub fn new(player_id: Uuid, skill: Skill) -> Arc<Self> {
        Arc::new(Self {
            player_id,
            skill,
            state: AtomicU8::new(STATE_WAITING),
            joined_at: Instant::now(),
        })
    }

    /// Attempt to atomically claim this player for matching.
    /// Returns true iff this thread won the CAS race.
    #[inline(always)]
    pub fn try_claim(&self) -> bool {
        self.state
            .compare_exchange(
                STATE_WAITING,
                STATE_CLAIMED,
                Ordering::AcqRel,  // acquire on success (we read joined_at after)
                Ordering::Relaxed, // relaxed on failure (we don't read anything)
            )
            .is_ok()
    }

    /// Rollback a claim — happens when a worker claims enough players but
    /// can't form a valid team (e.g., skill window expired between claims).
    #[inline(always)]
    pub fn unclaim(&self) {
        // Only valid from Claimed state. Use Release so the store is visible
        // before any future claim attempt on another thread.
        self.state.store(STATE_WAITING, Ordering::Release);
    }

    /// Finalize — called once the match result has been written to the output channel.
    #[inline(always)]
    pub fn mark_matched(&self) {
        self.state.store(STATE_MATCHED, Ordering::Release);
    }

    /// Evict — called by the reaper task for timed-out players.
    /// Uses AcqRel so the reaper's subsequent removal from the shard is safe.
    #[inline(always)]
    pub fn evict(&self) -> bool {
        // Only evict if still Waiting — don't interrupt an in-progress match.
        self.state
            .compare_exchange(
                STATE_WAITING,
                STATE_EVICTED,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    pub fn wait_ms(&self) -> u64 {
        self.joined_at.elapsed().as_millis() as u64
    }

    pub fn wait_secs(&self) -> f64 {
        self.joined_at.elapsed().as_secs_f64()
    }

    /// Compute the current skill window half-width in bucket units.
    /// Grows linearly with wait time, capped at full range.
    pub fn relaxed_window_buckets(&self) -> u16 {
        let buckets = (self.wait_secs() * RELAXATION_BUCKETS_PER_SEC) as u16;
        buckets.min(NUM_SHARDS as u16)
    }
}

/// Compute which shard index a given skill maps to.
#[inline(always)]
pub fn skill_to_shard(skill: Skill) -> usize {
    (skill / BUCKET_WIDTH) as usize % NUM_SHARDS
}
