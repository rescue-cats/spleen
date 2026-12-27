//! `spleen-engine`: Pure lock-free fixed-slab storage and rate-limiting algorithms domain.
//!
//! Domain boundary (ADR-0001):
//! - Zero networking, wire serialization, clustering, or ambient wall-clock dependencies.
//! - Zero heap allocations on the request hot path.
//! - Fixed 32-byte cache-aligned slots in 4-way 128-byte buckets (ADR-0002).
//! - Lock-free generation-stamped CAS concurrency with zero-tombstone eviction (ADR-0003).
//! - Lock-free GCRA (64-bit CAS) and Sliding-Window Counter (128-bit CAS) (ADR-0004).

mod algo;
mod bundle;
mod clock;
mod hash;
mod lease;
mod slab;
mod slot;
mod sync;

pub use crate::bundle::{BundleDecision, BundleRule, MAX_BUNDLE_RULES};
pub use crate::clock::{Clock, FakeClock, MonotonicClock};
pub use crate::hash::{KeyHasher, hash_bytes, hash_key, normalize_hash};
pub use crate::lease::{
    LEASE_SLOT_BYTES, LeaseOutcome, ReleaseResult, ReserveDecision, SemaphoreDecision, SettleResult,
};

use crate::lease::LeaseSlab;
use crate::slab::Slab;
use crate::slot::{ALGO_GCRA, ALGO_SEMAPHORE, ALGO_SLIDING_WINDOW};
use core::fmt;

/// Size in bytes of a single 4-way set-associative bucket (4 × 32B slots = 128B).
pub const BUCKET_BYTES: usize = 128;

/// Size in bytes of a single rate-limit slot.
pub const SLOT_BYTES: usize = 32;

/// Configuration for the pre-allocated fixed-size slab engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineConfig {
    /// Total primary key slab budget in bytes (allocated upfront as 128-byte 4-way buckets).
    pub memory_bytes: usize,
    /// Optional explicit shard count (must be a non-zero power of two).
    /// When `None`, defaults to the smallest power of two `>= available_parallelism()`.
    pub num_shards: Option<usize>,
    /// Optional dedicated Lease Slab budget in bytes (ADR-0006).
    /// `0` disables lease primitives with zero memory overhead.
    pub lease_memory_bytes: usize,
}

impl EngineConfig {
    /// Creates an `EngineConfig` sized to `memory_mb` MiB with automatic power-of-two sharding.
    #[inline]
    pub const fn with_memory_mb(memory_mb: usize) -> Self {
        Self {
            memory_bytes: memory_mb.saturating_mul(1024 * 1024),
            num_shards: None,
            lease_memory_bytes: 0,
        }
    }

    /// Creates an `EngineConfig` with an explicit byte budget and shard count.
    #[inline]
    pub const fn with_bytes_and_shards(memory_bytes: usize, num_shards: usize) -> Self {
        Self {
            memory_bytes,
            num_shards: Some(num_shards),
            lease_memory_bytes: 0,
        }
    }

    /// Enables the dedicated eviction-isolated Lease Slab with `lease_memory_mb` MiB.
    #[must_use]
    #[inline]
    pub const fn with_lease_memory_mb(mut self, lease_memory_mb: usize) -> Self {
        self.lease_memory_bytes = lease_memory_mb.saturating_mul(1024 * 1024);
        self
    }

    /// Enables the dedicated eviction-isolated Lease Slab with `lease_memory_bytes` bytes.
    #[must_use]
    #[inline]
    pub const fn with_lease_memory_bytes(mut self, lease_memory_bytes: usize) -> Self {
        self.lease_memory_bytes = lease_memory_bytes;
        self
    }
}

/// Errors returned by engine construction or hot-path evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineError {
    /// Invalid configuration (e.g., non-power-of-two shard count or zero buckets).
    InvalidConfig(&'static str),
    /// Invalid rate-limit parameters (`limit == 0`, `period_ms == 0`, `ttl_ms == 0`, etc.).
    InvalidParams(&'static str),
    /// The slot currently holds an unexpired key belonging to a different algorithm.
    AlgorithmMismatch { expected: u8, found: u8 },
    /// Lease primitives were invoked while `lease_memory_bytes == 0`.
    LeasesDisabled,
    /// Dedicated Lease Slab reached 100% unexpired capacity (explicit backpressure, no eviction).
    LeaseTableFull,
    /// Multi-rule bundle exceeded compile-time stack cap `MAX_BUNDLE_RULES`.
    BundleTooLarge { len: usize, max: usize },
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid engine configuration: {msg}"),
            Self::InvalidParams(msg) => write!(f, "invalid rate-limit parameters: {msg}"),
            Self::AlgorithmMismatch { expected, found } => {
                write!(
                    f,
                    "algorithm mismatch for key slot: expected algo {expected}, found algo {found}"
                )
            }
            Self::LeasesDisabled => {
                write!(
                    f,
                    "lease slab is disabled (configure --lease-memory-mb > 0)"
                )
            }
            Self::LeaseTableFull => write!(f, "dedicated lease slab is full"),
            Self::BundleTooLarge { len, max } => {
                write!(f, "multi-rule bundle size {len} exceeds maximum {max}")
            }
        }
    }
}

impl std::error::Error for EngineError {}

/// Decision returned by a rate-limit evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateDecision {
    /// Whether the request is allowed.
    pub allowed: bool,
    /// Remaining tokens available immediately after this evaluation.
    pub remaining: u32,
    /// Milliseconds to wait before retrying (`0` when allowed, `u32::MAX` if impossible).
    pub retry_after_ms: u32,
    /// Milliseconds until the key's state fully resets to idle capacity.
    pub reset_ms: u32,
}

/// Parameters for a GCRA rate-limit evaluation.
///
/// Precomputes `emission_interval_ns`, `dvt_ns`, and a Barrett/reciprocal multiplier at
/// construction time so the hot path executes zero hardware integer divisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcraParams {
    limit: u32,
    period_ms: u32,
    burst: u32,
    cost: u32,
    emission_ns: u64,
    dvt_ns: u64,
    inv_emission: u64,
}

impl GcraParams {
    /// Validates and constructs `GcraParams`.
    #[inline]
    pub const fn new(
        limit: u32,
        period_ms: u32,
        burst: u32,
        cost: u32,
    ) -> Result<Self, EngineError> {
        if limit == 0 {
            return Err(EngineError::InvalidParams("limit must be > 0"));
        }
        if period_ms == 0 {
            return Err(EngineError::InvalidParams("period_ms must be > 0"));
        }
        let window_nanos = (period_ms as u64) * 1_000_000;
        let t = window_nanos / (limit as u64);
        let emission_ns = if t == 0 { 1 } else { t };
        let capacity = if burst == 0 { 1 } else { burst };
        let dvt_ns = emission_ns.saturating_mul(capacity as u64);
        let inv_emission = if emission_ns <= 1 {
            0
        } else {
            (1u128 << 64).div_ceil(emission_ns as u128) as u64
        };
        Ok(Self {
            limit,
            period_ms,
            burst,
            cost,
            emission_ns,
            dvt_ns,
            inv_emission,
        })
    }

    /// Sustained requests permitted per `period_ms`.
    #[inline]
    pub const fn limit(&self) -> u32 {
        self.limit
    }

    /// Period duration in milliseconds.
    #[inline]
    pub const fn period_ms(&self) -> u32 {
        self.period_ms
    }

    /// Configured burst parameter (`0` is treated as strict pacing = `1`).
    #[inline]
    pub const fn burst(&self) -> u32 {
        self.burst
    }

    /// Token cost of this request.
    #[inline]
    pub const fn cost(&self) -> u32 {
        self.cost
    }

    /// Effective token bucket burst capacity (`burst.max(1)`).
    #[inline]
    pub const fn capacity(&self) -> u32 {
        if self.burst == 0 { 1 } else { self.burst }
    }

    /// Precomputed emission interval `T = period_ns / limit` in nanoseconds (`>= 1`).
    #[inline]
    pub(crate) const fn emission_interval_ns(&self) -> u64 {
        self.emission_ns
    }

    /// Precomputed delay variation tolerance `DVT = emission_interval_ns * capacity`.
    #[inline]
    pub(crate) const fn dvt_ns(&self) -> u64 {
        self.dvt_ns
    }

    /// Exact division-free `floor(n / self.emission_ns)` using the precomputed 64-bit reciprocal.
    ///
    /// Proof of exactness for all `n < 2^64` and `d >= 2`:
    /// Let `r = ceil(2^64 / d) = (2^64 + delta) / d` with `0 <= delta < d`.
    /// Then `n / d <= (n * r) / 2^64 = n / d + (n * delta) / (d * 2^64) < n / d + 1`.
    /// Thus `q = floor((n * r) / 2^64)` is either `floor(n / d)` or `floor(n / d) + 1`,
    /// and a single `if q * d > n { q -= 1 }` correction yields the exact quotient.
    #[inline]
    pub(crate) const fn div_by_emission(&self, n: u64) -> u64 {
        if self.emission_ns <= 1 {
            return n;
        }
        let mut q = (((n as u128) * (self.inv_emission as u128)) >> 64) as u64;
        if q.saturating_mul(self.emission_ns) > n {
            q -= 1;
        }
        q
    }
}

/// Parameters for a Sliding-Window Counter evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlidingWindowParams {
    /// Maximum interpolated requests permitted per `period_ms`.
    pub limit: u32,
    /// Window duration in milliseconds.
    pub period_ms: u32,
    /// Token cost of this request (`0` performs a read-only peek).
    pub cost: u32,
}

impl SlidingWindowParams {
    /// Validates and constructs `SlidingWindowParams`.
    #[inline]
    pub const fn new(limit: u32, period_ms: u32, cost: u32) -> Result<Self, EngineError> {
        if limit == 0 {
            return Err(EngineError::InvalidParams("limit must be > 0"));
        }
        if period_ms == 0 {
            return Err(EngineError::InvalidParams("period_ms must be > 0"));
        }
        Ok(Self {
            limit,
            period_ms,
            cost,
        })
    }
}

/// Point-in-time observability snapshot of the slab engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineStats {
    pub num_shards: usize,
    pub total_buckets: usize,
    pub total_slots: usize,
    pub slab_bytes: usize,
    pub evictions: u64,
    pub lease_slots: usize,
    pub lease_bytes: usize,
    pub lease_reclaims: u64,
}

/// Lock-free, fixed-slab rate-limiting engine (`Send + Sync`).
pub struct Engine<C: Clock = MonotonicClock> {
    slab: Slab,
    lease_slab: Option<LeaseSlab>,
    clock: C,
}

impl<C: Clock> fmt::Debug for Engine<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Engine")
            .field("num_shards", &self.slab.num_shards())
            .field("total_slots", &self.slab.total_slots())
            .field("evictions", &self.slab.total_evictions())
            .field(
                "lease_slots",
                &self.lease_slab.as_ref().map_or(0, LeaseSlab::total_slots),
            )
            .finish_non_exhaustive()
    }
}

impl<C: Clock> Engine<C> {
    /// Allocates the fixed-size sharded slab upfront with the injected monotonic `clock`.
    pub fn new(config: EngineConfig, clock: C) -> Result<Self, EngineError> {
        let num_shards = match config.num_shards {
            Some(n) => n,
            None => default_shard_count(),
        };
        if num_shards == 0 || !num_shards.is_power_of_two() {
            return Err(EngineError::InvalidConfig(
                "num_shards must be a non-zero power of two",
            ));
        }

        let total_buckets = config.memory_bytes / BUCKET_BYTES;
        let buckets_per_shard = total_buckets / num_shards;
        let slab = Slab::new(num_shards, buckets_per_shard)?;
        let lease_slab = if config.lease_memory_bytes > 0 {
            Some(LeaseSlab::new(num_shards, config.lease_memory_bytes)?)
        } else {
            None
        };
        Ok(Self {
            slab,
            lease_slab,
            clock,
        })
    }

    #[inline]
    fn require_lease_slab(&self) -> Result<&LeaseSlab, EngineError> {
        self.lease_slab.as_ref().ok_or(EngineError::LeasesDisabled)
    }

    /// Returns a reference to the injected clock.
    #[inline]
    pub fn clock(&self) -> &C {
        &self.clock
    }

    /// Returns the number of independent shards.
    #[inline]
    pub fn num_shards(&self) -> usize {
        self.slab.num_shards()
    }

    /// Returns total pre-allocated 32-byte slots across all shards.
    #[inline]
    pub fn total_slots(&self) -> usize {
        self.slab.total_slots()
    }

    /// Returns whether 128-bit atomic operations are guaranteed hardware lock-free on this target.
    #[inline]
    pub const fn atomic_u128_is_lock_free() -> bool {
        crate::sync::StatePair::is_lock_free()
    }

    /// Returns a point-in-time snapshot of engine capacity and eviction counts.
    #[inline]
    pub fn stats(&self) -> EngineStats {
        let total_buckets = self.slab.total_buckets();
        let (lease_slots, lease_bytes, lease_reclaims) = match self.lease_slab.as_ref() {
            Some(ls) => (ls.total_slots(), ls.total_bytes(), ls.total_reclaims()),
            None => (0, 0, 0),
        };
        EngineStats {
            num_shards: self.slab.num_shards(),
            total_buckets,
            total_slots: self.slab.total_slots(),
            slab_bytes: total_buckets * BUCKET_BYTES,
            evictions: self.slab.total_evictions(),
            lease_slots,
            lease_bytes,
            lease_reclaims,
        }
    }

    /// Evaluates and atomically applies a GCRA rate-limit check for `key_hash`.
    #[inline]
    pub fn check_gcra(
        &self,
        key_hash: u64,
        params: GcraParams,
    ) -> Result<RateDecision, EngineError> {
        let now_ns = self.clock.now_ns();
        self.check_gcra_at(key_hash, params, now_ns)
    }

    /// Evaluates and atomically applies a GCRA check at an explicit `now_ns` timestamp
    /// (enables batch clock amortization across pipelined requests).
    #[inline]
    pub fn check_gcra_at(
        &self,
        key_hash: u64,
        params: GcraParams,
        now_ns: u64,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        algo::gcra::check(&self.slab, key_hash, params, now_ns)
    }

    /// Evaluates a read-only GCRA check without mutating or allocating any slot.
    #[inline]
    pub fn peek_gcra(
        &self,
        key_hash: u64,
        params: GcraParams,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        let now_ns = self.clock.now_ns();
        algo::gcra::peek(&self.slab, key_hash, params, now_ns)
    }

    /// Lock-free compensating refund for GCRA (used by Phase 3 multi-rule rollback).
    #[inline]
    pub fn refund_gcra(&self, key_hash: u64, params: GcraParams) -> Result<bool, EngineError> {
        let key_hash = normalize_hash(key_hash);
        let now_ns = self.clock.now_ns();
        algo::gcra::refund(&self.slab, key_hash, params, now_ns)
    }

    /// Evaluates and atomically applies a Sliding-Window Counter check for `key_hash`.
    #[inline]
    pub fn check_sliding_window(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
    ) -> Result<RateDecision, EngineError> {
        let now_ms = self.clock.now_ms();
        self.check_sliding_window_at(key_hash, params, now_ms)
    }

    /// Evaluates and atomically applies a Sliding-Window Counter check at an explicit `now_ms`.
    #[inline]
    pub fn check_sliding_window_at(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
        now_ms: u64,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        algo::sliding_window::check(&self.slab, key_hash, params, now_ms)
    }

    /// Evaluates a read-only Sliding-Window Counter check without mutating or allocating any slot.
    #[inline]
    pub fn peek_sliding_window(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        let now_ms = self.clock.now_ms();
        algo::sliding_window::peek(&self.slab, key_hash, params, now_ms)
    }

    /// Unconditionally consumes GCRA tokens (Envoy `QuotaMode::CONSUME` / overage debit).
    #[inline]
    pub fn consume_gcra_at(
        &self,
        key_hash: u64,
        params: GcraParams,
        now_ns: u64,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        algo::gcra::consume_unconditional(&self.slab, key_hash, params, now_ns)
    }

    /// Lock-free compensating refund for Sliding-Window Counter (used by Phase 3 multi-rule rollback).
    #[inline]
    pub fn refund_sliding_window(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
    ) -> Result<bool, EngineError> {
        let key_hash = normalize_hash(key_hash);
        let now_ms = self.clock.now_ms();
        algo::sliding_window::refund(&self.slab, key_hash, params, now_ms)
    }

    /// Unconditionally consumes Sliding-Window tokens (Envoy `QuotaMode::CONSUME` / overage debit).
    #[inline]
    pub fn consume_sliding_window_at(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
        now_ms: u64,
    ) -> Result<RateDecision, EngineError> {
        let key_hash = normalize_hash(key_hash);
        algo::sliding_window::consume_unconditional(&self.slab, key_hash, params, now_ms)
    }

    // -------------------------------------------------------------------------
    // Phase 3: Two-Phase Reserve / Settle (LLM & Metered Quotas, ADR-0006)
    // -------------------------------------------------------------------------

    /// Atomically reserves `params.cost()` GCRA tokens and returns an opaque `lease_id`.
    #[inline]
    pub fn reserve_gcra(
        &self,
        key_hash: u64,
        params: GcraParams,
        ttl_ms: u32,
    ) -> Result<ReserveDecision, EngineError> {
        let now_ns = self.clock.now_ns();
        self.reserve_gcra_at(key_hash, params, ttl_ms, now_ns)
    }

    /// Atomically reserves `params.cost()` GCRA tokens at an explicit `now_ns` timestamp.
    #[inline]
    pub fn reserve_gcra_at(
        &self,
        key_hash: u64,
        params: GcraParams,
        ttl_ms: u32,
        now_ns: u64,
    ) -> Result<ReserveDecision, EngineError> {
        let lease_slab = self.require_lease_slab()?;
        let key_hash = normalize_hash(key_hash);
        lease::reserve_gcra(&self.slab, lease_slab, key_hash, params, ttl_ms, now_ns)
    }

    /// Atomically reserves `params.cost` Sliding-Window tokens and returns an opaque `lease_id`.
    #[inline]
    pub fn reserve_sliding_window(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
        ttl_ms: u32,
    ) -> Result<ReserveDecision, EngineError> {
        let now_ms = self.clock.now_ms();
        self.reserve_sliding_window_at(key_hash, params, ttl_ms, now_ms)
    }

    /// Atomically reserves `params.cost` Sliding-Window tokens at an explicit `now_ms`.
    #[inline]
    pub fn reserve_sliding_window_at(
        &self,
        key_hash: u64,
        params: SlidingWindowParams,
        ttl_ms: u32,
        now_ms: u64,
    ) -> Result<ReserveDecision, EngineError> {
        let lease_slab = self.require_lease_slab()?;
        let key_hash = normalize_hash(key_hash);
        lease::reserve_sliding_window(&self.slab, lease_slab, key_hash, params, ttl_ms, now_ms)
    }

    /// Settles an active reservation, refunding `(estimated - actual)` or debiting overage
    /// `(actual - estimated)` atomically and idempotently.
    #[inline]
    pub fn settle(
        &self,
        key_hash: u64,
        lease_id: u64,
        actual_cost: u32,
    ) -> Result<SettleResult, EngineError> {
        let now_ns = self.clock.now_ns();
        self.settle_at(key_hash, lease_id, actual_cost, now_ns)
    }

    /// Settles an active reservation at an explicit `now_ns` timestamp.
    #[inline]
    pub fn settle_at(
        &self,
        key_hash: u64,
        lease_id: u64,
        actual_cost: u32,
        now_ns: u64,
    ) -> Result<SettleResult, EngineError> {
        let lease_slab = self.require_lease_slab()?;
        let key_hash = normalize_hash(key_hash);
        Ok(lease::settle(
            &self.slab,
            lease_slab,
            key_hash,
            lease_id,
            actual_cost,
            now_ns,
        ))
    }

    // -------------------------------------------------------------------------
    // Phase 3: In-Flight Concurrency Semaphores (ADR-0006)
    // -------------------------------------------------------------------------

    /// Acquires one concurrency permit up to `max_concurrency`, automatically reclaiming
    /// leaked leases whose `lease_ttl_ms` has elapsed.
    #[inline]
    pub fn acquire_semaphore(
        &self,
        key_hash: u64,
        max_concurrency: u32,
        lease_ttl_ms: u32,
    ) -> Result<SemaphoreDecision, EngineError> {
        let now_ms = self.clock.now_ms();
        self.acquire_semaphore_at(key_hash, max_concurrency, lease_ttl_ms, now_ms)
    }

    /// Acquires one concurrency permit at an explicit `now_ms` timestamp.
    #[inline]
    pub fn acquire_semaphore_at(
        &self,
        key_hash: u64,
        max_concurrency: u32,
        lease_ttl_ms: u32,
        now_ms: u64,
    ) -> Result<SemaphoreDecision, EngineError> {
        let lease_slab = self.require_lease_slab()?;
        let key_hash = normalize_hash(key_hash);
        lease::acquire_semaphore(
            &self.slab,
            lease_slab,
            key_hash,
            max_concurrency,
            lease_ttl_ms,
            now_ms,
        )
    }

    /// Releases an in-flight concurrency permit identified by `lease_id` (idempotent).
    #[inline]
    pub fn release_semaphore(
        &self,
        key_hash: u64,
        lease_id: u64,
    ) -> Result<ReleaseResult, EngineError> {
        let now_ms = self.clock.now_ms();
        self.release_semaphore_at(key_hash, lease_id, now_ms)
    }

    /// Releases an in-flight concurrency permit at an explicit `now_ms` timestamp.
    #[inline]
    pub fn release_semaphore_at(
        &self,
        key_hash: u64,
        lease_id: u64,
        now_ms: u64,
    ) -> Result<ReleaseResult, EngineError> {
        let lease_slab = self.require_lease_slab()?;
        let key_hash = normalize_hash(key_hash);
        Ok(lease::release_semaphore(
            &self.slab, lease_slab, key_hash, lease_id, now_ms,
        ))
    }

    // -------------------------------------------------------------------------
    // Phase 3: Atomic Multi-Rule Bundles (ADR-0007)
    // -------------------------------------------------------------------------

    /// Atomically evaluates and applies `rules` (`1..=MAX_BUNDLE_RULES`).
    /// If any rule denies, all previously incremented rules in the bundle are rolled back.
    #[inline]
    pub fn check_bundle(&self, rules: &[BundleRule]) -> Result<BundleDecision, EngineError> {
        let now_ns = self.clock.now_ns();
        bundle::check_bundle(&self.slab, rules, now_ns, None)
    }

    /// Atomically evaluates and applies `rules` at `now_ns`, optionally writing per-rule
    /// decisions into `out_decisions[..rules.len()]`.
    #[inline]
    pub fn check_bundle_at(
        &self,
        rules: &[BundleRule],
        now_ns: u64,
        out_decisions: Option<&mut [RateDecision]>,
    ) -> Result<BundleDecision, EngineError> {
        bundle::check_bundle(&self.slab, rules, now_ns, out_decisions)
    }

    /// Read-only bundle pre-check at `now_ns` (Envoy `QuotaMode::CHECK`).
    #[inline]
    pub fn peek_bundle_at(
        &self,
        rules: &[BundleRule],
        now_ns: u64,
        out_decisions: Option<&mut [RateDecision]>,
    ) -> Result<BundleDecision, EngineError> {
        bundle::peek_bundle(&self.slab, rules, now_ns, out_decisions)
    }

    /// Unconditional bundle consumption at `now_ns` (Envoy `QuotaMode::CONSUME`).
    #[inline]
    pub fn consume_bundle_at(
        &self,
        rules: &[BundleRule],
        now_ns: u64,
        out_decisions: Option<&mut [RateDecision]>,
    ) -> Result<BundleDecision, EngineError> {
        bundle::consume_bundle(&self.slab, rules, now_ns, out_decisions)
    }

    /// Algorithm tag constants for callers inspecting `EngineError::AlgorithmMismatch`.
    pub const ALGO_GCRA: u8 = ALGO_GCRA;
    pub const ALGO_SLIDING_WINDOW: u8 = ALGO_SLIDING_WINDOW;
    pub const ALGO_SEMAPHORE: u8 = ALGO_SEMAPHORE;
}

fn default_shard_count() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    cores.next_power_of_two()
}

#[cfg(test)]
mod tests;
