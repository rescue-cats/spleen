//! Dedicated fixed-size Lease Slab for Two-Phase Reserve/Settle and In-Flight Concurrency
//! Semaphores (ADR-0006).
//!
//! Design invariants:
//! - Strictly isolated from the primary rate-limit key slab so rate-limit key churn can never
//!   evict an active semaphore lease or unsettled LLM quota reservation.
//! - Pre-allocated fixed 32-byte `LeaseSlot` entries (`#[repr(C, align(32))]`), zero hot-path
//!   heap allocations, strictly lock-free (`AtomicU64` CAS loops).
//! - O(1) direct-indexed lookup via `lease_id: u64` encoding `(tag, gen, shard_id, slot_idx)`.
//! - Explicit `EngineError::LeaseTableFull` backpressure when all lease slots in a shard are
//!   actively held and unexpired.
//! - Automatic lazy reclamation of leaked semaphore leases from crashed workers once
//!   `now_ms > expire_at_ms`, with an O(1) `min_expire_at_ms` fast-path on denied `ACQUIRE`.

use crate::algo::{gcra, sliding_window};
use crate::slab::{HitOutcome, Slab};
use crate::slot::{
    ALGO_SEMAPHORE, EXP_MASK, diff_u48, is_expired, pack_sem_state_a, pack_sem_state_b,
    sem_active_count, sem_state_b_parts, state_a_gen,
};
use crate::sync::{AtomicU64, Ordering, spin_loop, yield_now};
use crate::{EngineError, GcraParams, RateDecision, SlidingWindowParams};

/// Size in bytes of a single pre-allocated lease record.
pub const LEASE_SLOT_BYTES: usize = 32;

const LEASE_STATE_EMPTY: u8 = 0;
const LEASE_STATE_CLAIMING: u8 = 1;
const LEASE_STATE_ACTIVE: u8 = 2;
const LEASE_STATE_FINALIZED: u8 = 3;

const LEASE_KIND_RESERVE_GCRA: u8 = 1;
const LEASE_KIND_RESERVE_SW: u8 = 2;
const LEASE_KIND_SEMAPHORE: u8 = 3;

/// Fixed non-zero tag placed in bits `56..64` of `lease_id` so valid IDs are always non-zero.
const LEASE_ID_TAG: u8 = 1;

/// Maximum bounded reclamation retries on concurrent `ACQUIRE` contention.
const MAX_RECLAIM_ROUNDS: usize = 4;

/// Fixed 32-byte lease record (`#[repr(C, align(32))]`).
#[cfg_attr(not(loom), repr(C, align(32)))]
struct LeaseSlot {
    /// Parent key hash (`0` when empty). Offset `0..8`.
    key_hash: AtomicU64,
    /// Packed `[state: 4][kind: 4][gen: 8][expire_at_ms: 48]`. Offset `8..16`.
    meta: AtomicU64,
    /// Primary payload (`[estimated_cost: 32 | limit: 32]` or `[key_slot_gen: 8 | max_conc: 32]`). Offset `16..24`.
    detail_a: AtomicU64,
    /// Secondary payload (`[period_ms: 32 | burst: 32]` or `0`). Offset `24..32`.
    detail_b: AtomicU64,
}

impl LeaseSlot {
    #[inline]
    fn empty() -> Self {
        Self {
            key_hash: AtomicU64::new(0),
            meta: AtomicU64::new(0),
            detail_a: AtomicU64::new(0),
            detail_b: AtomicU64::new(0),
        }
    }
}

#[cfg(not(loom))]
const _: () = {
    assert!(core::mem::size_of::<LeaseSlot>() == 32);
    assert!(core::mem::align_of::<LeaseSlot>() == 32);
};

#[inline]
const fn pack_lease_meta(state: u8, kind: u8, gen_ver: u8, expire_at_ms: u64) -> u64 {
    (((state & 0x0F) as u64) << 60)
        | (((kind & 0x0F) as u64) << 56)
        | ((gen_ver as u64) << 48)
        | (expire_at_ms & EXP_MASK)
}

#[inline]
const fn lease_state(meta: u64) -> u8 {
    ((meta >> 60) & 0x0F) as u8
}

#[inline]
const fn lease_kind(meta: u64) -> u8 {
    ((meta >> 56) & 0x0F) as u8
}

#[inline]
const fn lease_gen(meta: u64) -> u8 {
    ((meta >> 48) & 0xFF) as u8
}

#[inline]
const fn lease_expire_at_ms(meta: u64) -> u64 {
    meta & EXP_MASK
}

#[inline]
const fn encode_lease_id(gen_ver: u8, shard_id: usize, slot_idx: usize) -> u64 {
    ((LEASE_ID_TAG as u64) << 56)
        | ((gen_ver as u64) << 48)
        | (((shard_id as u64) & 0xFFFF) << 32)
        | ((slot_idx as u64) & 0xFFFF_FFFF)
}

#[inline]
const fn decode_lease_id(lease_id: u64) -> Option<(u8, usize, usize)> {
    let tag = (lease_id >> 56) as u8;
    if tag != LEASE_ID_TAG {
        return None;
    }
    let gen_ver = ((lease_id >> 48) & 0xFF) as u8;
    let shard_id = ((lease_id >> 32) & 0xFFFF) as usize;
    let slot_idx = (lease_id & 0xFFFF_FFFF) as usize;
    Some((gen_ver, shard_id, slot_idx))
}

#[inline]
const fn pack_reserve_detail_a(estimated_cost: u32, limit: u32) -> u64 {
    ((estimated_cost as u64) << 32) | (limit as u64)
}

#[inline]
const fn unpack_reserve_detail_a(val: u64) -> (u32, u32) {
    ((val >> 32) as u32, val as u32)
}

#[inline]
const fn pack_reserve_detail_b(period_ms: u32, burst: u32) -> u64 {
    ((period_ms as u64) << 32) | (burst as u64)
}

#[inline]
const fn unpack_reserve_detail_b(val: u64) -> (u32, u32) {
    ((val >> 32) as u32, val as u32)
}

#[inline]
const fn pack_sem_detail_a(key_slot_gen: u8, max_concurrency: u32) -> u64 {
    ((key_slot_gen as u64) << 32) | (max_concurrency as u64)
}

#[inline]
const fn unpack_sem_detail_a(val: u64) -> (u8, u32) {
    (((val >> 32) & 0xFF) as u8, val as u32)
}

/// Cache-line-padded shard of pre-allocated 32-byte lease slots.
#[repr(align(64))]
struct LeaseShard {
    slots: Box<[LeaseSlot]>,
    cursor: AtomicU64,
    active_reclaims: AtomicU64,
}

impl LeaseShard {
    fn new(slots_per_shard: usize) -> Self {
        let mut vec = Vec::with_capacity(slots_per_shard);
        for _ in 0..slots_per_shard {
            vec.push(LeaseSlot::empty());
        }
        Self {
            slots: vec.into_boxed_slice(),
            cursor: AtomicU64::new(0),
            active_reclaims: AtomicU64::new(0),
        }
    }
}

/// Dedicated, fixed-size sharded lease slab strictly isolated from the primary key slab.
pub(crate) struct LeaseSlab {
    shards: Box<[LeaseShard]>,
    slots_per_shard: usize,
}

#[derive(Clone, Copy)]
struct LeaseClaimSpec {
    key_hash: u64,
    kind: u8,
    expire_at_ms: u64,
    detail_a: u64,
    detail_b: u64,
}

impl LeaseSlab {
    /// Allocates `slots_per_shard` 32-byte lease slots per shard upfront.
    pub(crate) fn new(num_shards: usize, lease_memory_bytes: usize) -> Result<Self, EngineError> {
        if num_shards == 0 || !num_shards.is_power_of_two() || num_shards > (u16::MAX as usize) {
            return Err(EngineError::InvalidConfig(
                "num_shards must be a non-zero power of two <= 65535",
            ));
        }
        let total_slots = lease_memory_bytes / LEASE_SLOT_BYTES;
        let slots_per_shard = total_slots / num_shards;
        if slots_per_shard == 0 {
            return Err(EngineError::InvalidConfig(
                "lease_memory_bytes too small to allocate at least one 32B lease slot per shard",
            ));
        }
        if slots_per_shard > (u32::MAX as usize) {
            return Err(EngineError::InvalidConfig(
                "lease_memory_bytes exceeds maximum addressable slots per shard",
            ));
        }

        let mut shards = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            shards.push(LeaseShard::new(slots_per_shard));
        }
        Ok(Self {
            shards: shards.into_boxed_slice(),
            slots_per_shard,
        })
    }

    #[inline]
    pub(crate) fn total_slots(&self) -> usize {
        self.shards.len() * self.slots_per_shard
    }

    #[inline]
    pub(crate) fn total_bytes(&self) -> usize {
        self.total_slots() * LEASE_SLOT_BYTES
    }

    #[inline]
    pub(crate) fn total_reclaims(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.active_reclaims.load(Ordering::Relaxed))
            .sum()
    }

    /// Claims a free, finalized, or expired `LeaseSlot` in `shard_id`.
    ///
    /// If an expired `ACTIVE` semaphore lease belonging to another key is recycled,
    /// returns `Some((old_key_hash, old_key_slot_gen))` alongside the new `lease_id` so the
    /// caller can atomically decrement the old key's in-flight semaphore counter.
    fn claim(
        &self,
        shard_id: usize,
        spec: LeaseClaimSpec,
        current_ms: u64,
    ) -> Result<(u64, Option<(u64, u8)>), EngineError> {
        let shard = &self.shards[shard_id];
        let len = shard.slots.len();
        let start = (shard.cursor.fetch_add(1, Ordering::Relaxed) as usize) % len;
        let mut spins = 0u32;

        // Allow up to two passes in case a slot was momentarily in CLAIMING state.
        for _pass in 0..2 {
            let mut saw_claiming = false;
            for offset in 0..len {
                let idx = (start + offset) % len;
                let slot = &shard.slots[idx];
                let m = slot.meta.load(Ordering::Acquire);
                let st = lease_state(m);

                if st == LEASE_STATE_CLAIMING {
                    saw_claiming = true;
                    continue;
                }

                let was_expired_active =
                    st == LEASE_STATE_ACTIVE && is_expired(current_ms, lease_expire_at_ms(m));
                let claimable =
                    st == LEASE_STATE_EMPTY || st == LEASE_STATE_FINALIZED || was_expired_active;
                if !claimable {
                    continue;
                }

                let old_gen = lease_gen(m);
                let old_kind = lease_kind(m);
                let claiming_meta = pack_lease_meta(
                    LEASE_STATE_CLAIMING,
                    old_kind,
                    old_gen,
                    lease_expire_at_ms(m),
                );
                if slot
                    .meta
                    .compare_exchange(m, claiming_meta, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    saw_claiming = true;
                    continue;
                }

                // Exclusively own this LeaseSlot while in CLAIMING state.
                let expired_sem = if was_expired_active && old_kind == LEASE_KIND_SEMAPHORE {
                    let old_kh = slot.key_hash.load(Ordering::Acquire);
                    let (old_slot_gen, _) =
                        unpack_sem_detail_a(slot.detail_a.load(Ordering::Acquire));
                    shard.active_reclaims.fetch_add(1, Ordering::Relaxed);
                    Some((old_kh, old_slot_gen))
                } else {
                    None
                };

                let new_gen = old_gen.wrapping_add(1);
                slot.key_hash.store(spec.key_hash, Ordering::Relaxed);
                slot.detail_a.store(spec.detail_a, Ordering::Relaxed);
                slot.detail_b.store(spec.detail_b, Ordering::Relaxed);
                slot.meta.store(
                    pack_lease_meta(LEASE_STATE_ACTIVE, spec.kind, new_gen, spec.expire_at_ms),
                    Ordering::Release,
                );

                return Ok((encode_lease_id(new_gen, shard_id, idx), expired_sem));
            }
            if !saw_claiming {
                break;
            }
            backoff(&mut spins);
        }

        Err(EngineError::LeaseTableFull)
    }
}

/// Decision returned by `RESERVE` (Two-Phase LLM / Metered Quota).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReserveDecision {
    /// Whether the estimated cost was reserved.
    pub allowed: bool,
    /// Opaque non-zero lease handle (`0` when denied).
    pub lease_id: u64,
    /// Underlying rate-limit decision after reserving `estimated_cost`.
    pub decision: RateDecision,
}

/// Idempotent outcome of a `SETTLE` or `RELEASE` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseOutcome {
    /// Lease transitioned cleanly from `ACTIVE` to `FINALIZED` and adjustment was applied.
    Applied,
    /// Lease was already settled or released previously (idempotent no-op).
    AlreadyFinalized,
    /// Lease TTL elapsed prior to settlement/release (auto-expired; no-op).
    Expired,
    /// Lease ID is invalid, does not belong to `key_hash`, or has a mismatched lease type.
    NotFound,
}

/// Result returned by `SETTLE(key_hash, lease_id, actual_cost)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettleResult {
    pub outcome: LeaseOutcome,
    pub estimated_cost: u32,
    pub actual_cost: u32,
    /// Signed cost adjustment applied (`actual_cost - estimated_cost`; negative = refunded).
    pub delta: i64,
}

/// Decision returned by `ACQUIRE(key_hash, max_concurrency, lease_ttl_ms)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SemaphoreDecision {
    /// Whether a concurrency permit was acquired.
    pub allowed: bool,
    /// Opaque non-zero lease handle (`0` when denied).
    pub lease_id: u64,
    /// Remaining concurrency permits available immediately after this call.
    pub remaining: u32,
    /// Earliest estimated milliseconds until an active lease expires (`0` when allowed).
    pub retry_after_ms: u32,
    /// Active in-flight concurrency count observed.
    pub in_flight: u32,
}

/// Result returned by `RELEASE(key_hash, lease_id)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReleaseResult {
    pub outcome: LeaseOutcome,
}

// =============================================================================
// Two-Phase Reserve / Settle (LLM & Metered Quotas)
// =============================================================================

/// Atomically reserves `params.cost()` GCRA tokens and records a short-lived lease.
pub(crate) fn reserve_gcra(
    slab: &Slab,
    lease_slab: &LeaseSlab,
    key_hash: u64,
    params: GcraParams,
    ttl_ms: u32,
    now_ns: u64,
) -> Result<ReserveDecision, EngineError> {
    if ttl_ms == 0 {
        return Err(EngineError::InvalidParams("ttl_ms must be > 0"));
    }

    let decision = gcra::check(slab, key_hash, params, now_ns)?;
    if !decision.allowed {
        return Ok(ReserveDecision {
            allowed: false,
            lease_id: 0,
            decision,
        });
    }

    let current_ms = now_ns / 1_000_000;
    let expire_at_ms = current_ms.wrapping_add(u64::from(ttl_ms));
    let shard_id = slab.shard_index(key_hash);
    let spec = LeaseClaimSpec {
        key_hash,
        kind: LEASE_KIND_RESERVE_GCRA,
        expire_at_ms,
        detail_a: pack_reserve_detail_a(params.cost(), params.limit()),
        detail_b: pack_reserve_detail_b(params.period_ms(), params.burst()),
    };

    match lease_slab.claim(shard_id, spec, current_ms) {
        Ok((lease_id, expired_sem)) => {
            if let Some((old_kh, old_slot_gen)) = expired_sem {
                decrement_semaphore_count(slab, old_kh, old_slot_gen, 1, current_ms);
            }
            Ok(ReserveDecision {
                allowed: true,
                lease_id,
                decision,
            })
        }
        Err(err) => {
            // Roll back the deducted estimated_cost so failed RESERVE consumes zero quota.
            let _ = gcra::refund(slab, key_hash, params, now_ns);
            Err(err)
        }
    }
}

/// Atomically reserves `params.cost` Sliding-Window tokens and records a short-lived lease.
pub(crate) fn reserve_sliding_window(
    slab: &Slab,
    lease_slab: &LeaseSlab,
    key_hash: u64,
    params: SlidingWindowParams,
    ttl_ms: u32,
    now_ms: u64,
) -> Result<ReserveDecision, EngineError> {
    if ttl_ms == 0 {
        return Err(EngineError::InvalidParams("ttl_ms must be > 0"));
    }

    let decision = sliding_window::check(slab, key_hash, params, now_ms)?;
    if !decision.allowed {
        return Ok(ReserveDecision {
            allowed: false,
            lease_id: 0,
            decision,
        });
    }

    let expire_at_ms = now_ms.wrapping_add(u64::from(ttl_ms));
    let shard_id = slab.shard_index(key_hash);
    let spec = LeaseClaimSpec {
        key_hash,
        kind: LEASE_KIND_RESERVE_SW,
        expire_at_ms,
        detail_a: pack_reserve_detail_a(params.cost, params.limit),
        detail_b: pack_reserve_detail_b(params.period_ms, 0),
    };

    match lease_slab.claim(shard_id, spec, now_ms) {
        Ok((lease_id, expired_sem)) => {
            if let Some((old_kh, old_slot_gen)) = expired_sem {
                decrement_semaphore_count(slab, old_kh, old_slot_gen, 1, now_ms);
            }
            Ok(ReserveDecision {
                allowed: true,
                lease_id,
                decision,
            })
        }
        Err(err) => {
            let _ = sliding_window::refund(slab, key_hash, params, now_ms);
            Err(err)
        }
    }
}

enum ReserveFinalize {
    Finalized {
        kind: u8,
        estimated_cost: u32,
        limit: u32,
        period_ms: u32,
        burst: u32,
    },
    Early(SettleResult),
}

fn try_finalize_reserve_slot(
    slot: &LeaseSlot,
    key_hash: u64,
    gen_ver: u8,
    actual_cost: u32,
    current_ms: u64,
) -> ReserveFinalize {
    let mut spins = 0u32;
    loop {
        let m1 = slot.meta.load(Ordering::Acquire);
        let st = lease_state(m1);
        if st == LEASE_STATE_CLAIMING {
            backoff(&mut spins);
            continue;
        }
        if st == LEASE_STATE_EMPTY {
            return ReserveFinalize::Early(SettleResult {
                outcome: LeaseOutcome::NotFound,
                estimated_cost: 0,
                actual_cost,
                delta: 0,
            });
        }
        if lease_gen(m1) != gen_ver {
            return ReserveFinalize::Early(SettleResult {
                outcome: LeaseOutcome::Expired,
                estimated_cost: 0,
                actual_cost,
                delta: 0,
            });
        }

        let kh = slot.key_hash.load(Ordering::Acquire);
        let da = slot.detail_a.load(Ordering::Acquire);
        let db = slot.detail_b.load(Ordering::Acquire);
        let m2 = slot.meta.load(Ordering::Acquire);
        if m1 != m2 {
            backoff(&mut spins);
            continue;
        }

        let kind = lease_kind(m1);
        if kh != key_hash || (kind != LEASE_KIND_RESERVE_GCRA && kind != LEASE_KIND_RESERVE_SW) {
            return ReserveFinalize::Early(SettleResult {
                outcome: LeaseOutcome::NotFound,
                estimated_cost: 0,
                actual_cost,
                delta: 0,
            });
        }

        let (estimated_cost, limit) = unpack_reserve_detail_a(da);
        let (period_ms, burst) = unpack_reserve_detail_b(db);

        if st == LEASE_STATE_FINALIZED {
            return ReserveFinalize::Early(SettleResult {
                outcome: LeaseOutcome::AlreadyFinalized,
                estimated_cost,
                actual_cost,
                delta: 0,
            });
        }

        let exp = lease_expire_at_ms(m1);
        let finalized = pack_lease_meta(LEASE_STATE_FINALIZED, kind, gen_ver, exp);
        if is_expired(current_ms, exp) {
            let _ = slot
                .meta
                .compare_exchange(m1, finalized, Ordering::AcqRel, Ordering::Acquire);
            return ReserveFinalize::Early(SettleResult {
                outcome: LeaseOutcome::Expired,
                estimated_cost,
                actual_cost,
                delta: 0,
            });
        }

        if slot
            .meta
            .compare_exchange(m1, finalized, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return ReserveFinalize::Finalized {
                kind,
                estimated_cost,
                limit,
                period_ms,
                burst,
            };
        }
        backoff(&mut spins);
    }
}

/// Atomically settles a reservation identified by `lease_id`, refunding `(estimated - actual)`
/// or debiting overage `(actual - estimated)` exactly once (idempotent on retries).
pub(crate) fn settle(
    slab: &Slab,
    lease_slab: &LeaseSlab,
    key_hash: u64,
    lease_id: u64,
    actual_cost: u32,
    now_ns: u64,
) -> SettleResult {
    let current_ms = now_ns / 1_000_000;
    let Some((gen_ver, shard_id, slot_idx)) = decode_lease_id(lease_id) else {
        return SettleResult {
            outcome: LeaseOutcome::NotFound,
            estimated_cost: 0,
            actual_cost,
            delta: 0,
        };
    };
    let Some(slot) = lease_slab
        .shards
        .get(shard_id)
        .and_then(|s| s.slots.get(slot_idx))
    else {
        return SettleResult {
            outcome: LeaseOutcome::NotFound,
            estimated_cost: 0,
            actual_cost,
            delta: 0,
        };
    };

    let (kind, estimated_cost, limit, period_ms, burst) =
        match try_finalize_reserve_slot(slot, key_hash, gen_ver, actual_cost, current_ms) {
            ReserveFinalize::Finalized {
                kind,
                estimated_cost,
                limit,
                period_ms,
                burst,
            } => (kind, estimated_cost, limit, period_ms, burst),
            ReserveFinalize::Early(res) => return res,
        };

    let delta = i64::from(actual_cost) - i64::from(estimated_cost);
    if actual_cost < estimated_cost {
        let refund_amount = estimated_cost - actual_cost;
        if kind == LEASE_KIND_RESERVE_GCRA {
            if let Ok(params) = GcraParams::new(limit, period_ms, burst, refund_amount) {
                let _ = gcra::refund(slab, key_hash, params, now_ns);
            }
        } else if let Ok(params) = SlidingWindowParams::new(limit, period_ms, refund_amount) {
            let _ = sliding_window::refund(slab, key_hash, params, current_ms);
        }
    } else if actual_cost > estimated_cost {
        let overage = actual_cost - estimated_cost;
        if kind == LEASE_KIND_RESERVE_GCRA {
            if let Ok(params) = GcraParams::new(limit, period_ms, burst, overage) {
                let _ = gcra::consume_unconditional(slab, key_hash, params, now_ns);
            }
        } else if let Ok(params) = SlidingWindowParams::new(limit, period_ms, overage) {
            let _ = sliding_window::consume_unconditional(slab, key_hash, params, current_ms);
        }
    }

    SettleResult {
        outcome: LeaseOutcome::Applied,
        estimated_cost,
        actual_cost,
        delta,
    }
}

// =============================================================================
// In-Flight Concurrency Semaphores (ACQUIRE / RELEASE + Automatic Reclamation)
// =============================================================================

enum SemAcquireAttempt {
    Acquired {
        slot_gen: u8,
        in_flight: u32,
        remaining: u32,
    },
    DeniedFast {
        in_flight: u32,
        retry_after_ms: u32,
    },
    NeedsReclaim {
        slot_gen: u8,
        seq_before: u16,
        in_flight: u32,
    },
}

/// Atomically acquires one in-flight concurrency permit for `key_hash` up to `max_concurrency`.
///
/// Automatically reclaims leaked leases from crashed workers once `lease_ttl_ms` elapses.
pub(crate) fn acquire_semaphore(
    slab: &Slab,
    lease_slab: &LeaseSlab,
    key_hash: u64,
    max_concurrency: u32,
    lease_ttl_ms: u32,
    now_ms: u64,
) -> Result<SemaphoreDecision, EngineError> {
    if max_concurrency == 0 {
        return Err(EngineError::InvalidParams("max_concurrency must be > 0"));
    }
    if lease_ttl_ms == 0 {
        return Err(EngineError::InvalidParams("lease_ttl_ms must be > 0"));
    }

    let expire_at_ms = now_ms.wrapping_add(u64::from(lease_ttl_ms));
    let shard_id = slab.shard_index(key_hash);

    for _round in 0..MAX_RECLAIM_ROUNDS {
        let attempt =
            try_increment_semaphore(slab, key_hash, max_concurrency, expire_at_ms, now_ms)?;

        match attempt {
            SemAcquireAttempt::Acquired {
                slot_gen,
                in_flight,
                remaining,
            } => {
                let spec = LeaseClaimSpec {
                    key_hash,
                    kind: LEASE_KIND_SEMAPHORE,
                    expire_at_ms,
                    detail_a: pack_sem_detail_a(slot_gen, max_concurrency),
                    detail_b: 0,
                };
                match lease_slab.claim(shard_id, spec, now_ms) {
                    Ok((lease_id, expired_sem)) => {
                        if let Some((old_kh, old_slot_gen)) = expired_sem {
                            decrement_semaphore_count(slab, old_kh, old_slot_gen, 1, now_ms);
                        }
                        return Ok(SemaphoreDecision {
                            allowed: true,
                            lease_id,
                            remaining,
                            retry_after_ms: 0,
                            in_flight,
                        });
                    }
                    Err(err) => {
                        // Roll back our +1 increment on LeaseTableFull.
                        decrement_semaphore_count(slab, key_hash, slot_gen, 1, now_ms);
                        return Err(err);
                    }
                }
            }
            SemAcquireAttempt::DeniedFast {
                in_flight,
                retry_after_ms,
            } => {
                return Ok(SemaphoreDecision {
                    allowed: false,
                    lease_id: 0,
                    remaining: 0,
                    retry_after_ms,
                    in_flight,
                });
            }
            SemAcquireAttempt::NeedsReclaim {
                slot_gen,
                seq_before,
                in_flight,
            } => {
                let (reclaimed, next_min_exp) = reclaim_expired_semaphores_for_key(
                    lease_slab, shard_id, key_hash, slot_gen, now_ms,
                );
                if reclaimed > 0 {
                    decrement_semaphore_count(slab, key_hash, slot_gen, reclaimed, now_ms);
                    continue;
                }
                if let Some(min_exp) = next_min_exp {
                    advance_min_expire_hint(slab, key_hash, slot_gen, seq_before, min_exp, now_ms);
                    let wait = diff_u48(min_exp, now_ms).max(1) as u64;
                    let retry_after_ms = u32::try_from(wait).unwrap_or(u32::MAX);
                    return Ok(SemaphoreDecision {
                        allowed: false,
                        lease_id: 0,
                        remaining: 0,
                        retry_after_ms,
                        in_flight,
                    });
                }
                // Reclaimed 0 and saw no unexpired leases (concurrent release or in-progress claim):
                // retry once if rounds remain, else deny conservatively with 1ms retry.
            }
        }
    }

    Ok(SemaphoreDecision {
        allowed: false,
        lease_id: 0,
        remaining: 0,
        retry_after_ms: 1,
        in_flight: max_concurrency,
    })
}

fn try_increment_semaphore(
    slab: &Slab,
    key_hash: u64,
    max_concurrency: u32,
    expire_at_ms: u64,
    now_ms: u64,
) -> Result<SemAcquireAttempt, EngineError> {
    slab.probe_or_claim(
        key_hash,
        ALGO_SEMAPHORE,
        now_ms,
        |slot, expected_gen, observed_meta| {
            let mut cur = slot.state.load_pair(Ordering::Acquire);
            loop {
                let (state_a, state_b) = cur;
                if state_a_gen(state_a) != expected_gen {
                    return HitOutcome::Retry;
                }
                let active = sem_active_count(state_a);
                let (seq, min_exp) = sem_state_b_parts(state_b);

                if active >= max_concurrency {
                    if !is_expired(now_ms, min_exp) {
                        let wait = diff_u48(min_exp, now_ms).max(1) as u64;
                        return HitOutcome::Done(SemAcquireAttempt::DeniedFast {
                            in_flight: active,
                            retry_after_ms: u32::try_from(wait).unwrap_or(u32::MAX),
                        });
                    }
                    return HitOutcome::Done(SemAcquireAttempt::NeedsReclaim {
                        slot_gen: expected_gen,
                        seq_before: seq,
                        in_flight: active,
                    });
                }

                let new_active = active + 1;
                let new_seq = seq.wrapping_add(1);
                let new_min_exp = if active == 0 || diff_u48(expire_at_ms, min_exp) < 0 {
                    expire_at_ms
                } else {
                    min_exp
                };
                let next = (
                    pack_sem_state_a(expected_gen, new_active),
                    pack_sem_state_b(new_seq, new_min_exp),
                );
                match slot.state.compare_exchange_weak_pair(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        Slab::refresh_expiry(slot, observed_meta, expire_at_ms);
                        return HitOutcome::Done(SemAcquireAttempt::Acquired {
                            slot_gen: expected_gen,
                            in_flight: new_active,
                            remaining: max_concurrency - new_active,
                        });
                    }
                    Err(actual) => cur = actual,
                }
            }
        },
        |new_gen| {
            let state_a = pack_sem_state_a(new_gen, 1);
            let state_b = pack_sem_state_b(1, expire_at_ms);
            (
                state_a,
                state_b,
                expire_at_ms,
                SemAcquireAttempt::Acquired {
                    slot_gen: new_gen,
                    in_flight: 1,
                    remaining: max_concurrency - 1,
                },
            )
        },
    )
}

/// Scans `shard_id` in `lease_slab` for expired `SEMAPHORE` leases belonging to
/// `(key_hash, key_slot_gen)` and transitions each via CAS (`ACTIVE -> FINALIZED`).
///
/// Returns `(reclaimed_count, earliest_unexpired_expire_at_ms)`.
fn reclaim_expired_semaphores_for_key(
    lease_slab: &LeaseSlab,
    shard_id: usize,
    key_hash: u64,
    key_slot_gen: u8,
    now_ms: u64,
) -> (u32, Option<u64>) {
    let shard = &lease_slab.shards[shard_id];
    let mut reclaimed = 0u32;
    let mut next_min_exp: Option<u64> = None;

    for slot in &shard.slots {
        let m1 = slot.meta.load(Ordering::Acquire);
        if lease_state(m1) != LEASE_STATE_ACTIVE || lease_kind(m1) != LEASE_KIND_SEMAPHORE {
            continue;
        }
        let kh = slot.key_hash.load(Ordering::Acquire);
        if kh != key_hash {
            continue;
        }
        let (slot_gen, _) = unpack_sem_detail_a(slot.detail_a.load(Ordering::Acquire));
        let m2 = slot.meta.load(Ordering::Acquire);
        if m1 != m2 || slot_gen != key_slot_gen {
            continue;
        }

        let exp = lease_expire_at_ms(m1);
        if is_expired(now_ms, exp) {
            let finalized = pack_lease_meta(
                LEASE_STATE_FINALIZED,
                LEASE_KIND_SEMAPHORE,
                lease_gen(m1),
                exp,
            );
            if slot
                .meta
                .compare_exchange(m1, finalized, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                reclaimed = reclaimed.saturating_add(1);
                shard.active_reclaims.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            next_min_exp = Some(match next_min_exp {
                None => exp,
                Some(cur_min) if diff_u48(exp, cur_min) < 0 => exp,
                Some(cur_min) => cur_min,
            });
        }
    }

    (reclaimed, next_min_exp)
}

/// Advances `min_expire_at_ms` on `key_hash`'s semaphore slot ONLY if `acquire_seq == seq_before`,
/// preserving the invariant `min_expire_at_ms <= min(active leases)`.
fn advance_min_expire_hint(
    slab: &Slab,
    key_hash: u64,
    target_slot_gen: u8,
    seq_before: u16,
    new_min_exp: u64,
    now_ms: u64,
) {
    let _ = slab.probe_readonly(key_hash, ALGO_SEMAPHORE, now_ms, |slot, expected_gen, _| {
        if expected_gen != target_slot_gen {
            return HitOutcome::Done(());
        }
        let cur = slot.state.load_pair(Ordering::Acquire);
        let (state_a, state_b) = cur;
        if state_a_gen(state_a) != target_slot_gen {
            return HitOutcome::Done(());
        }
        let (seq, cur_min_exp) = sem_state_b_parts(state_b);
        if seq != seq_before || diff_u48(new_min_exp, cur_min_exp) <= 0 {
            return HitOutcome::Done(());
        }
        let next = (state_a, pack_sem_state_b(seq, new_min_exp));
        let _ =
            slot.state
                .compare_exchange_weak_pair(cur, next, Ordering::AcqRel, Ordering::Acquire);
        HitOutcome::Done(())
    });
}

/// Atomically decrements `key_hash`'s semaphore `active_count` by `delta` iff its slot generation
/// still matches `target_slot_gen`.
fn decrement_semaphore_count(
    slab: &Slab,
    key_hash: u64,
    target_slot_gen: u8,
    delta: u32,
    now_ms: u64,
) {
    if delta == 0 {
        return;
    }
    let _ = slab.probe_readonly(key_hash, ALGO_SEMAPHORE, now_ms, |slot, expected_gen, _| {
        if expected_gen != target_slot_gen {
            return HitOutcome::Done(());
        }
        let mut cur = slot.state.load_pair(Ordering::Acquire);
        loop {
            let (state_a, state_b) = cur;
            if state_a_gen(state_a) != target_slot_gen {
                return HitOutcome::Done(());
            }
            let active = sem_active_count(state_a);
            let new_active = active.saturating_sub(delta);
            let next = (pack_sem_state_a(target_slot_gen, new_active), state_b);
            match slot.state.compare_exchange_weak_pair(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return HitOutcome::Done(()),
                Err(actual) => cur = actual,
            }
        }
    });
}

/// Releases an in-flight concurrency permit identified by `lease_id` (idempotent on retries).
pub(crate) fn release_semaphore(
    slab: &Slab,
    lease_slab: &LeaseSlab,
    key_hash: u64,
    lease_id: u64,
    now_ms: u64,
) -> ReleaseResult {
    let Some((gen_ver, shard_id, slot_idx)) = decode_lease_id(lease_id) else {
        return ReleaseResult {
            outcome: LeaseOutcome::NotFound,
        };
    };
    let Some(shard) = lease_slab.shards.get(shard_id) else {
        return ReleaseResult {
            outcome: LeaseOutcome::NotFound,
        };
    };
    let Some(slot) = shard.slots.get(slot_idx) else {
        return ReleaseResult {
            outcome: LeaseOutcome::NotFound,
        };
    };

    let mut spins = 0u32;
    let key_slot_gen = loop {
        let m1 = slot.meta.load(Ordering::Acquire);
        let st = lease_state(m1);
        if st == LEASE_STATE_CLAIMING {
            backoff(&mut spins);
            continue;
        }
        if st == LEASE_STATE_EMPTY {
            return ReleaseResult {
                outcome: LeaseOutcome::NotFound,
            };
        }
        if lease_gen(m1) != gen_ver {
            return ReleaseResult {
                outcome: LeaseOutcome::Expired,
            };
        }

        let kh = slot.key_hash.load(Ordering::Acquire);
        let da = slot.detail_a.load(Ordering::Acquire);
        let m2 = slot.meta.load(Ordering::Acquire);
        if m1 != m2 {
            backoff(&mut spins);
            continue;
        }

        let kind = lease_kind(m1);
        if kh != key_hash || kind != LEASE_KIND_SEMAPHORE {
            return ReleaseResult {
                outcome: LeaseOutcome::NotFound,
            };
        }

        if st == LEASE_STATE_FINALIZED {
            return ReleaseResult {
                outcome: LeaseOutcome::AlreadyFinalized,
            };
        }

        let exp = lease_expire_at_ms(m1);
        let finalized = pack_lease_meta(LEASE_STATE_FINALIZED, LEASE_KIND_SEMAPHORE, gen_ver, exp);
        if slot
            .meta
            .compare_exchange(m1, finalized, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let (slot_gen, _) = unpack_sem_detail_a(da);
            break slot_gen;
        }
        backoff(&mut spins);
    };

    // We won the exclusive `ACTIVE -> FINALIZED` CAS, so we are the sole thread decrementing.
    decrement_semaphore_count(slab, key_hash, key_slot_gen, 1, now_ms);
    ReleaseResult {
        outcome: LeaseOutcome::Applied,
    }
}

#[inline]
fn backoff(spins: &mut u32) {
    *spins = spins.wrapping_add(1);
    if *spins <= 8 {
        spin_loop();
    } else {
        yield_now();
    }
}
