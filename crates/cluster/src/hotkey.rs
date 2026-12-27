//! Zero-allocation Heavy-Hitter Count-Min Sketch and Lock-Free Local Token Lease Cache
//! for Adaptive Hot-Key Scaling (ADR-0010).
//!
//! When a non-owner node detects a hot key crossing `threshold_count` per `sketch_window_ms`,
//! it acquires a short-lived relative-TTL token lease from the Maglev owner and serves
//! subsequent requests locally via lock-free atomic CAS in nanoseconds (p99 << 1 ms even
//! under 50 ms inter-node RTT), with background prefetch renewal and strictly bounded overshoot.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

const SKETCH_ROWS: usize = 4;
const SKETCH_COLS: usize = 1024; // 4 * 1024 * 4B = 16 KiB fixed pre-allocated
const SKETCH_MASK: usize = SKETCH_COLS - 1;

const SKETCH_SEEDS: [u64; SKETCH_ROWS] = [
    0x9E37_79B9_7F4A_7C15,
    0xBF58_476D_1CE4_E5B9,
    0x94D0_49BB_1331_11EB,
    0xD6E8_FEB8_6659_FD93,
];

/// Fixed-size, lock-free Count-Min Sketch with periodic halving decay (zero hot-path allocs).
#[derive(Debug)]
pub struct HeavyHitterSketch {
    counters: Box<[[AtomicU32; SKETCH_COLS]; SKETCH_ROWS]>,
    last_decay_ms: AtomicU64,
    window_ms: u64,
    threshold: u32,
}

impl HeavyHitterSketch {
    /// Pre-allocates the fixed 16 KiB Count-Min Sketch upfront.
    pub fn new(threshold: u32, window_ms: u64) -> Self {
        let counters = Box::new(core::array::from_fn(|_| {
            core::array::from_fn(|_| AtomicU32::new(0))
        }));
        Self {
            counters,
            last_decay_ms: AtomicU64::new(0),
            window_ms: window_ms.max(50),
            threshold: threshold.max(1),
        }
    }

    /// Records `weight` hits for `key_hash` at `now_ms`, returning `(estimated_count, is_hot)`.
    #[inline]
    pub fn record(&self, key_hash: u64, weight: u32, now_ms: u64) -> (u32, bool) {
        self.maybe_decay(now_ms);
        let mut min_est = u32::MAX;
        let add = weight.max(1);
        for (row, &seed) in SKETCH_SEEDS.iter().enumerate() {
            let mixed = key_hash.wrapping_mul(seed) ^ (key_hash >> 23);
            let col = (mixed as usize) & SKETCH_MASK;
            let prev = self.counters[row][col].fetch_add(add, Ordering::Relaxed);
            let est = prev.saturating_add(add);
            if est < min_est {
                min_est = est;
            }
        }
        (min_est, min_est >= self.threshold)
    }

    #[inline]
    fn maybe_decay(&self, now_ms: u64) {
        let prev = self.last_decay_ms.load(Ordering::Relaxed);
        if prev == 0 {
            let _ = self.last_decay_ms.compare_exchange(
                0,
                now_ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            return;
        }
        if now_ms.saturating_sub(prev) < self.window_ms {
            return;
        }
        if self
            .last_decay_ms
            .compare_exchange(prev, now_ms, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            for row in &*self.counters {
                for cell in row {
                    let cur = cell.load(Ordering::Relaxed);
                    if cur > 0 {
                        cell.store(cur >> 1, Ordering::Relaxed);
                    }
                }
            }
        }
    }
}

// =============================================================================
// Fixed-Size Lock-Free Local Token Lease Cache (4-Way Associative, Zero Allocs)
// =============================================================================

const LEASE_CACHE_BUCKETS: usize = 1024;
const LEASE_CACHE_WAYS: usize = 4; // 4096 pre-allocated hot-key lease slots (~128 KiB)

/// Packed `state` field layout:
/// - Bits `32..64` (32 bits): `tokens_remaining: u32`
/// - Bit `31` (1 bit): `prefetch_inflight`
/// - Bits `16..31` (15 bits): `last_granted` (capped at 32767)
/// - Bits `0..16` (16 bits): `gen` (odd = claiming, even = published)
#[inline]
const fn pack_cache_state(tokens: u32, prefetch: bool, last_granted: u16, gen_ver: u16) -> u64 {
    ((tokens as u64) << 32)
        | (if prefetch { 1u64 << 31 } else { 0 })
        | (((last_granted & 0x7FFF) as u64) << 16)
        | (gen_ver as u64)
}

#[inline]
const fn cache_tokens(state: u64) -> u32 {
    (state >> 32) as u32
}

#[inline]
const fn cache_prefetch(state: u64) -> bool {
    ((state >> 31) & 1) != 0
}

#[inline]
const fn cache_last_granted(state: u64) -> u16 {
    ((state >> 16) & 0x7FFF) as u16
}

#[inline]
const fn cache_gen(state: u64) -> u16 {
    state as u16
}

#[repr(C, align(32))]
struct LeaseCacheSlot {
    key_hash: AtomicU64,
    state: AtomicU64,
    expire_at_ms: AtomicU64,
    reset_ms: AtomicU64,
}

impl LeaseCacheSlot {
    const fn empty() -> Self {
        Self {
            key_hash: AtomicU64::new(0),
            state: AtomicU64::new(0),
            expire_at_ms: AtomicU64::new(0),
            reset_ms: AtomicU64::new(0),
        }
    }
}

/// Outcome of attempting to serve a hot-key check locally from the token lease cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseConsumeOutcome {
    /// Served locally in nanoseconds without contacting the remote Maglev owner.
    Hit {
        remaining: u32,
        reset_ms: u32,
        /// `true` when remaining leased tokens fell below the low-watermark (25%) and this
        /// caller won the single-flight prefetch trigger.
        needs_prefetch: bool,
    },
    /// No active/sufficient local lease; caller should fetch a lease or forward 1-hop.
    Miss,
}

/// Fixed-size, 4-way set-associative lock-free local token lease cache (zero hot-path allocs).
pub struct TokenLeaseCache {
    buckets: Box<[[LeaseCacheSlot; LEASE_CACHE_WAYS]; LEASE_CACHE_BUCKETS]>,
}

impl std::fmt::Debug for TokenLeaseCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenLeaseCache")
            .field("capacity", &(LEASE_CACHE_BUCKETS * LEASE_CACHE_WAYS))
            .finish()
    }
}

impl Default for TokenLeaseCache {
    fn default() -> Self {
        Self::new()
    }
}

impl TokenLeaseCache {
    /// Pre-allocates the fixed 4096-slot token lease cache upfront.
    pub fn new() -> Self {
        let mut vec = Vec::with_capacity(LEASE_CACHE_BUCKETS);
        for _ in 0..LEASE_CACHE_BUCKETS {
            vec.push([
                LeaseCacheSlot::empty(),
                LeaseCacheSlot::empty(),
                LeaseCacheSlot::empty(),
                LeaseCacheSlot::empty(),
            ]);
        }
        let boxed: Box<[[LeaseCacheSlot; LEASE_CACHE_WAYS]; LEASE_CACHE_BUCKETS]> = vec
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!());
        Self { buckets: boxed }
    }

    #[inline]
    fn bucket_index(key_hash: u64) -> usize {
        ((key_hash ^ (key_hash >> 32)) as usize) & (LEASE_CACHE_BUCKETS - 1)
    }

    /// Lock-free hot-path attempt to deduct `cost` tokens from an active local lease.
    #[inline]
    pub fn try_consume(&self, key_hash: u64, cost: u32, now_ms: u64) -> LeaseConsumeOutcome {
        if key_hash == 0 {
            return LeaseConsumeOutcome::Miss;
        }
        let bucket = &self.buckets[Self::bucket_index(key_hash)];
        for slot in bucket {
            let s1 = slot.state.load(Ordering::Acquire);
            if (cache_gen(s1) & 1) != 0 {
                continue;
            }
            if slot.key_hash.load(Ordering::Acquire) != key_hash {
                continue;
            }
            let exp = slot.expire_at_ms.load(Ordering::Acquire);
            if now_ms > exp {
                continue;
            }
            let reset_ms = slot.reset_ms.load(Ordering::Relaxed) as u32;
            let mut cur = s1;
            loop {
                if cache_gen(cur) != cache_gen(s1) || (cache_gen(cur) & 1) != 0 {
                    break;
                }
                let tokens = cache_tokens(cur);
                if tokens < cost {
                    return LeaseConsumeOutcome::Miss;
                }
                let new_tokens = tokens - cost;
                let last_g = cache_last_granted(cur);
                let already_prefetch = cache_prefetch(cur);
                let low_watermark = u32::from(last_g / 4).max(1);
                let trigger_prefetch = !already_prefetch && new_tokens <= low_watermark;
                let next = pack_cache_state(
                    new_tokens,
                    already_prefetch || trigger_prefetch,
                    last_g,
                    cache_gen(cur),
                );
                match slot.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return LeaseConsumeOutcome::Hit {
                            remaining: new_tokens,
                            reset_ms,
                            needs_prefetch: trigger_prefetch,
                        };
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        LeaseConsumeOutcome::Miss
    }

    /// Installs or tops up `granted_tokens` valid until `expire_at_ms` for `key_hash`.
    pub fn install_grant(
        &self,
        key_hash: u64,
        granted_tokens: u32,
        expire_at_ms: u64,
        reset_ms: u32,
        now_ms: u64,
    ) {
        if key_hash == 0 || granted_tokens == 0 {
            return;
        }
        let bucket = &self.buckets[Self::bucket_index(key_hash)];
        let granted_u16 = u16::try_from(granted_tokens.min(0x7FFF)).unwrap_or(0x7FFF);

        // 1. Try updating an existing matching slot in-place.
        for slot in bucket {
            let s1 = slot.state.load(Ordering::Acquire);
            if (cache_gen(s1) & 1) != 0 {
                continue;
            }
            if slot.key_hash.load(Ordering::Acquire) != key_hash {
                continue;
            }
            let mut cur = s1;
            loop {
                if cache_gen(cur) != cache_gen(s1) || (cache_gen(cur) & 1) != 0 {
                    break;
                }
                let cur_exp = slot.expire_at_ms.load(Ordering::Acquire);
                let base_tokens = if now_ms > cur_exp {
                    0
                } else {
                    cache_tokens(cur)
                };
                let new_tokens = base_tokens.saturating_add(granted_tokens);
                slot.expire_at_ms.store(expire_at_ms, Ordering::Release);
                slot.reset_ms.store(u64::from(reset_ms), Ordering::Relaxed);
                let next = pack_cache_state(new_tokens, false, granted_u16, cache_gen(cur));
                match slot.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return,
                    Err(actual) => cur = actual,
                }
            }
        }

        // 2. Claim an empty, expired, or earliest-expiring slot in the 4-way bucket.
        let mut best_idx = 0usize;
        let mut best_kind = 0u8; // 3 = empty, 2 = expired, 1 = active
        let mut best_exp = u64::MAX;
        let mut best_state = 0u64;

        for (i, slot) in bucket.iter().enumerate() {
            let st = slot.state.load(Ordering::Acquire);
            if (cache_gen(st) & 1) != 0 {
                continue;
            }
            let kh = slot.key_hash.load(Ordering::Acquire);
            let exp = slot.expire_at_ms.load(Ordering::Acquire);
            if kh == 0 {
                best_idx = i;
                best_kind = 3;
                best_state = st;
                break;
            }
            if now_ms > exp && best_kind < 2 {
                best_idx = i;
                best_kind = 2;
                best_state = st;
            } else if best_kind <= 1 && exp < best_exp {
                best_idx = i;
                best_kind = 1;
                best_exp = exp;
                best_state = st;
            }
        }

        if best_kind == 0 {
            return;
        }
        let slot = &bucket[best_idx];
        let old_gen = cache_gen(best_state);
        let claiming = pack_cache_state(0, false, 0, old_gen.wrapping_add(1));
        if slot
            .state
            .compare_exchange(best_state, claiming, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            slot.key_hash.store(key_hash, Ordering::Relaxed);
            slot.expire_at_ms.store(expire_at_ms, Ordering::Relaxed);
            slot.reset_ms.store(u64::from(reset_ms), Ordering::Relaxed);
            slot.state.store(
                pack_cache_state(granted_tokens, false, granted_u16, old_gen.wrapping_add(2)),
                Ordering::Release,
            );
        }
    }

    /// Clears the `prefetch_inflight` bit on `key_hash` after an async refill completes or fails.
    pub fn clear_prefetch(&self, key_hash: u64) {
        let bucket = &self.buckets[Self::bucket_index(key_hash)];
        for slot in bucket {
            let s1 = slot.state.load(Ordering::Acquire);
            if (cache_gen(s1) & 1) != 0 || slot.key_hash.load(Ordering::Acquire) != key_hash {
                continue;
            }
            let mut cur = s1;
            while cache_gen(cur) == cache_gen(s1) && cache_prefetch(cur) {
                let next = pack_cache_state(
                    cache_tokens(cur),
                    false,
                    cache_last_granted(cur),
                    cache_gen(cur),
                );
                match slot.state.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    /// Computes adaptive desired lease size given observed rate, limit, live peer count, and cap.
    #[inline]
    pub fn adaptive_lease_size(
        est_count: u32,
        limit: u32,
        live_peers: usize,
        lease_ttl_ms: u32,
        sketch_window_ms: u64,
        max_lease_tokens: u32,
    ) -> u32 {
        let peers = u32::try_from(live_peers.max(1)).unwrap_or(u32::MAX);
        // Estimate tokens needed over one lease_ttl_ms from recent local rate.
        let rate_scaled =
            (u64::from(est_count) * u64::from(lease_ttl_ms)).div_ceil(sketch_window_ms.max(1));
        let desired = u32::try_from(rate_scaled).unwrap_or(max_lease_tokens);
        // Bound lease size by both explicit operator margin and fair cluster share of limit.
        let fair_cap = (limit / peers.saturating_mul(2)).max(1);
        desired.min(max_lease_tokens).min(fair_cap).max(1)
    }
}
