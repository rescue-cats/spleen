//! 32-byte cache-aligned `Slot`, 4-way 128-byte `Bucket`, bit-packing, and modular rollover math
//! (ADR-0002, ADR-0003, ADR-0004).

use crate::sync::{AtomicU64, StatePair};

/// Number of slots per set-associative bucket (4 × 32B = 128B = 2 `x86_64` cache lines).
pub(crate) const BUCKET_WAYS: usize = 4;

/// Algorithm tag stored in `meta` bits `56..64`.
pub(crate) const ALGO_EMPTY: u8 = 0;
pub(crate) const ALGO_GCRA: u8 = 1;
pub(crate) const ALGO_SLIDING_WINDOW: u8 = 2;
pub(crate) const ALGO_SEMAPHORE: u8 = 3;

/// Bit mask for 48-bit millisecond expiration timestamps inside `meta`.
pub(crate) const EXP_MASK: u64 = (1u64 << 48) - 1;
const EXP_HALF: u64 = 1u64 << 47;

/// Bit mask for 56-bit values (GCRA nanosecond TAT or Sliding-Window ID) inside `state_a`.
pub(crate) const VAL56_MASK: u64 = (1u64 << 56) - 1;
const VAL56_HALF: u64 = 1u64 << 55;

/// Fixed 32-byte slot (`#[repr(C, align(32))]`).
///
/// Field ordering guarantees that `state` (`state_a` + `state_b`) starts at byte offset 16,
/// satisfying `x86_64` `cmpxchg16b` 16-byte alignment without padding overhead.
#[cfg_attr(not(loom), repr(C, align(32)))]
pub(crate) struct Slot {
    /// Truncated 64-bit XXH3 hash (`0` reserved for empty slot). Offset `0..8`.
    pub(crate) key_hash: AtomicU64,
    /// Packed `[algo: 8][gen: 8][expire_at_ms: 48]`. Offset `8..16`.
    pub(crate) meta: AtomicU64,
    /// 16-byte-aligned `(state_a, state_b)` payload. Offset `16..32`.
    pub(crate) state: StatePair,
}

impl Slot {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            key_hash: AtomicU64::new(0),
            meta: AtomicU64::new(0),
            state: StatePair::new(0, 0),
        }
    }
}

/// 4-way set-associative bucket spanning exactly 2 `x86_64` cache lines (128 bytes).
#[cfg_attr(not(loom), repr(C, align(64)))]
pub(crate) struct Bucket {
    pub(crate) slots: [Slot; BUCKET_WAYS],
}

impl Bucket {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self {
            slots: [Slot::empty(), Slot::empty(), Slot::empty(), Slot::empty()],
        }
    }
}

// Compile-time layout guarantees (ADR-0002).
#[cfg(not(loom))]
const _: () = {
    assert!(core::mem::size_of::<Slot>() == 32);
    assert!(core::mem::align_of::<Slot>() == 32);
    assert!(core::mem::offset_of!(Slot, key_hash) == 0);
    assert!(core::mem::offset_of!(Slot, meta) == 8);
    assert!(core::mem::offset_of!(Slot, state) == 16);
    assert!(core::mem::size_of::<Bucket>() == 128);
    assert!(core::mem::align_of::<Bucket>() == 64);
};

#[inline]
pub(crate) const fn pack_meta(algo: u8, gen_ver: u8, expire_at_ms: u64) -> u64 {
    ((algo as u64) << 56) | ((gen_ver as u64) << 48) | (expire_at_ms & EXP_MASK)
}

#[inline]
pub(crate) const fn meta_algo(meta: u64) -> u8 {
    (meta >> 56) as u8
}

#[inline]
pub(crate) const fn meta_gen(meta: u64) -> u8 {
    ((meta >> 48) & 0xFF) as u8
}

#[inline]
pub(crate) const fn meta_expire_at_ms(meta: u64) -> u64 {
    meta & EXP_MASK
}

#[inline]
pub(crate) const fn is_claiming(meta: u64) -> bool {
    (meta_gen(meta) & 1) != 0
}

#[inline]
pub(crate) const fn pack_state_a(gen_ver: u8, val56: u64) -> u64 {
    ((gen_ver as u64) << 56) | (val56 & VAL56_MASK)
}

#[inline]
pub(crate) const fn state_a_gen(state_a: u64) -> u8 {
    (state_a >> 56) as u8
}

#[inline]
pub(crate) const fn state_a_val56(state_a: u64) -> u64 {
    state_a & VAL56_MASK
}

#[inline]
pub(crate) const fn pack_state_b(curr_count: u32, prev_count: u32) -> u64 {
    ((curr_count as u64) << 32) | (prev_count as u64)
}

#[inline]
pub(crate) const fn state_b_counts(state_b: u64) -> (u32, u32) {
    ((state_b >> 32) as u32, state_b as u32)
}

/// Packs semaphore `state_a`: `[gen: 8][unused: 24][active_count: 32]`.
#[inline]
pub(crate) const fn pack_sem_state_a(gen_ver: u8, active_count: u32) -> u64 {
    ((gen_ver as u64) << 56) | (active_count as u64)
}

/// Extracts `active_count` from semaphore `state_a`.
#[inline]
pub(crate) const fn sem_active_count(state_a: u64) -> u32 {
    state_a as u32
}

/// Packs semaphore `state_b`: `[acquire_seq: 16][min_expire_at_ms: 48]`.
#[inline]
pub(crate) const fn pack_sem_state_b(acquire_seq: u16, min_expire_at_ms: u64) -> u64 {
    ((acquire_seq as u64) << 48) | (min_expire_at_ms & EXP_MASK)
}

/// Extracts `(acquire_seq, min_expire_at_ms)` from semaphore `state_b`.
#[inline]
pub(crate) const fn sem_state_b_parts(state_b: u64) -> (u16, u64) {
    ((state_b >> 48) as u16, state_b & EXP_MASK)
}

/// Signed modular difference `(a - b) mod 2^48` in `[-2^47, 2^47 - 1]`.
#[inline]
pub(crate) const fn diff_u48(a: u64, b: u64) -> i64 {
    let raw = a.wrapping_sub(b) & EXP_MASK;
    if raw >= EXP_HALF {
        (raw as i64) - ((EXP_MASK + 1) as i64)
    } else {
        raw as i64
    }
}

/// Signed modular difference `(a - b) mod 2^56` in `[-2^55, 2^55 - 1]`.
#[inline]
pub(crate) const fn diff_u56(a: u64, b: u64) -> i64 {
    let raw = a.wrapping_sub(b) & VAL56_MASK;
    if raw >= VAL56_HALF {
        (raw as i64) - ((VAL56_MASK + 1) as i64)
    } else {
        raw as i64
    }
}

/// Returns `true` when `now_ms` is strictly past `expire_at_ms` under 48-bit modular time.
#[inline]
pub(crate) const fn is_expired(now_ms: u64, expire_at_ms: u64) -> bool {
    diff_u48(now_ms, expire_at_ms) > 0
}
