//! Concurrency and atomic primitives bridging production hardware atomics and `loom`.
//!
//! This is the sole module in `spleen-engine` permitted to use `unsafe` code,
//! strictly limited to presenting the low 64 bits of a 16-byte-aligned `StatePair`
//! as `&AtomicU64` on little-endian targets so GCRA executes a single 64-bit `mov` /
//! `lock cmpxchg` while Sliding Window executes a single 128-bit `lock cmpxchg16b`.

#[cfg(not(loom))]
pub(crate) use std::hint::spin_loop;
#[cfg(not(loom))]
pub(crate) use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(loom))]
pub(crate) use std::thread::yield_now;

#[cfg(loom)]
pub(crate) use loom::hint::spin_loop;
#[cfg(loom)]
pub(crate) use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(loom)]
pub(crate) use loom::thread::yield_now;

/// 16-byte-aligned atomic state pair backing `(state_a, state_b)` inside a 32-byte `Slot`.
///
/// Layout (little-endian):
/// - Low 64 bits (`state_a`, byte offset `0..8`): `[gen: 8][tat_ns or window_id: 56]`
/// - High 64 bits (`state_b`, byte offset `8..16`): `[curr_count: 32][prev_count: 32]`
#[cfg(not(loom))]
#[repr(C, align(16))]
pub(crate) struct StatePair {
    inner: portable_atomic::AtomicU128,
}

#[cfg(not(loom))]
impl StatePair {
    #[inline]
    pub(crate) const fn new(state_a: u64, state_b: u64) -> Self {
        Self {
            inner: portable_atomic::AtomicU128::new(pack_u128(state_a, state_b)),
        }
    }

    #[inline]
    pub(crate) const fn is_lock_free() -> bool {
        portable_atomic::AtomicU128::is_always_lock_free()
    }

    #[inline]
    fn state_a_atomic(&self) -> &AtomicU64 {
        const _: () = assert!(cfg!(target_endian = "little"));
        const _: () = assert!(core::mem::size_of::<portable_atomic::AtomicU128>() == 16);
        const _: () = assert!(core::mem::align_of::<portable_atomic::AtomicU128>() == 16);
        let ptr = (&raw const self.inner).cast::<AtomicU64>();
        // SAFETY:
        // - `self.inner` is 16-byte aligned and 16 bytes wide, so its first 8 bytes
        //   are 8-byte aligned and validly inhabited for `AtomicU64` on little-endian targets.
        // - Active GCRA slots only access `state_a` via 64-bit atomics; active Sliding-Window
        //   slots only access the full pair via 128-bit atomics. Transitions between algorithms
        //   go through the Release/Acquire odd-gen claim barrier in `meta`, and any delayed CAS
        //   from a prior generation is hardware-atomic on x86_64 (`lock cmpxchg` vs `lock cmpxchg16b`)
        //   and fails its embedded 8-bit `gen` check without mutating memory.
        unsafe { &*ptr }
    }

    #[inline]
    pub(crate) fn load_a(&self, order: Ordering) -> u64 {
        self.state_a_atomic().load(order)
    }

    #[inline]
    pub(crate) fn compare_exchange_weak_a(
        &self,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Result<u64, u64> {
        self.state_a_atomic()
            .compare_exchange_weak(current, new, success, failure)
    }

    #[inline]
    pub(crate) fn load_pair(&self, order: Ordering) -> (u64, u64) {
        unpack_u128(self.inner.load(order))
    }

    #[inline]
    pub(crate) fn store_pair(&self, state_a: u64, state_b: u64, order: Ordering) {
        self.inner.store(pack_u128(state_a, state_b), order);
    }

    #[inline]
    pub(crate) fn compare_exchange_weak_pair(
        &self,
        current: (u64, u64),
        new: (u64, u64),
        success: Ordering,
        failure: Ordering,
    ) -> Result<(u64, u64), (u64, u64)> {
        self.inner
            .compare_exchange_weak(
                pack_u128(current.0, current.1),
                pack_u128(new.0, new.1),
                success,
                failure,
            )
            .map(unpack_u128)
            .map_err(unpack_u128)
    }
}

/// Under `cfg(loom)`, model the 128-bit atomic `StatePair` faithfully using a `loom::sync::Mutex<u128>`
/// so every 64-bit and 128-bit atomic operation is exhaustively interleaved as a single indivisible step.
#[cfg(loom)]
pub(crate) struct StatePair {
    inner: loom::sync::Mutex<u128>,
}

#[cfg(loom)]
impl StatePair {
    #[inline]
    pub(crate) fn new(state_a: u64, state_b: u64) -> Self {
        Self {
            inner: loom::sync::Mutex::new(pack_u128(state_a, state_b)),
        }
    }

    #[inline]
    pub(crate) const fn is_lock_free() -> bool {
        true
    }

    #[inline]
    pub(crate) fn load_a(&self, _order: Ordering) -> u64 {
        let guard = self.inner.lock().unwrap();
        unpack_u128(*guard).0
    }

    #[inline]
    pub(crate) fn compare_exchange_weak_a(
        &self,
        current: u64,
        new: u64,
        _success: Ordering,
        _failure: Ordering,
    ) -> Result<u64, u64> {
        let mut guard = self.inner.lock().unwrap();
        let (a, b) = unpack_u128(*guard);
        if a == current {
            *guard = pack_u128(new, b);
            Ok(a)
        } else {
            Err(a)
        }
    }

    #[inline]
    pub(crate) fn load_pair(&self, _order: Ordering) -> (u64, u64) {
        let guard = self.inner.lock().unwrap();
        unpack_u128(*guard)
    }

    #[inline]
    pub(crate) fn store_pair(&self, state_a: u64, state_b: u64, _order: Ordering) {
        let mut guard = self.inner.lock().unwrap();
        *guard = pack_u128(state_a, state_b);
    }

    #[inline]
    pub(crate) fn compare_exchange_weak_pair(
        &self,
        current: (u64, u64),
        new: (u64, u64),
        _success: Ordering,
        _failure: Ordering,
    ) -> Result<(u64, u64), (u64, u64)> {
        let mut guard = self.inner.lock().unwrap();
        let cur = unpack_u128(*guard);
        if cur == current {
            *guard = pack_u128(new.0, new.1);
            Ok(cur)
        } else {
            Err(cur)
        }
    }
}

#[inline]
pub(crate) const fn pack_u128(low_a: u64, high_b: u64) -> u128 {
    (low_a as u128) | ((high_b as u128) << 64)
}

#[inline]
pub(crate) const fn unpack_u128(val: u128) -> (u64, u64) {
    (val as u64, (val >> 64) as u64)
}
