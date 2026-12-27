//! Pre-allocated, sharded, 4-way set-associative lock-free slab (ADR-0002, ADR-0003).

use crate::EngineError;
use crate::slot::{
    ALGO_EMPTY, BUCKET_WAYS, Bucket, Slot, diff_u48, is_claiming, is_expired, meta_algo,
    meta_expire_at_ms, meta_gen, pack_meta,
};
use crate::sync::{AtomicU64, Ordering, spin_loop, yield_now};

/// Cache-line-padded shard to eliminate cross-core false sharing on shard metadata.
#[repr(align(64))]
pub(crate) struct Shard {
    buckets: Box<[Bucket]>,
    evictions: AtomicU64,
}

impl Shard {
    fn new(num_buckets: usize) -> Self {
        let mut vec = Vec::with_capacity(num_buckets);
        for _ in 0..num_buckets {
            vec.push(Bucket::empty());
        }
        Self {
            buckets: vec.into_boxed_slice(),
            evictions: AtomicU64::new(0),
        }
    }

    #[inline]
    pub(crate) fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }
}

/// Result returned by an algorithm's hot-path CAS callback on an existing slot.
pub(crate) enum HitOutcome<T> {
    Done(T),
    Retry,
}

/// Pre-allocated fixed-size slab partitioned across a power-of-two number of shards.
pub(crate) struct Slab {
    shards: Box<[Shard]>,
    shard_bits: u32,
    shard_mask: usize,
    buckets_per_shard: usize,
}

impl Slab {
    /// Allocates the full fixed-size slab upfront. No further heap allocations occur after this call.
    pub(crate) fn new(num_shards: usize, buckets_per_shard: usize) -> Result<Self, EngineError> {
        if num_shards == 0 || !num_shards.is_power_of_two() {
            return Err(EngineError::InvalidConfig(
                "num_shards must be a non-zero power of two",
            ));
        }
        if buckets_per_shard == 0 {
            return Err(EngineError::InvalidConfig(
                "slab memory too small to allocate at least one bucket per shard",
            ));
        }

        let mut shards = Vec::with_capacity(num_shards);
        for _ in 0..num_shards {
            shards.push(Shard::new(buckets_per_shard));
        }

        Ok(Self {
            shards: shards.into_boxed_slice(),
            shard_bits: num_shards.trailing_zeros(),
            shard_mask: num_shards - 1,
            buckets_per_shard,
        })
    }

    #[inline]
    pub(crate) fn num_shards(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    pub(crate) fn total_buckets(&self) -> usize {
        self.shards.len() * self.buckets_per_shard
    }

    #[inline]
    pub(crate) fn total_slots(&self) -> usize {
        self.total_buckets() * BUCKET_WAYS
    }

    /// Aggregates live-key eviction counts across all shards.
    pub(crate) fn total_evictions(&self) -> u64 {
        self.shards.iter().map(Shard::evictions).sum()
    }

    /// Returns the shard index `[0, num_shards)` for `key_hash`.
    #[inline]
    pub(crate) fn shard_index(&self, key_hash: u64) -> usize {
        if self.shard_bits == 0 {
            0
        } else {
            ((key_hash >> (64 - self.shard_bits)) as usize) & self.shard_mask
        }
    }

    /// Maps `key_hash` to `(shard_ref, bucket_ref)` using independent bit ranges:
    /// high `shard_bits` select the shard; remaining bits map into `[0, buckets_per_shard)`
    /// via Lemire's division-free fastrange reduction.
    #[inline]
    fn locate(&self, key_hash: u64) -> (&Shard, &Bucket) {
        let shard_idx = self.shard_index(key_hash);
        let shard = &self.shards[shard_idx];
        let bucket_idx = if self.buckets_per_shard == 1 {
            0
        } else {
            let bucket_bits = key_hash.wrapping_shl(self.shard_bits);
            ((u128::from(bucket_bits) * (self.buckets_per_shard as u128)) >> 64) as usize
        };
        (shard, &shard.buckets[bucket_idx])
    }

    /// Refreshes a slot's `expire_at_ms` via CAS only if `new_expire_at_ms` strictly extends it
    /// and the slot's generation has not changed.
    #[inline]
    pub(crate) fn refresh_expiry(slot: &Slot, observed_meta: u64, new_expire_at_ms: u64) {
        if diff_u48(new_expire_at_ms, meta_expire_at_ms(observed_meta)) <= 0 {
            return;
        }
        Self::refresh_expiry_slow(slot, observed_meta, new_expire_at_ms);
    }

    #[cold]
    #[inline(never)]
    fn refresh_expiry_slow(slot: &Slot, observed_meta: u64, new_expire_at_ms: u64) {
        let target_gen = meta_gen(observed_meta);
        let algo = meta_algo(observed_meta);
        let mut cur = observed_meta;
        loop {
            if meta_gen(cur) != target_gen || is_claiming(cur) {
                return;
            }
            let cur_exp = meta_expire_at_ms(cur);
            if diff_u48(new_expire_at_ms, cur_exp) <= 0 {
                return;
            }
            let next = pack_meta(algo, target_gen, new_expire_at_ms);
            match slot
                .meta
                .compare_exchange_weak(cur, next, Ordering::Release, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Probes the 4-way bucket for a read-only operation (never allocates or evicts a slot).
    pub(crate) fn probe_readonly<T, F>(
        &self,
        key_hash: u64,
        expected_algo: u8,
        now_ms: u64,
        mut on_hit: F,
    ) -> Result<Option<T>, EngineError>
    where
        F: FnMut(&Slot, u8, u64) -> HitOutcome<T>,
    {
        let (_shard, bucket) = self.locate(key_hash);
        let mut spins = 0u32;

        loop {
            let mut saw_claiming = false;

            for slot in &bucket.slots {
                let m1 = slot.meta.load(Ordering::Acquire);
                if is_claiming(m1) {
                    saw_claiming = true;
                    continue;
                }
                let kh = slot.key_hash.load(Ordering::Acquire);
                let m2 = slot.meta.load(Ordering::Acquire);
                if meta_gen(m1) != meta_gen(m2) || is_claiming(m2) {
                    saw_claiming = true;
                    continue;
                }

                let algo = meta_algo(m2);
                if kh == key_hash && algo != ALGO_EMPTY {
                    let exp = meta_expire_at_ms(m2);
                    if algo != expected_algo {
                        if !is_expired(now_ms, exp) {
                            return Err(EngineError::AlgorithmMismatch {
                                expected: expected_algo,
                                found: algo,
                            });
                        }
                        continue;
                    }
                    match on_hit(slot, meta_gen(m2), m2) {
                        HitOutcome::Done(val) => return Ok(Some(val)),
                        HitOutcome::Retry => {
                            saw_claiming = true;
                            break;
                        }
                    }
                }
            }

            if saw_claiming {
                backoff(&mut spins);
                continue;
            }
            return Ok(None);
        }
    }

    /// Probes the 4-way bucket for `key_hash`.
    ///
    /// - Fast path: scans the 4 slots in cache-line order for an existing matching `key_hash`
    ///   without victim-tracking overhead and runs `on_hit`.
    /// - Cold path: on miss or concurrent claim contention, delegates to `probe_or_claim_slow`.
    #[inline]
    pub(crate) fn probe_or_claim<T, H, I>(
        &self,
        key_hash: u64,
        expected_algo: u8,
        now_ms: u64,
        mut on_hit: H,
        on_miss_init: I,
    ) -> Result<T, EngineError>
    where
        H: FnMut(&Slot, u8, u64) -> HitOutcome<T>,
        I: FnMut(u8) -> (u64, u64, u64, T),
    {
        let (shard, bucket) = self.locate(key_hash);

        for slot in &bucket.slots {
            let m1 = slot.meta.load(Ordering::Acquire);
            if is_claiming(m1) {
                continue;
            }
            let kh = slot.key_hash.load(Ordering::Acquire);
            if kh != key_hash {
                continue;
            }
            let m2 = slot.meta.load(Ordering::Acquire);
            if meta_gen(m1) != meta_gen(m2) || is_claiming(m2) {
                break;
            }
            let algo = meta_algo(m2);
            if algo == expected_algo {
                if let HitOutcome::Done(decision) = on_hit(slot, meta_gen(m2), m2) {
                    return Ok(decision);
                }
                break;
            }
            if algo != ALGO_EMPTY && !is_expired(now_ms, meta_expire_at_ms(m2)) {
                return Err(EngineError::AlgorithmMismatch {
                    expected: expected_algo,
                    found: algo,
                });
            }
        }

        Self::probe_or_claim_slow(
            shard,
            bucket,
            key_hash,
            expected_algo,
            now_ms,
            on_hit,
            on_miss_init,
        )
    }

    #[cold]
    #[inline(never)]
    fn probe_or_claim_slow<T, H, I>(
        shard: &Shard,
        bucket: &Bucket,
        key_hash: u64,
        expected_algo: u8,
        now_ms: u64,
        mut on_hit: H,
        mut on_miss_init: I,
    ) -> Result<T, EngineError>
    where
        H: FnMut(&Slot, u8, u64) -> HitOutcome<T>,
        I: FnMut(u8) -> (u64, u64, u64, T),
    {
        let mut spins = 0u32;

        loop {
            let mut saw_claiming = false;
            let mut victim = VictimChoice::none();

            for (i, slot) in bucket.slots.iter().enumerate() {
                let m1 = slot.meta.load(Ordering::Acquire);
                if is_claiming(m1) {
                    saw_claiming = true;
                    continue;
                }
                let kh = slot.key_hash.load(Ordering::Acquire);
                let m2 = slot.meta.load(Ordering::Acquire);
                if meta_gen(m1) != meta_gen(m2) || is_claiming(m2) {
                    saw_claiming = true;
                    continue;
                }

                let algo = meta_algo(m2);
                let exp = meta_expire_at_ms(m2);

                if kh == key_hash && algo != ALGO_EMPTY {
                    if algo == expected_algo {
                        match on_hit(slot, meta_gen(m2), m2) {
                            HitOutcome::Done(decision) => return Ok(decision),
                            HitOutcome::Retry => {
                                saw_claiming = true;
                                break;
                            }
                        }
                    } else if !is_expired(now_ms, exp) {
                        return Err(EngineError::AlgorithmMismatch {
                            expected: expected_algo,
                            found: algo,
                        });
                    }
                    // Expired slot from another algorithm: eligible for reclamation below.
                }

                victim.consider(i, kh, algo, m2, exp, now_ms);
            }

            if saw_claiming {
                backoff(&mut spins);
                continue;
            }

            let Some(v_idx) = victim.idx else {
                backoff(&mut spins);
                continue;
            };

            let old_gen = meta_gen(victim.meta);
            let claiming_gen = old_gen.wrapping_add(1);
            let next_gen = old_gen.wrapping_add(2);
            let claiming_meta = pack_meta(
                meta_algo(victim.meta),
                claiming_gen,
                meta_expire_at_ms(victim.meta),
            );

            let victim_slot = &bucket.slots[v_idx];
            if victim_slot
                .meta
                .compare_exchange(
                    victim.meta,
                    claiming_meta,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                backoff(&mut spins);
                continue;
            }

            if has_duplicate_in_bucket(bucket, v_idx, key_hash, &mut spins) {
                // We have not modified `key_hash` or `state` yet; restore original `victim.meta`
                // so the previously stored key remains completely intact.
                victim_slot.meta.store(victim.meta, Ordering::Release);
                backoff(&mut spins);
                continue;
            }

            let (init_a, init_b, init_exp, decision) = on_miss_init(next_gen);
            victim_slot.key_hash.store(key_hash, Ordering::Release);
            victim_slot
                .state
                .store_pair(init_a, init_b, Ordering::Relaxed);
            victim_slot.meta.store(
                pack_meta(expected_algo, next_gen, init_exp),
                Ordering::Release,
            );

            if victim.kind == 1 {
                shard.evictions.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(decision);
        }
    }
}

struct VictimChoice {
    idx: Option<usize>,
    meta: u64,
    /// Priority: `3` = empty, `2` = expired, `1` = active (lowest `expire_at_ms`), `0` = none.
    kind: u8,
    delta: i64,
}

impl VictimChoice {
    #[inline]
    const fn none() -> Self {
        Self {
            idx: None,
            meta: 0,
            kind: 0,
            delta: i64::MAX,
        }
    }

    #[inline]
    fn consider(&mut self, i: usize, kh: u64, algo: u8, meta: u64, exp: u64, now_ms: u64) {
        if kh == 0 || algo == ALGO_EMPTY {
            if self.kind < 3 {
                self.kind = 3;
                self.idx = Some(i);
                self.meta = meta;
            }
        } else if is_expired(now_ms, exp) {
            if self.kind < 2 {
                self.kind = 2;
                self.idx = Some(i);
                self.meta = meta;
            }
        } else if self.kind <= 1 {
            let delta = diff_u48(exp, now_ms);
            if self.kind == 0 || delta < self.delta {
                self.kind = 1;
                self.idx = Some(i);
                self.meta = meta;
                self.delta = delta;
            }
        }
    }
}

/// Duplicate-key guard using strict slot-index ordering (`0 < 1 < 2 < 3`):
/// waits for any lower-index claimer to publish and reports whether another slot
/// in `bucket` already holds `key_hash`.
fn has_duplicate_in_bucket(bucket: &Bucket, v_idx: usize, key_hash: u64, spins: &mut u32) -> bool {
    for (j, other) in bucket.slots.iter().enumerate() {
        if j == v_idx {
            continue;
        }
        loop {
            let om1 = other.meta.load(Ordering::Acquire);
            if is_claiming(om1) {
                if j < v_idx {
                    backoff(spins);
                    continue;
                }
                break;
            }
            let okh = other.key_hash.load(Ordering::Acquire);
            let om2 = other.meta.load(Ordering::Acquire);
            if meta_gen(om1) != meta_gen(om2) || is_claiming(om2) {
                if j < v_idx {
                    backoff(spins);
                    continue;
                }
                break;
            }
            if okh == key_hash && meta_algo(om2) != ALGO_EMPTY {
                return true;
            }
            break;
        }
    }
    false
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
