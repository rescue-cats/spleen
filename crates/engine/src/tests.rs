use super::*;
#[cfg(not(loom))]
use crate::slot::{EXP_MASK, VAL56_MASK};

#[cfg(not(loom))]
use std::sync::{Arc, Barrier};
#[cfg(not(loom))]
use std::thread;

#[cfg(not(loom))]
#[test]
fn monotonic_clock_advances_accurately() {
    let clock = MonotonicClock::new();
    let t0 = clock.now_ns();
    thread::sleep(std::time::Duration::from_millis(10));
    let t1 = clock.now_ns();
    assert!(t1 > t0, "monotonic clock must advance");
    let elapsed_ms = (t1 - t0) / 1_000_000;
    assert!(
        (5..=100).contains(&elapsed_ms),
        "calibrated clock drift out of bounds: {elapsed_ms} ms for 10 ms sleep"
    );
}

#[cfg(not(loom))]
#[test]
fn atomic_u128_is_hardware_lock_free() {
    assert!(
        Engine::<MonotonicClock>::atomic_u128_is_lock_free(),
        "AtomicU128 must be hardware lock-free (cmpxchg16b)"
    );
}

#[cfg(not(loom))]
#[test]
fn hash_key_is_nonzero_and_namespace_isolated() {
    let h1 = hash_key(b"ab", b"c");
    let h2 = hash_key(b"a", b"bc");
    assert_ne!(h1, 0);
    assert_ne!(h2, 0);
    assert_ne!(h1, h2);
    assert_eq!(normalize_hash(0), 1);
    assert_eq!(normalize_hash(42), 42);

    // Streaming KeyHasher must match one-shot hash_bytes bit-for-bit.
    let mut kh = KeyHasher::new();
    for chunk in [
        b"api".as_slice(),
        b"|",
        b"path",
        b"=",
        b"/v1/chat",
        b"|",
        b"user_id",
        b"=",
        b"u-9",
    ] {
        kh.update(chunk);
    }
    assert_eq!(kh.finish(), hash_bytes(b"api|path=/v1/chat|user_id=u-9"));
}

#[cfg(not(loom))]
#[test]
fn gcra_reciprocal_division_is_exact() {
    for (limit, period_ms) in [
        (1, 1),
        (1, 1_000),
        (3, 1_000),
        (7, 10_000),
        (10, 1_000),
        (1_000_000, 1_000),
        (1_000_000_000, 1_000),
        (u32::MAX, 1),
    ] {
        let params = GcraParams::new(limit, period_ms, 100, 1).unwrap();
        let d = params.emission_interval_ns();
        for n in [
            0u64,
            1,
            d.saturating_sub(1),
            d,
            d.saturating_add(1),
            d.saturating_mul(7).saturating_sub(1),
            d.saturating_mul(7),
            d.saturating_mul(100),
            VAL56_MASK,
        ] {
            assert_eq!(
                params.div_by_emission(n),
                n / d,
                "mismatch for n={n}, d={d} (limit={limit}, period_ms={period_ms})"
            );
        }
    }
}

#[cfg(not(loom))]
#[test]
fn gcra_burst_steady_state_and_weighted_cost() {
    let clock = FakeClock::new(1_000_000_000); // 1s
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(4096, 1), clock).unwrap();
    let key = hash_key(b"api", b"user-1");

    // 10 req/sec (emission = 100ms), burst = 5
    let params = GcraParams::new(10, 1_000, 5, 1).unwrap();

    // Burst of 5 should all succeed immediately at t = 1.0s.
    for i in 0..5 {
        let dec = engine.check_gcra(key, params).unwrap();
        assert!(dec.allowed, "burst request {i} should be allowed");
        assert_eq!(dec.remaining, 4 - i);
        assert_eq!(dec.retry_after_ms, 0);
    }

    // 6th request at same instant must be denied with retry_after_ms == 100ms.
    let denied = engine.check_gcra(key, params).unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.remaining, 0);
    assert_eq!(denied.retry_after_ms, 100);
    assert_eq!(denied.reset_ms, 500);

    // Advance 99ms: still denied (1ms left).
    engine.clock().advance_ms(99);
    let still_denied = engine.check_gcra(key, params).unwrap();
    assert!(!still_denied.allowed);
    assert_eq!(still_denied.retry_after_ms, 1);

    // Advance 1ms (total +100ms): steady-state token replenished!
    engine.clock().advance_ms(1);
    let steady = engine.check_gcra(key, params).unwrap();
    assert!(steady.allowed);
    assert_eq!(steady.remaining, 0);

    // Advance 500ms -> full recovery; test weighted cost = 3.
    engine.clock().advance_ms(500);
    let cost3 = GcraParams::new(10, 1_000, 5, 3).unwrap();
    let dec = engine.check_gcra(key, cost3).unwrap();
    assert!(dec.allowed);
    assert_eq!(dec.remaining, 2);

    // Second cost=3 request must be denied (only 2 remaining, need 100ms).
    let dec2 = engine.check_gcra(key, cost3).unwrap();
    assert!(!dec2.allowed);
    assert_eq!(dec2.remaining, 2);
    assert_eq!(dec2.retry_after_ms, 100);

    // Refund cost=3 -> full 5 tokens restored.
    assert!(engine.refund_gcra(key, cost3).unwrap());
    let peek = engine.peek_gcra(key, cost3).unwrap();
    assert!(peek.allowed);
    assert_eq!(peek.remaining, 5);
}

#[cfg(not(loom))]
#[test]
fn gcra_rejects_impossible_cost_without_touching_slab() {
    // 1 bucket = 4 slots.
    let clock = FakeClock::new(10_000_000);
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(128, 1), clock).unwrap();
    let params = GcraParams::new(10, 1_000, 2, 1).unwrap();

    // Fill all 4 slots.
    for k in 1u64..=4 {
        assert!(engine.check_gcra(k, params).unwrap().allowed);
    }
    assert_eq!(engine.stats().evictions, 0);

    // Impossible request (cost=5 > burst=2) on new key 999 must reject without evicting.
    let impossible = GcraParams::new(10, 1_000, 2, 5).unwrap();
    let dec = engine.check_gcra(999, impossible).unwrap();
    assert!(!dec.allowed);
    assert_eq!(dec.retry_after_ms, u32::MAX);
    assert_eq!(engine.stats().evictions, 0);
}

#[cfg(not(loom))]
#[test]
fn gcra_handles_56bit_ns_and_48bit_ms_clock_rollover() {
    // Position clock 250ms before the 56-bit nanosecond wraparound boundary.
    let near_56_wrap = (VAL56_MASK + 1) - 250_000_000;
    let clock = FakeClock::new(near_56_wrap);
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(4096, 1), clock).unwrap();
    let key = hash_key(b"rollover", b"gcra-56");
    // 10 req/s (emission = 100ms), burst = 3
    let params = GcraParams::new(10, 1_000, 3, 1).unwrap();

    // Consume all 3 burst tokens -> TAT wraps past 2^56 by +50ms!
    for _ in 0..3 {
        assert!(engine.check_gcra(key, params).unwrap().allowed);
    }
    assert!(!engine.check_gcra(key, params).unwrap().allowed);

    // Cross the 56-bit boundary (+99ms -> still denied; +1ms -> allowed).
    engine.clock().advance_ms(99);
    assert!(!engine.check_gcra(key, params).unwrap().allowed);

    engine.clock().advance_ms(1);
    assert!(engine.check_gcra(key, params).unwrap().allowed);

    // Jump 200ms further (past wraparound): TAT fully catches up and bucket refills.
    engine.clock().advance_ms(300);
    for _ in 0..3 {
        assert!(engine.check_gcra(key, params).unwrap().allowed);
    }

    // Verify 48-bit millisecond expiration wraparound (diff_u48 boundary).
    let near_48_ms_wrap_ns = ((EXP_MASK + 1) - 200).wrapping_mul(1_000_000);
    engine.clock().set_ns(near_48_ms_wrap_ns);
    let key2 = hash_key(b"rollover", b"exp-48");
    assert!(engine.check_gcra(key2, params).unwrap().allowed);
    engine.clock().advance_ms(500);
    // Still works cleanly past 48-bit ms wrap.
    assert!(engine.check_gcra(key2, params).unwrap().allowed);
}

#[cfg(not(loom))]
#[test]
fn sliding_window_boundary_interpolation_and_refund() {
    let clock = FakeClock::new(10_000_000_000); // 10,000ms (exact start of window 10)
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(4096, 1), clock).unwrap();
    let key = hash_key(b"sw", b"tenant-a");

    // 10 requests per 1000ms window.
    let params = SlidingWindowParams::new(10, 1_000, 1).unwrap();

    // Fill window 10 completely (10/10).
    for i in 0..10 {
        let dec = engine.check_sliding_window(key, params).unwrap();
        assert!(dec.allowed, "req {i} should succeed");
        assert_eq!(dec.remaining, 9 - i);
    }
    let denied = engine.check_sliding_window(key, params).unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.remaining, 0);

    // Move to exact start of window 11 (11,000ms, elapsed=0ms):
    // prev=10 weighted by 100% -> 0 capacity available!
    engine.clock().set_ns(11_000_000_000);
    let at_boundary = engine.check_sliding_window(key, params).unwrap();
    assert!(!at_boundary.allowed);
    assert_eq!(at_boundary.retry_after_ms, 100);

    // Move 99ms into window 11 (prev weight = 90.1% -> 9.01 + 1 = 10.01 > 10 -> denied).
    engine.clock().set_ns(11_099_000_000);
    assert!(!engine.check_sliding_window(key, params).unwrap().allowed);

    // Move 100ms into window 11 (prev weight = 90% -> 9.0 + 1 = 10.0 <= 10 -> allowed!).
    engine.clock().set_ns(11_100_000_000);
    let dec = engine.check_sliding_window(key, params).unwrap();
    assert!(dec.allowed);
    assert_eq!(dec.remaining, 0);

    // Move to 500ms into window 11 (prev weight = 50% -> 5.0 + curr=1 = 6.0 -> 4 more allowed).
    engine.clock().set_ns(11_500_000_000);
    let cost4 = SlidingWindowParams::new(10, 1_000, 4).unwrap();
    let dec = engine.check_sliding_window(key, cost4).unwrap();
    assert!(dec.allowed);
    assert_eq!(dec.remaining, 0);

    // Refund cost=4 -> 4 tokens available again.
    assert!(engine.refund_sliding_window(key, cost4).unwrap());
    let peek = engine.peek_sliding_window(key, params).unwrap();
    assert!(peek.allowed);
    assert_eq!(peek.remaining, 4);

    // Jump 2 full windows ahead (13,500ms): both curr and prev expire to 0.
    engine.clock().set_ns(13_500_000_000);
    let peek_reset = engine.peek_sliding_window(key, params).unwrap();
    assert!(peek_reset.allowed);
    assert_eq!(peek_reset.remaining, 10);
}

#[cfg(not(loom))]
#[test]
fn zero_tombstone_eviction_and_algorithm_mismatch() {
    // Exactly 1 shard × 1 bucket = 4 slots total.
    let clock = FakeClock::new(1_000_000_000); // 1,000ms
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(128, 1), clock).unwrap();
    assert_eq!(engine.total_slots(), 4);

    // Insert 4 keys with distinct expiration horizons:
    // key 1: expires in ~10s, key 2: expires in ~1s (earliest!), key 3: ~5s, key 4: ~8s.
    let ten_sec = GcraParams::new(1, 10_000, 1, 1).unwrap();
    let one_sec = GcraParams::new(1, 1_000, 1, 1).unwrap();
    let five_sec = GcraParams::new(1, 5_000, 1, 1).unwrap();
    let eight_sec = GcraParams::new(1, 8_000, 1, 1).unwrap();

    assert!(engine.check_gcra(1, ten_sec).unwrap().allowed);
    assert!(engine.check_gcra(2, one_sec).unwrap().allowed);
    assert!(engine.check_gcra(3, five_sec).unwrap().allowed);
    assert!(engine.check_gcra(4, eight_sec).unwrap().allowed);
    assert_eq!(engine.stats().evictions, 0);

    // AlgorithmMismatch on active key 1 when queried with Sliding Window.
    let sw = SlidingWindowParams::new(10, 1_000, 1).unwrap();
    assert_eq!(
        engine.check_sliding_window(1, sw),
        Err(EngineError::AlgorithmMismatch {
            expected: Engine::<FakeClock>::ALGO_SLIDING_WINDOW,
            found: Engine::<FakeClock>::ALGO_GCRA,
        })
    );

    // Insert 5th key while all 4 are active -> MUST evict key 2 (earliest expiry, ~1s).
    assert!(engine.check_gcra(5, ten_sec).unwrap().allowed);
    assert_eq!(engine.stats().evictions, 1);

    // Keys 1, 3, 4 must still be throttled (not evicted!).
    assert!(!engine.check_gcra(1, ten_sec).unwrap().allowed);
    assert!(!engine.check_gcra(3, five_sec).unwrap().allowed);
    assert!(!engine.check_gcra(4, eight_sec).unwrap().allowed);

    // Advance 6s: key 3 (5s expiry) is now expired; inserting key 6 reclaims expired key 3
    // WITHOUT incrementing live-eviction counter!
    engine.clock().advance_ms(6_000);
    assert!(engine.check_gcra(6, ten_sec).unwrap().allowed);
    assert_eq!(engine.stats().evictions, 1);

    // Advance 20s: all slots expired -> key 1 can now cleanly be claimed by Sliding Window.
    engine.clock().advance_ms(20_000);
    assert!(engine.check_sliding_window(1, sw).unwrap().allowed);
}

#[cfg(not(loom))]
#[test]
fn multithreaded_gcra_zero_lost_updates() {
    let engine = Arc::new(
        Engine::new(
            EngineConfig::with_bytes_and_shards(64 * 1024, 4),
            FakeClock::new(1_000_000),
        )
        .unwrap(),
    );
    let key = hash_key(b"stress", b"hot-gcra");
    let burst = 2_000u32;
    let params = GcraParams::new(1_000, 1_000, burst, 1).unwrap();
    let threads = 8usize;
    let per_thread = 1_000usize;
    let barrier = Arc::new(Barrier::new(threads));

    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let eng = Arc::clone(&engine);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar.wait();
            let mut allowed = 0u32;
            for _ in 0..per_thread {
                if eng.check_gcra(key, params).unwrap().allowed {
                    allowed += 1;
                }
            }
            allowed
        }));
    }

    let total_allowed: u32 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(total_allowed, burst, "GCRA lost or double-granted tokens");
}

#[cfg(not(loom))]
#[test]
fn multithreaded_sliding_window_zero_lost_updates() {
    let engine = Arc::new(
        Engine::new(
            EngineConfig::with_bytes_and_shards(64 * 1024, 4),
            FakeClock::new(1_000_000),
        )
        .unwrap(),
    );
    let key = hash_key(b"stress", b"hot-sw");
    let limit = 2_000u32;
    let params = SlidingWindowParams::new(limit, 10_000, 1).unwrap();
    let threads = 8usize;
    let per_thread = 1_000usize;
    let barrier = Arc::new(Barrier::new(threads));

    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let eng = Arc::clone(&engine);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar.wait();
            let mut allowed = 0u32;
            for _ in 0..per_thread {
                if eng.check_sliding_window(key, params).unwrap().allowed {
                    allowed += 1;
                }
            }
            allowed
        }));
    }

    let total_allowed: u32 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert_eq!(
        total_allowed, limit,
        "Sliding Window lost or double-granted tokens"
    );
}

#[cfg(not(loom))]
#[test]
fn multithreaded_100_percent_bucket_collision_pressure() {
    // 1 shard × 1 bucket (only 4 slots total!) pounded by 8 threads across 64 distinct keys.
    let engine = Arc::new(
        Engine::new(
            EngineConfig::with_bytes_and_shards(128, 1),
            MonotonicClock::new(),
        )
        .unwrap(),
    );
    let gcra = GcraParams::new(1_000, 1_000, 50, 1).unwrap();
    let sw = SlidingWindowParams::new(50, 1_000, 1).unwrap();
    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let eng = Arc::clone(&engine);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            bar.wait();
            for iter in 0..10_000u64 {
                let key_id = (iter.wrapping_add(tid as u64 * 17)) % 64;
                if key_id % 2 == 0 {
                    let key = hash_key(b"gcra", &key_id.to_le_bytes());
                    let _ = eng.check_gcra(key, gcra).unwrap();
                } else {
                    let key = hash_key(b"sw", &key_id.to_le_bytes());
                    let _ = eng.check_sliding_window(key, sw).unwrap();
                }
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }
    assert!(
        engine.stats().evictions > 0,
        "100% bucket collision test must exercise live evictions"
    );
}

// =============================================================================
// Exhaustive `loom` concurrency verification tests (run with RUSTFLAGS="--cfg loom")
// =============================================================================

#[cfg(loom)]
#[test]
fn loom_gcra_concurrent_insert_and_update_no_lost_updates() {
    loom::model(|| {
        let engine = loom::sync::Arc::new(
            Engine::new(
                EngineConfig::with_bytes_and_shards(128, 1),
                FakeClock::new(10_000_000),
            )
            .unwrap(),
        );
        let key = hash_key(b"loom", b"same-key");
        let params = GcraParams::new(10, 1_000, 1, 1).unwrap();

        let e1 = loom::sync::Arc::clone(&engine);
        let e2 = loom::sync::Arc::clone(&engine);

        let t1 = loom::thread::spawn(move || e1.check_gcra(key, params).unwrap().allowed);
        let t2 = loom::thread::spawn(move || e2.check_gcra(key, params).unwrap().allowed);

        let a1 = t1.join().unwrap();
        let a2 = t2.join().unwrap();
        assert_eq!(
            u8::from(a1) + u8::from(a2),
            1,
            "exactly 1 of 2 concurrent threads must claim the single GCRA token"
        );
    });
}

#[cfg(loom)]
#[test]
fn loom_sliding_window_concurrent_insert_and_update_no_lost_updates() {
    loom::model(|| {
        let engine = loom::sync::Arc::new(
            Engine::new(
                EngineConfig::with_bytes_and_shards(128, 1),
                FakeClock::new(10_000_000),
            )
            .unwrap(),
        );
        let key = hash_key(b"loom", b"sw-key");
        let params = SlidingWindowParams::new(1, 1_000, 1).unwrap();

        let e1 = loom::sync::Arc::clone(&engine);
        let e2 = loom::sync::Arc::clone(&engine);

        let t1 = loom::thread::spawn(move || e1.check_sliding_window(key, params).unwrap().allowed);
        let t2 = loom::thread::spawn(move || e2.check_sliding_window(key, params).unwrap().allowed);

        let a1 = t1.join().unwrap();
        let a2 = t2.join().unwrap();
        assert_eq!(
            u8::from(a1) + u8::from(a2),
            1,
            "exactly 1 of 2 concurrent threads must claim the single Sliding-Window token"
        );
    });
}

#[cfg(loom)]
#[test]
fn loom_eviction_vs_hot_update_no_corruption() {
    loom::model(|| {
        let engine = loom::sync::Arc::new(
            Engine::new(
                EngineConfig::with_bytes_and_shards(128, 1),
                FakeClock::new(10_000_000),
            )
            .unwrap(),
        );
        // Fill all 4 slots in the single bucket; key 1 has the shortest expiry (1s) so
        // inserting key 5 will target key 1's slot while thread 1 concurrently updates key 1!
        let short = GcraParams::new(1, 1_000, 2, 1).unwrap();
        let long = GcraParams::new(1, 10_000, 2, 1).unwrap();
        assert!(engine.check_gcra(1, short).unwrap().allowed);
        assert!(engine.check_gcra(2, long).unwrap().allowed);
        assert!(engine.check_gcra(3, long).unwrap().allowed);
        assert!(engine.check_gcra(4, long).unwrap().allowed);

        let e1 = loom::sync::Arc::clone(&engine);
        let e2 = loom::sync::Arc::clone(&engine);

        let t1 = loom::thread::spawn(move || e1.check_gcra(1, short).unwrap());
        let t2 = loom::thread::spawn(move || e2.check_gcra(5, long).unwrap());

        let d1 = t1.join().unwrap();
        let d2 = t2.join().unwrap();
        // Both operations must succeed cleanly without panics or corrupted state:
        // key 1 had 1 token remaining (or re-claimed), key 5 was freshly inserted.
        assert!(d1.allowed);
        assert!(d2.allowed);
    });
}

// =============================================================================
// Phase 3 Unit, Stress, and `loom` Concurrency Verification Tests
// =============================================================================

#[cfg(not(loom))]
#[test]
fn reserve_settle_refund_overage_expiry_and_idempotency() {
    let clock = FakeClock::new(10_000_000_000); // 10_000 ms
    let cfg = EngineConfig::with_bytes_and_shards(4096, 1).with_lease_memory_bytes(4096);
    let engine = Engine::new(cfg, clock).unwrap();

    let key = hash_key(b"llm", b"tenant-1");
    // 100 tokens per 10 seconds, burst 100, reserve 40 tokens with 500ms TTL.
    let params = GcraParams::new(100, 10_000, 100, 40).unwrap();
    let res = engine.reserve_gcra(key, params, 500).unwrap();
    assert!(res.allowed);
    assert_ne!(res.lease_id, 0);
    assert_eq!(res.decision.remaining, 60);

    // Actual usage was only 15 tokens -> refund 25 tokens -> remaining jumps to 85!
    let settled = engine.settle(key, res.lease_id, 15).unwrap();
    assert_eq!(settled.outcome, LeaseOutcome::Applied);
    assert_eq!(settled.estimated_cost, 40);
    assert_eq!(settled.actual_cost, 15);
    assert_eq!(settled.delta, -25);

    let peek = engine
        .peek_gcra(key, GcraParams::new(100, 10_000, 100, 1).unwrap())
        .unwrap();
    assert_eq!(peek.remaining, 85);

    // Duplicate SETTLE must be strictly idempotent (zero double-refund).
    let dup = engine.settle(key, res.lease_id, 15).unwrap();
    assert_eq!(dup.outcome, LeaseOutcome::AlreadyFinalized);
    let peek_after_dup = engine
        .peek_gcra(key, GcraParams::new(100, 10_000, 100, 1).unwrap())
        .unwrap();
    assert_eq!(peek_after_dup.remaining, 85);

    // Reserve 20 tokens, settle with overage actual_cost = 50 (+30 extra debit -> 85 - 50 = 35).
    let res2 = engine
        .reserve_gcra(key, GcraParams::new(100, 10_000, 100, 20).unwrap(), 500)
        .unwrap();
    assert!(res2.allowed);
    let settled2 = engine.settle(key, res2.lease_id, 50).unwrap();
    assert_eq!(settled2.outcome, LeaseOutcome::Applied);
    assert_eq!(settled2.delta, 30);
    let peek2 = engine
        .peek_gcra(key, GcraParams::new(100, 10_000, 100, 1).unwrap())
        .unwrap();
    assert_eq!(peek2.remaining, 35);

    // Unsettled reservation expires after TTL: late SETTLE sees Expired and does NOT refund!
    let sw_key = hash_key(b"llm-sw", b"tenant-2");
    let sw_params = SlidingWindowParams::new(100, 10_000, 30).unwrap();
    let res3 = engine
        .reserve_sliding_window(sw_key, sw_params, 200)
        .unwrap();
    assert!(res3.allowed);
    assert_eq!(res3.decision.remaining, 70);

    engine.clock().advance_ms(250);
    let late = engine.settle(sw_key, res3.lease_id, 5).unwrap();
    assert_eq!(late.outcome, LeaseOutcome::Expired);
    let sw_peek = engine
        .peek_sliding_window(sw_key, SlidingWindowParams::new(100, 10_000, 1).unwrap())
        .unwrap();
    assert_eq!(sw_peek.remaining, 70);
}

#[cfg(not(loom))]
#[test]
fn semaphore_acquire_release_and_automatic_leaked_lease_reclamation() {
    let clock = FakeClock::new(1_000_000_000); // 1_000 ms
    let cfg = EngineConfig::with_bytes_and_shards(4096, 1).with_lease_memory_bytes(4096);
    let engine = Engine::new(cfg, clock).unwrap();

    let key = hash_key(b"sem", b"gpu-pool");
    let a1 = engine.acquire_semaphore(key, 2, 500).unwrap();
    assert!(a1.allowed);
    assert_eq!(a1.in_flight, 1);
    assert_eq!(a1.remaining, 1);

    let a2 = engine.acquire_semaphore(key, 2, 800).unwrap();
    assert!(a2.allowed);
    assert_eq!(a2.in_flight, 2);
    assert_eq!(a2.remaining, 0);

    // 3rd concurrent acquire denied in O(1) fast path while leases are active.
    let denied = engine.acquire_semaphore(key, 2, 500).unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.lease_id, 0);
    assert!(denied.retry_after_ms >= 499 && denied.retry_after_ms <= 500);

    // Explicit release frees a slot; double-release is strictly idempotent.
    let rel = engine.release_semaphore(key, a2.lease_id).unwrap();
    assert_eq!(rel.outcome, LeaseOutcome::Applied);
    let rel_dup = engine.release_semaphore(key, a2.lease_id).unwrap();
    assert_eq!(rel_dup.outcome, LeaseOutcome::AlreadyFinalized);

    // Re-acquire fills slot 2 again (ttl = 1000ms).
    let a3 = engine.acquire_semaphore(key, 2, 1000).unwrap();
    assert!(a3.allowed);
    assert_eq!(a3.in_flight, 2);

    // Worker 1 (holding `a1`, ttl=500ms) crashes and never calls RELEASE.
    // Advance clock to t = 1600ms (past a1's expiry at 1500ms, before a3's expiry at 2000ms).
    engine.clock().advance_ms(600);
    let a4 = engine.acquire_semaphore(key, 2, 500).unwrap();
    assert!(
        a4.allowed,
        "expired lease a1 must be reclaimed automatically"
    );
    assert_eq!(a4.in_flight, 2);
    assert!(engine.stats().lease_reclaims >= 1);

    // Late release from resurrected worker 1 must NOT decrement active count!
    let late_rel = engine.release_semaphore(key, a1.lease_id).unwrap();
    assert_eq!(late_rel.outcome, LeaseOutcome::AlreadyFinalized);

    // Still at max concurrency 2 (a3 and a4 active).
    let denied2 = engine.acquire_semaphore(key, 2, 500).unwrap();
    assert!(!denied2.allowed);
}

#[cfg(not(loom))]
#[test]
fn lease_slab_eviction_isolation_and_table_full_backpressure() {
    let clock = FakeClock::new(1_000_000_000);
    // Tiny primary slab (1 bucket = 4 slots) + tiny lease slab (2 lease slots).
    let cfg = EngineConfig::with_bytes_and_shards(128, 1).with_lease_memory_bytes(64);
    let engine = Engine::new(cfg, clock).unwrap();
    assert_eq!(engine.stats().lease_slots, 2);

    let k1 = hash_key(b"res", b"k1");
    let k2 = hash_key(b"res", b"k2");
    let params = GcraParams::new(10, 10_000, 10, 2).unwrap();

    let r1 = engine.reserve_gcra(k1, params, 5_000).unwrap();
    let r2 = engine.reserve_gcra(k2, params, 5_000).unwrap();
    assert!(r1.allowed && r2.allowed);

    // 3rd active reservation must return explicit LeaseTableFull and NOT consume quota on k3!
    let k3 = hash_key(b"res", b"k3");
    assert_eq!(
        engine.reserve_gcra(k3, params, 5_000),
        Err(EngineError::LeaseTableFull)
    );
    let k3_peek = engine.peek_gcra(k3, params).unwrap();
    assert_eq!(
        k3_peek.remaining, 10,
        "failed RESERVE due to LeaseTableFull must roll back quota"
    );

    // Hammer the primary key slab with 100 ephemeral keys (forcing primary evictions).
    for i in 0..100u64 {
        let ephemeral = hash_key(b"churn", &i.to_le_bytes());
        let _ = engine.check_gcra(ephemeral, params).unwrap();
    }
    assert!(engine.stats().evictions > 0);

    // Active leases in the dedicated lease slab must survive primary slab churn completely intact!
    let s1 = engine.settle(k1, r1.lease_id, 1).unwrap();
    assert_eq!(s1.outcome, LeaseOutcome::Applied);
    assert_eq!(s1.delta, -1);

    // Now that r1 is finalized, k3 can reserve cleanly!
    let r3 = engine.reserve_gcra(k3, params, 5_000).unwrap();
    assert!(r3.allowed);
}

#[cfg(not(loom))]
#[test]
fn multi_rule_bundle_atomic_rollback_on_denial_and_race() {
    let clock = FakeClock::new(10_000_000_000);
    let engine = Engine::new(EngineConfig::with_bytes_and_shards(8192, 2), clock).unwrap();

    let k_ip = hash_key(b"ip", b"1.2.3.4");
    let k_api = hash_key(b"api", b"key-1");
    let k_tenant = hash_key(b"tenant", b"t-1");
    let k_global = hash_key(b"global", b"all");

    let rules = [
        BundleRule::Gcra {
            key_hash: k_ip,
            params: GcraParams::new(10, 10_000, 10, 1).unwrap(),
        },
        BundleRule::SlidingWindow {
            key_hash: k_api,
            params: SlidingWindowParams::new(5, 10_000, 1).unwrap(),
        },
        BundleRule::Gcra {
            key_hash: k_tenant,
            params: GcraParams::new(10, 10_000, 10, 1).unwrap(),
        },
        BundleRule::SlidingWindow {
            key_hash: k_global,
            params: SlidingWindowParams::new(2, 10_000, 1).unwrap(),
        },
    ];

    // First 2 bundles succeed; all 4 rules decrement together.
    let mut per_rule = [RateDecision {
        allowed: false,
        remaining: 0,
        retry_after_ms: 0,
        reset_ms: 0,
    }; 4];
    for expected_global_rem in [1u32, 0u32] {
        let b = engine
            .check_bundle_at(&rules, engine.clock().now_ns(), Some(&mut per_rule))
            .unwrap();
        assert!(b.allowed);
        assert_eq!(b.denied_index, None);
        assert_eq!(per_rule[3].remaining, expected_global_rem);
    }

    // 3rd bundle: rule #4 (global) denies! Rules #1, #2, #3 MUST remain untouched (8, 3, 8)!
    let denied = engine
        .check_bundle_at(&rules, engine.clock().now_ns(), Some(&mut per_rule))
        .unwrap();
    assert!(!denied.allowed);
    assert_eq!(denied.denied_index, Some(3));
    assert!(!per_rule[3].allowed);

    assert_eq!(
        engine
            .peek_gcra(k_ip, GcraParams::new(10, 10_000, 10, 1).unwrap())
            .unwrap()
            .remaining,
        8
    );
    assert_eq!(
        engine
            .peek_sliding_window(k_api, SlidingWindowParams::new(5, 10_000, 1).unwrap())
            .unwrap()
            .remaining,
        3
    );
    assert_eq!(
        engine
            .peek_gcra(k_tenant, GcraParams::new(10, 10_000, 10, 1).unwrap())
            .unwrap()
            .remaining,
        8
    );

    // Same-key duplicate inside one bundle where each individually passes Pass 1 (limit=1)
    // but the 2nd apply in Pass 2 fails -> MUST roll back the 1st apply!
    let k_dup = hash_key(b"dup", b"single");
    let dup_rules = [
        BundleRule::SlidingWindow {
            key_hash: k_dup,
            params: SlidingWindowParams::new(1, 10_000, 1).unwrap(),
        },
        BundleRule::SlidingWindow {
            key_hash: k_dup,
            params: SlidingWindowParams::new(1, 10_000, 1).unwrap(),
        },
    ];
    let dup_dec = engine.check_bundle(&dup_rules).unwrap();
    assert!(!dup_dec.allowed);
    assert_eq!(
        engine
            .peek_sliding_window(k_dup, SlidingWindowParams::new(1, 10_000, 1).unwrap())
            .unwrap()
            .remaining,
        1,
        "Pass 2 rollback must restore first rule when second rule fails"
    );
}

#[cfg(loom)]
#[test]
fn loom_semaphore_concurrent_acquire_and_release_exact_capacity() {
    loom::model(|| {
        let cfg = EngineConfig::with_bytes_and_shards(128, 1).with_lease_memory_bytes(128);
        let engine = loom::sync::Arc::new(Engine::new(cfg, FakeClock::new(10_000_000)).unwrap());
        let key = hash_key(b"loom", b"sem-key");

        let e1 = loom::sync::Arc::clone(&engine);
        let e2 = loom::sync::Arc::clone(&engine);

        let t1 = loom::thread::spawn(move || e1.acquire_semaphore(key, 1, 500).unwrap());
        let t2 = loom::thread::spawn(move || e2.acquire_semaphore(key, 1, 500).unwrap());

        let d1 = t1.join().unwrap();
        let d2 = t2.join().unwrap();
        assert_eq!(
            u8::from(d1.allowed) + u8::from(d2.allowed),
            1,
            "exactly 1 of 2 concurrent threads must acquire max_concurrency=1 semaphore"
        );
        let winner_lease = if d1.allowed { d1.lease_id } else { d2.lease_id };
        assert_eq!(
            engine.release_semaphore(key, winner_lease).unwrap().outcome,
            LeaseOutcome::Applied
        );
        assert!(engine.acquire_semaphore(key, 1, 500).unwrap().allowed);
    });
}

#[cfg(loom)]
#[test]
fn loom_bundle_concurrent_race_compensating_rollback() {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(2);
    builder.check(|| {
        let cfg = EngineConfig::with_bytes_and_shards(256, 1);
        let engine = loom::sync::Arc::new(Engine::new(cfg, FakeClock::new(10_000_000)).unwrap());
        let k1 = hash_key(b"loom", b"rule-1");
        let k2 = hash_key(b"loom", b"rule-2");
        let rules = [
            BundleRule::SlidingWindow {
                key_hash: k1,
                params: SlidingWindowParams::new(2, 10_000, 1).unwrap(),
            },
            BundleRule::SlidingWindow {
                key_hash: k2,
                params: SlidingWindowParams::new(1, 10_000, 1).unwrap(),
            },
        ];

        let e1 = loom::sync::Arc::clone(&engine);
        let e2 = loom::sync::Arc::clone(&engine);

        let t1 = loom::thread::spawn(move || e1.check_bundle(&rules).unwrap().allowed);
        let t2 = loom::thread::spawn(move || e2.check_bundle(&rules).unwrap().allowed);

        let a1 = t1.join().unwrap();
        let a2 = t2.join().unwrap();
        assert_eq!(
            u8::from(a1) + u8::from(a2),
            1,
            "exactly 1 bundle must win the shared limit=1 rule"
        );
        // After the losing thread completes compensating rollback, k1 must have consumed exactly 1!
        let k1_rem = engine
            .peek_sliding_window(k1, SlidingWindowParams::new(2, 10_000, 1).unwrap())
            .unwrap()
            .remaining;
        assert_eq!(
            k1_rem, 1,
            "compensating rollback must leave k1 with exactly 1 token consumed"
        );
    });
}
