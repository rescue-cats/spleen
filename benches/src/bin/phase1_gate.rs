#![forbid(unsafe_code)]
//! Phase 1 verification gate harness measuring:
//! 1. Single-threaded GCRA check latency (< 40 ns target)
//! 2. 8-core GCRA throughput (> 10M ops/sec target)
//! 3. Flat RSS at configured slab size under 10,000,000 unique keys

use spleen_engine::{Engine, EngineConfig, GcraParams, MonotonicClock, hash_key};
use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Instant;

fn read_rss_bytes() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").expect("read /proc/self/statm");
    let rss_pages: u64 = statm
        .split_whitespace()
        .nth(1)
        .expect("rss pages field")
        .parse()
        .expect("parse rss pages");
    // Standard Linux x86_64 page size is 4096 bytes.
    rss_pages * 4096
}

#[allow(clippy::cast_precision_loss)]
fn main() {
    println!("=== Spleen Phase 1 Verification Gates ===");

    // Gate 1: Single-threaded GCRA check (< 40 ns)
    {
        let engine = Engine::new(EngineConfig::with_memory_mb(16), MonotonicClock::new()).unwrap();
        let params = GcraParams::new(1_000_000_000, 1_000, 1_000_000_000, 1).unwrap();
        let key = hash_key(b"gate", b"single-thread");
        let _ = engine.check_gcra(key, params).unwrap();

        let iters = 10_000_000u64;
        let start = Instant::now();
        for _ in 0..iters {
            black_box(
                engine
                    .check_gcra(black_box(key), black_box(params))
                    .unwrap(),
            );
        }
        let elapsed = start.elapsed();
        let ns_per_op = elapsed.as_nanos() as f64 / iters as f64;
        println!(
            "[Gate 1] Single-threaded GCRA: {ns_per_op:.2} ns/op ({iters} ops in {elapsed:.2?}) [target < 40 ns]",
        );
        assert!(
            ns_per_op < 40.0,
            "Single-threaded GCRA exceeded 40 ns gate: {ns_per_op:.2} ns/op"
        );
    }

    // Gate 2: 8-core throughput (> 10M ops/sec)
    {
        let threads = 8usize;
        let engine =
            Arc::new(Engine::new(EngineConfig::with_memory_mb(64), MonotonicClock::new()).unwrap());
        let params = GcraParams::new(1_000_000_000, 1_000, 1_000_000_000, 1).unwrap();
        let ops_per_thread = 5_000_000u64;
        let barrier = Arc::new(Barrier::new(threads + 1));

        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let eng = Arc::clone(&engine);
            let bar = Arc::clone(&barrier);
            // Pre-compute 256 per-thread sharded keys so we measure multi-core slab throughput.
            let keys: Vec<u64> = (0u64..256)
                .map(|i| {
                    let mut raw = hash_key(b"mt", &((tid as u64) << 32 | i).to_le_bytes());
                    // Pin high bits to this thread's shard to exercise shard locality.
                    raw = (raw & 0x1FFF_FFFF_FFFF_FFFF) | ((tid as u64) << 61);
                    raw
                })
                .collect();
            for &k in &keys {
                let _ = eng.check_gcra(k, params).unwrap();
            }
            handles.push(thread::spawn(move || {
                bar.wait();
                for i in 0..ops_per_thread {
                    let k = keys[(i as usize) & 255];
                    black_box(eng.check_gcra(black_box(k), black_box(params)).unwrap());
                }
            }));
        }

        barrier.wait();
        let start = Instant::now();
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = start.elapsed();
        let total_ops = ops_per_thread * threads as u64;
        let ops_per_sec = total_ops as f64 / elapsed.as_secs_f64();
        println!(
            "[Gate 2] 8-core GCRA throughput: {:.2}M ops/sec ({total_ops} ops in {elapsed:.2?}) [target > 10M ops/sec]",
            ops_per_sec / 1_000_000.0,
        );
        assert!(
            ops_per_sec > 10_000_000.0,
            "8-core throughput below 10M ops/sec gate: {:.2}M ops/sec",
            ops_per_sec / 1_000_000.0
        );
    }

    // Gate 3: Flat RSS at configured slab size under 10,000,000 unique keys
    {
        let slab_mb = 64usize;
        let engine =
            Engine::new(EngineConfig::with_memory_mb(slab_mb), MonotonicClock::new()).unwrap();
        let rss_before = read_rss_bytes();
        let params = GcraParams::new(100, 60_000, 10, 1).unwrap();

        let unique_keys = 10_000_000u64;
        for i in 1..=unique_keys {
            // Fast bijection/mix simulating 10M unique pre-hashed keys with zero heap allocation.
            let kh = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i >> 17);
            black_box(engine.check_gcra(kh, params).unwrap());
        }
        let rss_after = read_rss_bytes();
        let rss_delta_kb = rss_after.saturating_sub(rss_before) / 1024;
        let stats = engine.stats();
        println!(
            "[Gate 3] 10M unique keys into {slab_mb} MiB slab (slots={}, evictions={}): RSS before={:.2} MiB, after={:.2} MiB, delta={rss_delta_kb} KiB",
            stats.total_slots,
            stats.evictions,
            rss_before as f64 / (1024.0 * 1024.0),
            rss_after as f64 / (1024.0 * 1024.0),
        );
        assert!(
            rss_delta_kb < 2048,
            "RSS grew unexpectedly by {rss_delta_kb} KiB under 10M unique keys"
        );
    }

    println!("ALL PHASE 1 GATES PASSED!");
}
