#![forbid(unsafe_code)]

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use spleen_engine::{
    BundleRule, Engine, EngineConfig, GcraParams, KeyHasher, MonotonicClock, SlidingWindowParams,
    hash_key,
};
use spleen_proto::envoy::{RateLimitDescriptor, rate_limit_descriptor::Entry};
use spleen_proto::rules::{RuleSet, visit_canonical_key_parts};

fn bench_single_thread_gcra(c: &mut Criterion) {
    let engine = Engine::new(EngineConfig::with_memory_mb(16), MonotonicClock::new()).unwrap();
    let params = GcraParams::new(1_000_000, 1_000, 1_000_000, 1).unwrap();
    let key = hash_key(b"bench", b"hot-key");

    // Warm the slot so we measure steady-state hot-path latency.
    let _ = engine.check_gcra(key, params).unwrap();

    c.bench_function("gcra_single_thread_hot_key", |b| {
        b.iter(|| {
            black_box(
                engine
                    .check_gcra(black_box(key), black_box(params))
                    .unwrap(),
            )
        });
    });

    // Multi-key working set (4096 keys fitting in L2/slab).
    let keys: Vec<u64> = (0u64..4096)
        .map(|i| hash_key(b"bench", &i.to_le_bytes()))
        .collect();
    for &k in &keys {
        let _ = engine.check_gcra(k, params).unwrap();
    }
    let mut idx = 0usize;
    c.bench_function("gcra_single_thread_4k_keys", |b| {
        b.iter(|| {
            let k = keys[idx & 4095];
            idx = idx.wrapping_add(1);
            black_box(engine.check_gcra(black_box(k), black_box(params)).unwrap())
        });
    });
}

fn bench_single_thread_sliding_window(c: &mut Criterion) {
    let engine = Engine::new(EngineConfig::with_memory_mb(16), MonotonicClock::new()).unwrap();
    let params = SlidingWindowParams::new(1_000_000_000, 60_000, 1).unwrap();
    let key = hash_key(b"bench", b"sw-hot-key");
    let _ = engine.check_sliding_window(key, params).unwrap();

    c.bench_function("sliding_window_single_thread_hot_key", |b| {
        b.iter(|| {
            black_box(
                engine
                    .check_sliding_window(black_box(key), black_box(params))
                    .unwrap(),
            )
        });
    });
}

fn bench_phase3_reserve_settle(c: &mut Criterion) {
    let engine = Engine::new(
        EngineConfig::with_memory_mb(16).with_lease_memory_mb(16),
        MonotonicClock::new(),
    )
    .unwrap();

    let gcra_params = GcraParams::new(1_000_000_000, 60_000, 1_000_000_000, 20).unwrap();
    let gcra_key = hash_key(b"llm", b"tenant-gcra");
    let warm = engine.reserve_gcra(gcra_key, gcra_params, 5_000).unwrap();
    let _ = engine.settle(gcra_key, warm.lease_id, 12).unwrap();

    c.bench_function("phase3_reserve_settle_gcra_roundtrip", |b| {
        b.iter(|| {
            let r = engine
                .reserve_gcra(black_box(gcra_key), black_box(gcra_params), 5_000)
                .unwrap();
            let s = engine
                .settle(black_box(gcra_key), black_box(r.lease_id), black_box(12))
                .unwrap();
            black_box((r, s))
        });
    });

    let sw_params = SlidingWindowParams::new(1_000_000_000, 60_000, 20).unwrap();
    let sw_key = hash_key(b"llm", b"tenant-sw");
    let warm_sw = engine
        .reserve_sliding_window(sw_key, sw_params, 5_000)
        .unwrap();
    let _ = engine.settle(sw_key, warm_sw.lease_id, 12).unwrap();

    c.bench_function("phase3_reserve_settle_sw_roundtrip", |b| {
        b.iter(|| {
            let r = engine
                .reserve_sliding_window(black_box(sw_key), black_box(sw_params), 5_000)
                .unwrap();
            let s = engine
                .settle(black_box(sw_key), black_box(r.lease_id), black_box(12))
                .unwrap();
            black_box((r, s))
        });
    });
}

fn bench_phase3_semaphore(c: &mut Criterion) {
    let engine = Engine::new(
        EngineConfig::with_memory_mb(16).with_lease_memory_mb(16),
        MonotonicClock::new(),
    )
    .unwrap();

    let key = hash_key(b"sem", b"gpu-worker-pool");
    let warm = engine.acquire_semaphore(key, 64, 5_000).unwrap();
    let _ = engine.release_semaphore(key, warm.lease_id).unwrap();

    c.bench_function("phase3_semaphore_acquire_release_roundtrip", |b| {
        b.iter(|| {
            let acq = engine
                .acquire_semaphore(black_box(key), black_box(64), black_box(5_000))
                .unwrap();
            let rel = engine
                .release_semaphore(black_box(key), black_box(acq.lease_id))
                .unwrap();
            black_box((acq, rel))
        });
    });

    // Saturated semaphore measuring O(1) 128-bit min_expire_at_ms denial fast path.
    let sat_key = hash_key(b"sem", b"saturated-pool");
    for _ in 0..4 {
        let d = engine.acquire_semaphore(sat_key, 4, 60_000).unwrap();
        assert!(d.allowed);
    }

    c.bench_function("phase3_semaphore_saturated_fast_deny", |b| {
        b.iter(|| {
            let d = engine
                .acquire_semaphore(black_box(sat_key), black_box(4), black_box(60_000))
                .unwrap();
            debug_assert!(!d.allowed);
            black_box(d)
        });
    });
}

fn bench_phase3_bundles_and_rules(c: &mut Criterion) {
    let engine = Engine::new(EngineConfig::with_memory_mb(16), MonotonicClock::new()).unwrap();
    let gcra_hi = GcraParams::new(1_000_000_000, 60_000, 1_000_000_000, 1).unwrap();
    let sw_hi = SlidingWindowParams::new(1_000_000_000, 60_000, 1).unwrap();

    let rules_allow = [
        BundleRule::Gcra {
            key_hash: hash_key(b"ip", b"10.0.0.1"),
            params: gcra_hi,
        },
        BundleRule::SlidingWindow {
            key_hash: hash_key(b"api_key", b"sk-bench-1"),
            params: sw_hi,
        },
        BundleRule::Gcra {
            key_hash: hash_key(b"tenant", b"acme"),
            params: gcra_hi,
        },
        BundleRule::SlidingWindow {
            key_hash: hash_key(b"global", b"edge"),
            params: sw_hi,
        },
    ];
    let _ = engine.check_bundle(&rules_allow).unwrap();

    c.bench_function("phase3_bundle_4_rules_allowed", |b| {
        b.iter(|| black_box(engine.check_bundle(black_box(&rules_allow)).unwrap()));
    });

    // Exhaust rule #4 so Pass 1 read-only pre-check denies with zero mutations.
    let tight = GcraParams::new(1, 60_000, 1, 1).unwrap();
    let exhausted_key = hash_key(b"global", b"exhausted");
    let _ = engine.check_gcra(exhausted_key, tight).unwrap();
    let rules_deny = [
        rules_allow[0],
        rules_allow[1],
        rules_allow[2],
        BundleRule::Gcra {
            key_hash: exhausted_key,
            params: tight,
        },
    ];

    c.bench_function("phase3_bundle_4_rules_precheck_deny", |b| {
        b.iter(|| {
            let d = engine.check_bundle(black_box(&rules_deny)).unwrap();
            debug_assert!(!d.allowed);
            black_box(d)
        });
    });

    // Envoy YAML descriptor matcher benchmark.
    let yaml = r"
domain: edge_api
descriptors:
  - key: route_limit
    value: public_api
    rate_limit:
      unit: minute
      requests_per_unit: 10000
      burst: 10000
      algorithm: gcra
  - key: path
    value: /v1/chat
    descriptors:
      - key: user_id
        rate_limit:
          unit: minute
          requests_per_unit: 600
          algorithm: sliding_window
";
    let ruleset = RuleSet::from_yaml_str(yaml).unwrap();
    let descriptor = RateLimitDescriptor {
        entries: vec![
            Entry {
                key: "path".into(),
                value: "/v1/chat".into(),
            },
            Entry {
                key: "user_id".into(),
                value: "u-42".into(),
            },
        ],
        limit: None,
        hits_addend: None,
        is_negative_hits: false,
    };

    c.bench_function("phase3_envoy_rule_match_nested", |b| {
        b.iter(|| {
            black_box(
                ruleset
                    .match_descriptor(black_box("edge_api"), black_box(&descriptor))
                    .unwrap(),
            )
        });
    });

    c.bench_function("phase3_envoy_rule_match_and_hash", |b| {
        b.iter(|| {
            let matched = ruleset
                .match_descriptor(black_box("edge_api"), black_box(&descriptor))
                .unwrap();
            let mut hasher = KeyHasher::new();
            visit_canonical_key_parts(black_box("edge_api"), black_box(&descriptor), |c| {
                hasher.update(c);
            });
            black_box((matched, hasher.finish()))
        });
    });
}

criterion_group!(
    benches,
    bench_single_thread_gcra,
    bench_single_thread_sliding_window,
    bench_phase3_reserve_settle,
    bench_phase3_semaphore,
    bench_phase3_bundles_and_rules
);
criterion_main!(benches);
