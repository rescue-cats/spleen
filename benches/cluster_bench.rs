#![forbid(unsafe_code)]

use arc_swap::ArcSwap;
use criterion::{Criterion, black_box, criterion_group, criterion_main};
use spleen_cluster::{
    DeltaCrdtStore, FaultInjector, HeavyHitterSketch, LeaseConsumeOutcome, MaglevRing, PeerInfo,
    TokenLeaseCache,
};
use spleen_engine::hash_key;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

fn make_peers(n: usize) -> Vec<PeerInfo> {
    (0..n)
        .map(|i| {
            let port = 7000 + (i as u16);
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            PeerInfo {
                id: format!("node-{i:03}"),
                gossip_addr: addr,
                peer_addr: addr,
                crdt_addr: addr,
            }
        })
        .collect()
}

fn bench_phase4_maglev(c: &mut Criterion) {
    let peers5 = make_peers(5);
    let peers50 = make_peers(50);
    let ring5 = MaglevRing::build(peers5.clone(), 1);
    let ring50 = MaglevRing::build(peers50.clone(), 1);
    let keys: Vec<u64> = (0u64..4096)
        .map(|i| hash_key(b"maglev", &i.to_le_bytes()))
        .collect();

    let mut idx5 = 0usize;
    c.bench_function("phase4_maglev_owner_lookup_5_nodes", |b| {
        b.iter(|| {
            let k = keys[idx5 & 4095];
            idx5 = idx5.wrapping_add(1);
            black_box(ring5.owner(black_box(k)).unwrap().id.as_str())
        });
    });

    let mut idx50 = 0usize;
    c.bench_function("phase4_maglev_owner_lookup_50_nodes", |b| {
        b.iter(|| {
            let k = keys[idx50 & 4095];
            idx50 = idx50.wrapping_add(1);
            black_box(ring50.owner(black_box(k)).unwrap().id.as_str())
        });
    });

    c.bench_function("phase4_maglev_ring_rebuild_5_nodes", |b| {
        b.iter(|| black_box(MaglevRing::build(black_box(peers5.clone()), 1)));
    });

    c.bench_function("phase4_maglev_ring_rebuild_50_nodes", |b| {
        b.iter(|| black_box(MaglevRing::build(black_box(peers50.clone()), 1)));
    });
}

fn bench_phase4_hotkey_data_plane(c: &mut Criterion) {
    let sketch = HeavyHitterSketch::new(20, 1_000);
    let keys: Vec<u64> = (0u64..4096)
        .map(|i| hash_key(b"cms", &i.to_le_bytes()))
        .collect();
    let _ = sketch.record(keys[0], 1, 100);

    let mut idx = 0usize;
    c.bench_function("phase4_heavy_hitter_sketch_record_4k", |b| {
        b.iter(|| {
            let k = keys[idx & 4095];
            idx = idx.wrapping_add(1);
            black_box(sketch.record(black_box(k), 1, 100))
        });
    });

    let cache = TokenLeaseCache::new();
    let hot_key = hash_key(b"hotkey", b"viral-key");
    cache.install_grant(hot_key, u32::MAX / 2, u64::MAX, 1_000, 100);

    c.bench_function("phase4_token_lease_cache_hit", |b| {
        b.iter(|| {
            let out = cache.try_consume(black_box(hot_key), 1, 150);
            if matches!(out, LeaseConsumeOutcome::Miss) {
                cache.install_grant(hot_key, u32::MAX / 2, u64::MAX, 1_000, 100);
            }
            black_box(out)
        });
    });
}

fn bench_phase4_crdt_data_plane(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ring = Arc::new(ArcSwap::from_pointee(MaglevRing::empty()));
    let faults = Arc::new(FaultInjector::new());
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let store = rt
        .block_on(DeltaCrdtStore::start(
            "bench-node".to_string(),
            bind_addr,
            250,
            ring,
            faults,
        ))
        .unwrap();

    let hot_key = hash_key(b"crdt", b"global-key");
    let _ = store.check_and_increment(hot_key, u32::MAX, 60_000, 1, 100);

    c.bench_function("phase4_crdt_check_and_increment_hot_key", |b| {
        b.iter(|| {
            black_box(store.check_and_increment(
                black_box(hot_key),
                black_box(u32::MAX),
                black_box(60_000),
                black_box(1),
                black_box(100),
            ))
        });
    });

    rt.block_on(store.shutdown());
}

criterion_group!(
    benches,
    bench_phase4_maglev,
    bench_phase4_hotkey_data_plane,
    bench_phase4_crdt_data_plane
);
criterion_main!(benches);
