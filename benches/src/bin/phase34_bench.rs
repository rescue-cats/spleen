#![forbid(unsafe_code)]
//! Phase 3 & Phase 4 end-to-end load generator benchmarking:
//! - Phase 3: Binary `OP_MULTI_CHECK` (4-rule atomic bundles), two-phase `OP_RESERVE`/`OP_SETTLE`,
//!   concurrency `OP_ACQUIRE`/`OP_RELEASE` semaphores, and Envoy RLS v3 gRPC (`ShouldRateLimit`).
//! - Phase 4: Multi-node SWIM/Maglev strict 1-hop forwarding, hot-key strict forwarding vs.
//!   Adaptive Token Leasing, and Eventual Delta-CRDT UDP replication.

use spleen_cluster::{MaglevRing, PeerInfo};
use spleen_engine::{hash_bytes, hash_key};
use spleen_proto::binary::{
    self, AcquireRequest, CheckRequest, FLAG_SLIDING_WINDOW, LEASE_RESPONSE_LEN, MultiCheckRule,
    RESPONSE_LEN, ReleaseRequest, ReserveRequest, SettleRequest,
};
use spleen_proto::envoy::{
    QuotaMode, RateLimitDescriptor, RateLimitRequest, RateLimitServiceClient,
    rate_limit_descriptor::Entry,
};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::transport::Endpoint;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    MultiCheck,
    ReserveSettle,
    Semaphore,
    EnvoyGrpc,
    ClusterStrict,
    ClusterHotKey,
}

impl Mode {
    const fn label(self) -> &'static str {
        match self {
            Self::MultiCheck => "phase3-multi-check-4rules",
            Self::ReserveSettle => "phase3-reserve-settle",
            Self::Semaphore => "phase3-semaphore",
            Self::EnvoyGrpc => "phase3-envoy-grpc",
            Self::ClusterStrict => "phase4-cluster-strict",
            Self::ClusterHotKey => "phase4-cluster-hotkey",
        }
    }
}

struct Config {
    mode: Mode,
    addrs: Vec<String>,
    keys: u64,
    requests: u64,
    connections: usize,
    pipeline: usize,
    owner_node: String,
    ring_nodes: Vec<String>,
}

fn parse_args() -> Config {
    let mut mode = Mode::MultiCheck;
    let mut addrs = vec!["127.0.0.1:7379".to_string()];
    let mut keys = 100_000u64;
    let mut requests = 200_000u64;
    let mut connections = 16usize;
    let mut pipeline = 32usize;
    let mut owner_node = "node-3".to_string();
    let mut ring_nodes = vec![
        "node-1".to_string(),
        "node-2".to_string(),
        "node-3".to_string(),
    ];

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--mode" => {
                let v = args.next().expect("missing --mode value");
                mode = match v.as_str() {
                    "multi-check" => Mode::MultiCheck,
                    "reserve-settle" => Mode::ReserveSettle,
                    "semaphore" => Mode::Semaphore,
                    "envoy-grpc" => Mode::EnvoyGrpc,
                    "cluster-strict" => Mode::ClusterStrict,
                    "cluster-hotkey" => Mode::ClusterHotKey,
                    other => panic!("unknown mode: {other}"),
                };
            }
            "--addr" | "--addrs" => {
                let v = args.next().expect("missing --addrs value");
                addrs = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            "--keys" => keys = args.next().expect("missing --keys").parse().unwrap(),
            "--requests" => requests = args.next().expect("missing --requests").parse().unwrap(),
            "--connections" => {
                connections = args.next().expect("missing --connections").parse().unwrap();
            }
            "--pipeline" => pipeline = args.next().expect("missing --pipeline").parse().unwrap(),
            "--owner-node" => owner_node = args.next().expect("missing --owner-node"),
            "--ring-nodes" => {
                let v = args.next().expect("missing --ring-nodes");
                ring_nodes = v
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
            }
            other => panic!("unknown arg: {other}"),
        }
    }

    assert!(!addrs.is_empty(), "--addrs must not be empty");
    Config {
        mode,
        addrs,
        keys: keys.max(1),
        requests: requests.max(1),
        connections: connections.max(1),
        pipeline: pipeline.max(1),
        owner_node,
        ring_nodes,
    }
}

/// Finds a deterministic `key_hash` owned by `target_owner` in the Maglev ring of `ring_nodes`.
fn find_key_owned_by(ring_nodes: &[String], target_owner: &str) -> u64 {
    let dummy = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7379);
    let peers: Vec<PeerInfo> = ring_nodes
        .iter()
        .map(|id| PeerInfo {
            id: id.clone(),
            gossip_addr: dummy,
            peer_addr: dummy,
            crdt_addr: dummy,
        })
        .collect();
    let ring = MaglevRing::build(peers, 1);
    for i in 1u64..100_000 {
        let kh = hash_key(b"bench-hot", &i.to_le_bytes());
        if ring.owner(kh).is_some_and(|p| p.id == target_owner) {
            return kh;
        }
    }
    panic!("could not find key owned by {target_owner}");
}

async fn run_multi_check_worker(
    cid: usize,
    cfg: Arc<Config>,
    reqs_per_conn: u64,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let addr = &cfg.addrs[cid % cfg.addrs.len()];
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.set_nodelay(true).unwrap();

    let batches = (reqs_per_conn as usize).div_ceil(cfg.pipeline);
    let mut write_buf = Vec::with_capacity(cfg.pipeline * 140);
    let mut read_buf = vec![0u8; cfg.pipeline * RESPONSE_LEN];
    let mut latencies = Vec::with_capacity(batches);
    let mut seq = (cid as u64).wrapping_mul(reqs_per_conn);

    for b in 0..batches {
        write_buf.clear();
        for j in 0..cfg.pipeline {
            let k = (seq + j as u64) % cfg.keys;
            let rules = [
                MultiCheckRule {
                    key_hash: hash_key(b"ip", &k.to_le_bytes()),
                    limit: 1_000_000,
                    period_ms: 60_000,
                    burst: 1_000_000,
                    cost: 1,
                    flags: 0,
                },
                MultiCheckRule {
                    key_hash: hash_key(b"apikey", &(k & 1023).to_le_bytes()),
                    limit: 1_000_000,
                    period_ms: 60_000,
                    burst: 1_000_000,
                    cost: 1,
                    flags: FLAG_SLIDING_WINDOW,
                },
                MultiCheckRule {
                    key_hash: hash_key(b"tenant", &(k & 63).to_le_bytes()),
                    limit: 10_000_000,
                    period_ms: 60_000,
                    burst: 10_000_000,
                    cost: 1,
                    flags: 0,
                },
                MultiCheckRule {
                    key_hash: hash_key(b"global", b"edge"),
                    limit: 100_000_000,
                    period_ms: 60_000,
                    burst: 100_000_000,
                    cost: 1,
                    flags: FLAG_SLIDING_WINDOW,
                },
            ];
            binary::write_multi_check((b * cfg.pipeline + j) as u32, 0, &rules, &mut write_buf)
                .unwrap();
        }
        let t0 = Instant::now();
        stream.write_all(&write_buf).await.expect("write");
        stream.read_exact(&mut read_buf).await.expect("read");
        latencies.push(t0.elapsed().as_micros() as u64);
        seq = seq.wrapping_add(cfg.pipeline as u64);
        total_ops.fetch_add(cfg.pipeline as u64, Ordering::Relaxed);
    }
    latencies
}

async fn run_reserve_settle_worker(
    cid: usize,
    cfg: Arc<Config>,
    reqs_per_conn: u64,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let addr = &cfg.addrs[cid % cfg.addrs.len()];
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.set_nodelay(true).unwrap();

    let batches = (reqs_per_conn as usize).div_ceil(cfg.pipeline);
    let mut write_buf = Vec::with_capacity(cfg.pipeline * 40);
    let mut lease_buf = vec![0u8; cfg.pipeline * LEASE_RESPONSE_LEN];
    let mut settle_buf = vec![0u8; cfg.pipeline * RESPONSE_LEN];
    let mut key_hashes = vec![0u64; cfg.pipeline];
    let mut latencies = Vec::with_capacity(batches);
    let mut seq = (cid as u64).wrapping_mul(reqs_per_conn);

    for b in 0..batches {
        write_buf.clear();
        for (j, slot_kh) in key_hashes.iter_mut().enumerate().take(cfg.pipeline) {
            let k = (seq + j as u64) % cfg.keys;
            let kh = hash_key(b"llm", &k.to_le_bytes());
            *slot_kh = kh;
            let frame = binary::encode_reserve(
                (b * cfg.pipeline + j) as u32,
                0,
                ReserveRequest {
                    key_hash: kh,
                    limit: 1_000_000_000,
                    period_ms: 60_000,
                    burst: 1_000_000_000,
                    estimated_cost: 20,
                    ttl_ms: 5_000,
                },
            );
            write_buf.extend_from_slice(&frame);
        }
        let t0 = Instant::now();
        stream.write_all(&write_buf).await.expect("write reserve");
        stream.read_exact(&mut lease_buf).await.expect("read lease");

        write_buf.clear();
        for (j, &kh) in key_hashes.iter().enumerate().take(cfg.pipeline) {
            let off = j * LEASE_RESPONSE_LEN;
            let (lresp, _) =
                binary::decode_lease_response(&lease_buf[off..off + LEASE_RESPONSE_LEN])
                    .expect("decode lease");
            assert!(
                lresp.base.allowed && lresp.lease_id != 0,
                "reserve unexpectedly denied: {lresp:?}"
            );
            let frame = binary::encode_settle(
                (b * cfg.pipeline + j) as u32,
                SettleRequest {
                    key_hash: kh,
                    lease_id: lresp.lease_id,
                    actual_cost: 12,
                },
            );
            write_buf.extend_from_slice(&frame);
        }
        stream.write_all(&write_buf).await.expect("write settle");
        stream
            .read_exact(&mut settle_buf)
            .await
            .expect("read settle");
        latencies.push(t0.elapsed().as_micros() as u64);
        seq = seq.wrapping_add(cfg.pipeline as u64);
        total_ops.fetch_add(cfg.pipeline as u64, Ordering::Relaxed);
    }
    latencies
}

async fn run_semaphore_worker(
    cid: usize,
    cfg: Arc<Config>,
    reqs_per_conn: u64,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let addr = &cfg.addrs[cid % cfg.addrs.len()];
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.set_nodelay(true).unwrap();

    let batches = (reqs_per_conn as usize).div_ceil(cfg.pipeline);
    let mut write_buf = Vec::with_capacity(cfg.pipeline * 32);
    let mut lease_buf = vec![0u8; cfg.pipeline * LEASE_RESPONSE_LEN];
    let mut rel_buf = vec![0u8; cfg.pipeline * RESPONSE_LEN];
    let mut key_hashes = vec![0u64; cfg.pipeline];
    let mut latencies = Vec::with_capacity(batches);
    let mut seq = (cid as u64).wrapping_mul(reqs_per_conn);
    let max_conc = u32::try_from((cfg.connections * cfg.pipeline).max(64)).unwrap_or(1024);

    for b in 0..batches {
        write_buf.clear();
        for (j, slot_kh) in key_hashes.iter_mut().enumerate().take(cfg.pipeline) {
            let k = (seq + j as u64) % cfg.keys;
            let kh = hash_key(b"sem", &k.to_le_bytes());
            *slot_kh = kh;
            let frame = binary::encode_acquire(
                (b * cfg.pipeline + j) as u32,
                AcquireRequest {
                    key_hash: kh,
                    max_concurrency: max_conc,
                    lease_ttl_ms: 5_000,
                },
            );
            write_buf.extend_from_slice(&frame);
        }
        let t0 = Instant::now();
        stream.write_all(&write_buf).await.expect("write acquire");
        stream.read_exact(&mut lease_buf).await.expect("read lease");

        write_buf.clear();
        for (j, &kh) in key_hashes.iter().enumerate().take(cfg.pipeline) {
            let off = j * LEASE_RESPONSE_LEN;
            let (lresp, _) =
                binary::decode_lease_response(&lease_buf[off..off + LEASE_RESPONSE_LEN])
                    .expect("decode lease");
            assert!(
                lresp.base.allowed && lresp.lease_id != 0,
                "acquire unexpectedly denied: {lresp:?}"
            );
            let frame = binary::encode_release(
                (b * cfg.pipeline + j) as u32,
                ReleaseRequest {
                    key_hash: kh,
                    lease_id: lresp.lease_id,
                },
            );
            write_buf.extend_from_slice(&frame);
        }
        stream.write_all(&write_buf).await.expect("write release");
        stream.read_exact(&mut rel_buf).await.expect("read release");
        latencies.push(t0.elapsed().as_micros() as u64);
        seq = seq.wrapping_add(cfg.pipeline as u64);
        total_ops.fetch_add(cfg.pipeline as u64, Ordering::Relaxed);
    }
    latencies
}

async fn run_envoy_grpc_worker(
    cid: usize,
    cfg: Arc<Config>,
    reqs_per_conn: u64,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let raw_addr = &cfg.addrs[cid % cfg.addrs.len()];
    let uri = if raw_addr.starts_with("http://") || raw_addr.starts_with("https://") {
        raw_addr.clone()
    } else {
        format!("http://{raw_addr}")
    };
    let channel = Endpoint::from_shared(uri)
        .expect("endpoint")
        .tcp_nodelay(true)
        .connect()
        .await
        .expect("grpc connect");

    // Multiplex `cfg.pipeline` concurrent HTTP/2 streams per TCP channel (mirrors Envoy RLS pools).
    let streams = cfg.pipeline;
    let reqs_per_stream = reqs_per_conn.div_ceil(streams as u64);
    let mut stream_handles = Vec::with_capacity(streams);

    for sid in 0..streams {
        let mut client = RateLimitServiceClient::new(channel.clone());
        let keys = cfg.keys;
        let ops_c = Arc::clone(&total_ops);
        let mut seq = (cid as u64)
            .wrapping_mul(reqs_per_conn)
            .wrapping_add((sid as u64).wrapping_mul(reqs_per_stream));

        stream_handles.push(tokio::spawn(async move {
            let count = reqs_per_stream as usize;
            let mut latencies = Vec::with_capacity(count);
            for _ in 0..count {
                let k = seq % keys;
                let req = RateLimitRequest {
                    domain: "bench_api".to_string(),
                    descriptors: vec![
                        RateLimitDescriptor {
                            entries: vec![Entry {
                                key: "route_limit".to_string(),
                                value: "public_api".to_string(),
                            }],
                            limit: None,
                            hits_addend: None,
                            is_negative_hits: false,
                        },
                        RateLimitDescriptor {
                            entries: vec![Entry {
                                key: "api_key".to_string(),
                                value: format!("k-{k}"),
                            }],
                            limit: None,
                            hits_addend: None,
                            is_negative_hits: false,
                        },
                    ],
                    hits_addend: 1,
                    quota_mode: QuotaMode::CheckAndConsume as i32,
                };
                let t0 = Instant::now();
                let _resp = client
                    .should_rate_limit(req)
                    .await
                    .expect("should_rate_limit");
                latencies.push(t0.elapsed().as_micros() as u64);
                seq = seq.wrapping_add(1);
                ops_c.fetch_add(1, Ordering::Relaxed);
            }
            latencies
        }));
    }

    let mut all = Vec::with_capacity(reqs_per_conn as usize);
    for h in stream_handles {
        all.extend(h.await.unwrap());
    }
    all
}

async fn run_cluster_check_worker(
    cid: usize,
    cfg: Arc<Config>,
    fixed_hot_key: Option<u64>,
    reqs_per_conn: u64,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let addr = &cfg.addrs[cid % cfg.addrs.len()];
    let mut stream = TcpStream::connect(addr).await.expect("connect cluster");
    stream.set_nodelay(true).unwrap();

    // Warm hot-key sketch promotion before timing so steady-state lease hits are measured.
    if let Some(hot_kh) = fixed_hot_key {
        let mut warm_buf = Vec::with_capacity(32 * 32);
        let mut warm_resp = vec![0u8; 32 * RESPONSE_LEN];
        for i in 0..32u32 {
            warm_buf.extend_from_slice(&binary::encode_check(
                i,
                0,
                CheckRequest {
                    key_hash: hot_kh,
                    limit: 1_000_000_000,
                    period_ms: 60_000,
                    burst: 1_000_000_000,
                    cost: 1,
                },
            ));
        }
        stream.write_all(&warm_buf).await.expect("warm write");
        stream.read_exact(&mut warm_resp).await.expect("warm read");
    }

    let batches = (reqs_per_conn as usize).div_ceil(cfg.pipeline);
    let mut write_buf = Vec::with_capacity(cfg.pipeline * 32);
    let mut read_buf = vec![0u8; cfg.pipeline * RESPONSE_LEN];
    let mut latencies = Vec::with_capacity(batches);
    let mut seq = (cid as u64).wrapping_mul(reqs_per_conn);

    for b in 0..batches {
        write_buf.clear();
        for j in 0..cfg.pipeline {
            let kh = fixed_hot_key.unwrap_or_else(|| {
                let key_id = (seq + j as u64) % cfg.keys;
                hash_bytes(&key_id.to_le_bytes())
            });
            let frame = binary::encode_check(
                (b * cfg.pipeline + j) as u32,
                0,
                CheckRequest {
                    key_hash: kh,
                    limit: 1_000_000_000,
                    period_ms: 60_000,
                    burst: 1_000_000_000,
                    cost: 1,
                },
            );
            write_buf.extend_from_slice(&frame);
        }
        let t0 = Instant::now();
        stream.write_all(&write_buf).await.expect("write check");
        stream.read_exact(&mut read_buf).await.expect("read check");
        latencies.push(t0.elapsed().as_micros() as u64);
        seq = seq.wrapping_add(cfg.pipeline as u64);
        total_ops.fetch_add(cfg.pipeline as u64, Ordering::Relaxed);
    }
    latencies
}

#[allow(clippy::cast_precision_loss)]
#[tokio::main]
async fn main() {
    let cfg = Arc::new(parse_args());
    let fixed_hot_key = if cfg.mode == Mode::ClusterHotKey {
        Some(find_key_owned_by(&cfg.ring_nodes, &cfg.owner_node))
    } else {
        None
    };

    let reqs_per_conn = cfg.requests.div_ceil(cfg.connections as u64);
    let total_ops = Arc::new(AtomicU64::new(0));

    let start = Instant::now();
    let mut handles = Vec::with_capacity(cfg.connections);

    for cid in 0..cfg.connections {
        let cfg_c = Arc::clone(&cfg);
        let ops_c = Arc::clone(&total_ops);
        let h =
            match cfg.mode {
                Mode::MultiCheck => {
                    tokio::spawn(run_multi_check_worker(cid, cfg_c, reqs_per_conn, ops_c))
                }
                Mode::ReserveSettle => {
                    tokio::spawn(run_reserve_settle_worker(cid, cfg_c, reqs_per_conn, ops_c))
                }
                Mode::Semaphore => {
                    tokio::spawn(run_semaphore_worker(cid, cfg_c, reqs_per_conn, ops_c))
                }
                Mode::EnvoyGrpc => {
                    tokio::spawn(run_envoy_grpc_worker(cid, cfg_c, reqs_per_conn, ops_c))
                }
                Mode::ClusterStrict | Mode::ClusterHotKey => tokio::spawn(
                    run_cluster_check_worker(cid, cfg_c, fixed_hot_key, reqs_per_conn, ops_c),
                ),
            };
        handles.push(h);
    }

    let mut all_latencies = Vec::new();
    for h in handles {
        all_latencies.extend(h.await.unwrap());
    }
    let elapsed = start.elapsed();
    all_latencies.sort_unstable();

    let ops = total_ops.load(Ordering::Relaxed);
    let throughput = ops as f64 / elapsed.as_secs_f64();
    let pct = |p: f64| -> u64 {
        if all_latencies.is_empty() {
            return 0;
        }
        let idx = ((all_latencies.len() as f64 - 1.0) * p) as usize;
        all_latencies[idx]
    };

    println!(
        "RESULT mode={} keys={} ops={ops} conns={} pipe={} elapsed_ms={:.1} throughput_ops_s={:.0} p50_us={} p99_us={} p999_us={}",
        cfg.mode.label(),
        if fixed_hot_key.is_some() { 1 } else { cfg.keys },
        cfg.connections,
        cfg.pipeline,
        elapsed.as_secs_f64() * 1000.0,
        throughput,
        pct(0.50),
        pct(0.99),
        pct(0.999),
    );
}
