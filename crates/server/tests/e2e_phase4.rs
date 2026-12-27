#![forbid(unsafe_code)]
//! Phase 4 end-to-end cluster integration and fault-injection verification gates:
//! 1. 3-node and 5-node local cluster ring convergence on join, graceful leave, and hard crash.
//! 2. Strict-mode 1-hop consistent-hash forwarding accuracy across non-owner nodes.
//! 3. Fault-injection (15% packet loss, 50ms artificial RTT, simulated split-brain):
//!    - Strict mode routes accurately and recovers within SWIM failure-detection bounds.
//!    - Hot-key adaptive token leasing keeps local p99 < 1 ms even under 50 ms RTT and
//!      bounds total cluster overshoot within the configured lease margin.
//! 4. Opt-in Delta-CRDT PN-Counter UDP broadcasts (15ms flush) converging global counts.

use spleen_cluster::{ClusterConfig, DegradationMode, FaultInjector, HotKeyConfig, HotKeyMode};
use spleen_engine::hash_key;
use spleen_proto::binary::{self, BinaryResponse, CheckRequest, FLAG_SLIDING_WINDOW, RESPONSE_LEN};
use spleen_proto::envoy::{
    QuotaMode, RateLimitDescriptor, RateLimitRequest, RateLimitServiceClient, ResponseCode,
    rate_limit_descriptor::Entry,
};
use spleen_proto::rules::RuleSet;
use spleen_server::config::ServerConfig;
use spleen_server::{RunningServer, start_clustered_server};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn ephemeral_localhost() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn spawn_node(
    node_id: &str,
    seeds: Vec<SocketAddr>,
    hot_key: HotKeyConfig,
    degradation_mode: DegradationMode,
    faults: Arc<FaultInjector>,
) -> RunningServer {
    let srv_cfg = ServerConfig {
        memory_mb: 2,
        shards: Some(2),
        listen_addr: ephemeral_localhost(),
        metrics_addr: None,
        ..ServerConfig::default()
    };
    let mut cluster_cfg = ClusterConfig::new(node_id, ephemeral_localhost(), ephemeral_localhost());
    cluster_cfg.seeds = seeds;
    cluster_cfg.probe_interval_ms = 100;
    cluster_cfg.probe_timeout_ms = 160;
    cluster_cfg.suspect_timeout_ms = 800;
    cluster_cfg.indirect_checks = 2;
    cluster_cfg.batch_flush_us = 150;
    cluster_cfg.peer_rpc_timeout_ms = 200;
    cluster_cfg.degradation_mode = degradation_mode;
    cluster_cfg.hot_key = hot_key;

    start_clustered_server(&srv_cfg, cluster_cfg, faults)
        .await
        .expect("start clustered spleen node")
}

async fn wait_ring_size(nodes: &[&RunningServer], expected: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let mut all_match = true;
        let mut first_ids: Option<Vec<String>> = None;
        for node in nodes {
            let members = node.cluster.as_ref().unwrap().live_members();
            let ids: Vec<String> = members.into_iter().map(|m| m.id).collect();
            if ids.len() != expected {
                all_match = false;
                break;
            }
            if let Some(ref f) = first_ids {
                if f != &ids {
                    all_match = false;
                    break;
                }
            } else {
                first_ids = Some(ids);
            }
        }
        if all_match {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "cluster failed to converge to {expected} identical members within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn send_check(
    stream: &mut TcpStream,
    req_id: u32,
    flags: u8,
    req: CheckRequest,
) -> BinaryResponse {
    let frame = binary::encode_check(req_id, flags, req);
    stream.write_all(&frame).await.expect("write check");
    let mut rbuf = [0u8; RESPONSE_LEN];
    stream.read_exact(&mut rbuf).await.expect("read resp");
    binary::decode_response(&rbuf).expect("decode resp").0
}

fn find_key_owned_by(node: &RunningServer, target_owner: &str, salt: u64) -> u64 {
    let cluster = node.cluster.as_ref().unwrap();
    for i in 0..10_000u64 {
        let kh = hash_key(b"phase4", &(salt.wrapping_add(i)).to_le_bytes());
        if cluster.owner_of(kh).is_some_and(|p| p.id == target_owner) {
            return kh;
        }
    }
    panic!("failed to find key owned by {target_owner}");
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn e2e_3node_and_5node_swim_convergence_join_leave_crash() {
    let strict_hk = HotKeyConfig {
        mode: HotKeyMode::Disabled,
        ..HotKeyConfig::default()
    };

    // 1. Start a 3-node local cluster and verify ring convergence.
    let n1 = spawn_node(
        "node-1",
        vec![],
        strict_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;
    let seed = n1.cluster.as_ref().unwrap().gossip_addr();

    let n2 = spawn_node(
        "node-2",
        vec![seed],
        strict_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;
    let n3 = spawn_node(
        "node-3",
        vec![seed],
        strict_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;

    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(4)).await;

    // 2. Scale up to a 5-node cluster and verify full 5-node ring convergence.
    let n4 = spawn_node(
        "node-4",
        vec![seed],
        strict_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;
    let n5 = spawn_node(
        "node-5",
        vec![seed],
        strict_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;

    wait_ring_size(&[&n1, &n2, &n3, &n4, &n5], 5, Duration::from_secs(5)).await;

    // 3. Strict-mode 1-hop routing accuracy: pick a key owned by `node-5`, send 3 requests to
    //    `node-1` (non-owner) and 3 requests to `node-5` (owner) against limit=4 -> total allowed == 4!
    let key_on_n5 = find_key_owned_by(&n1, "node-5", 100);
    let check_req = CheckRequest {
        key_hash: key_on_n5,
        limit: 4,
        period_ms: 60_000,
        burst: 4,
        cost: 1,
    };
    let mut c1 = TcpStream::connect(n1.binary_addr).await.unwrap();
    c1.set_nodelay(true).unwrap();
    let mut c5 = TcpStream::connect(n5.binary_addr).await.unwrap();
    c5.set_nodelay(true).unwrap();

    let mut allowed = 0u32;
    for i in 0..3u32 {
        if send_check(&mut c1, i, FLAG_SLIDING_WINDOW, check_req)
            .await
            .allowed
        {
            allowed += 1;
        }
    }
    for i in 10..13u32 {
        if send_check(&mut c5, i, FLAG_SLIDING_WINDOW, check_req)
            .await
            .allowed
        {
            allowed += 1;
        }
    }
    assert_eq!(
        allowed, 4,
        "strict 1-hop forwarding from node-1 to owner node-5 must enforce exact cluster limit"
    );
    assert!(
        n1.cluster.as_ref().unwrap().stats().forwarded_requests >= 3,
        "node-1 must have forwarded requests to node-5"
    );

    // 4. Graceful leave of node-4 -> remaining 4 nodes converge immediately.
    n4.shutdown().await;
    wait_ring_size(&[&n1, &n2, &n3, &n5], 4, Duration::from_secs(4)).await;

    // 5. Hard crash of node-5 (no LEAVE broadcast) -> remaining 3 nodes detect within SWIM bounds.
    drop(c5);
    n5.crash_shutdown().await;
    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(5)).await;

    // Key previously owned by crashed node-5 now routes cleanly to its new surviving owner!
    let after_crash = send_check(&mut c1, 99, FLAG_SLIDING_WINDOW, check_req).await;
    assert!(
        after_crash.allowed,
        "requests for crashed node's key must seamlessly reroute to new Maglev owner"
    );

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn e2e_fault_injection_packet_loss_50ms_rtt_hot_key_leasing_and_split_brain() {
    let lease_margin = 10u32;
    let hk_cfg = HotKeyConfig {
        mode: HotKeyMode::AdaptiveLease,
        threshold_count: 4,
        sketch_window_ms: 2_000,
        lease_ttl_ms: 150,
        max_lease_tokens: lease_margin,
        crdt_flush_ms: 15,
    };

    let f1 = Arc::new(FaultInjector::new());
    let f2 = Arc::new(FaultInjector::new());
    let f3 = Arc::new(FaultInjector::new());

    let n1 = spawn_node(
        "node-1",
        vec![],
        hk_cfg.clone(),
        DegradationMode::LocalFallback,
        Arc::clone(&f1),
    )
    .await;
    let seed = n1.cluster.as_ref().unwrap().gossip_addr();

    let n2 = spawn_node(
        "node-2",
        vec![seed],
        hk_cfg.clone(),
        DegradationMode::LocalFallback,
        Arc::clone(&f2),
    )
    .await;
    let n3 = spawn_node(
        "node-3",
        vec![seed],
        hk_cfg.clone(),
        DegradationMode::LocalFallback,
        Arc::clone(&f3),
    )
    .await;

    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(4)).await;

    // -------------------------------------------------------------------------
    // Fault Phase A: 15% UDP packet loss + 50ms artificial RTT across all 3 nodes
    // -------------------------------------------------------------------------
    for f in [&f1, &f2, &f3] {
        f.set_packet_loss_pct(15);
        f.set_rtt_ms(50);
    }

    // Pick a hot key owned by `node-1` so `node-2` and `node-3` are BOTH non-owners!
    let hot_key = find_key_owned_by(&n1, "node-1", 50_000);
    let total_limit = 60u32;
    let req = CheckRequest {
        key_hash: hot_key,
        limit: total_limit,
        period_ms: 60_000,
        burst: total_limit,
        cost: 1,
    };

    let mut c2 = TcpStream::connect(n2.binary_addr).await.unwrap();
    c2.set_nodelay(true).unwrap();
    let mut c3 = TcpStream::connect(n3.binary_addr).await.unwrap();
    c3.set_nodelay(true).unwrap();

    // Warm up non-owner `node-2` past threshold_count=4 so it acquires a hot-key token lease.
    let mut total_allowed = 0u32;
    for i in 0..6u32 {
        let r = send_check(&mut c2, i, FLAG_SLIDING_WINDOW, req).await;
        if r.allowed {
            total_allowed += 1;
        }
    }

    // Now measure local hot-key latencies on `node-2` while 50ms artificial RTT is STILL ACTIVE!
    let mut leased_latencies_us: Vec<u128> = Vec::new();
    let mut local_hits_before = n2.cluster.as_ref().unwrap().stats().local_lease_hits;
    for i in 100..150u32 {
        let t0 = Instant::now();
        let r = send_check(&mut c2, i, FLAG_SLIDING_WINDOW, req).await;
        let elapsed_us = t0.elapsed().as_micros();
        let local_hits_now = n2.cluster.as_ref().unwrap().stats().local_lease_hits;
        if local_hits_now > local_hits_before {
            leased_latencies_us.push(elapsed_us);
            local_hits_before = local_hits_now;
        }
        if r.allowed {
            total_allowed += 1;
        }
    }

    // Drive `node-3` concurrently past exhaustion too to test cluster-wide overshoot bound!
    for i in 200..260u32 {
        let r = send_check(&mut c3, i, FLAG_SLIDING_WINDOW, req).await;
        if r.allowed {
            total_allowed += 1;
        }
    }

    assert!(
        !leased_latencies_us.is_empty(),
        "hot-key adaptive token leasing must serve requests locally on non-owner"
    );
    leased_latencies_us.sort_unstable();
    let p99_idx = ((leased_latencies_us.len() * 99) / 100).min(leased_latencies_us.len() - 1);
    let p99_us = leased_latencies_us[p99_idx];
    assert!(
        p99_us < 1_000,
        "local hot-key token lease p99 must be < 1 ms (1000 us) under 50ms RTT, observed {p99_us} us"
    );

    // Overshoot bound: owner grants tokens strictly out of its limit, so total allowed across
    // all nodes must be bounded within `limit + lease_margin * (N - 1)`.
    let max_allowed_with_margin = total_limit + lease_margin * 2;
    assert!(
        total_allowed >= total_limit.saturating_sub(lease_margin)
            && total_allowed <= max_allowed_with_margin,
        "cluster total_allowed={total_allowed} exceeded bounded lease margin (limit={total_limit}, max={max_allowed_with_margin})"
    );

    // -------------------------------------------------------------------------
    // Fault Phase B: Simulated Split-Brain Partition (`node-1` isolated from `{node-2, node-3}`)
    // -------------------------------------------------------------------------
    for f in [&f1, &f2, &f3] {
        f.set_packet_loss_pct(0);
        f.set_rtt_ms(0);
    }

    let n1_gossip = n1.cluster.as_ref().unwrap().gossip_addr();
    let n1_peer = n1.binary_addr;
    let n2_gossip = n2.cluster.as_ref().unwrap().gossip_addr();
    let n2_peer = n2.binary_addr;
    let n3_gossip = n3.cluster.as_ref().unwrap().gossip_addr();
    let n3_peer = n3.binary_addr;

    // Bidirectionally partition node-1 from node-2 and node-3.
    f1.block_peer(n2_gossip);
    f1.block_peer(n2_peer);
    f1.block_peer(n3_gossip);
    f1.block_peer(n3_peer);
    f2.block_peer(n1_gossip);
    f2.block_peer(n1_peer);
    f3.block_peer(n1_gossip);
    f3.block_peer(n1_peer);

    // Immediately during partition (before SWIM evicts node-1), a key owned by node-1 sent to node-2
    // must gracefully degrade via LocalFallback (never hang!) and record degraded_fallbacks >= 1.
    let split_key = find_key_owned_by(&n2, "node-1", 99_000);
    let split_req = CheckRequest {
        key_hash: split_key,
        limit: 9,
        period_ms: 60_000,
        burst: 9,
        cost: 1,
    };
    let degraded_resp = send_check(&mut c2, 500, FLAG_SLIDING_WINDOW, split_req).await;
    assert!(
        degraded_resp.allowed,
        "local-fallback degradation must serve scaled local quota during split-brain"
    );
    assert!(
        n2.cluster.as_ref().unwrap().stats().degraded_fallbacks >= 1,
        "degraded_fallbacks counter must increment during partition"
    );

    // Within SWIM failure-detection bounds, majority partition {node-2, node-3} converges to 2 members!
    wait_ring_size(&[&n2, &n3], 2, Duration::from_secs(4)).await;

    // Heal partition -> all 3 nodes re-converge automatically to 3-member ring!
    f1.clear_all();
    f2.clear_all();
    f3.clear_all();
    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(5)).await;

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}

#[tokio::test]
async fn e2e_eventual_delta_crdt_udp_replication() {
    let crdt_hk = HotKeyConfig {
        mode: HotKeyMode::EventualCrdt,
        crdt_flush_ms: 15,
        ..HotKeyConfig::default()
    };

    let n1 = spawn_node(
        "crdt-1",
        vec![],
        crdt_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;
    let seed = n1.cluster.as_ref().unwrap().gossip_addr();

    let n2 = spawn_node(
        "crdt-2",
        vec![seed],
        crdt_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;
    let n3 = spawn_node(
        "crdt-3",
        vec![seed],
        crdt_hk.clone(),
        DegradationMode::LocalFallback,
        Arc::new(FaultInjector::new()),
    )
    .await;

    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(4)).await;

    let mut c1 = TcpStream::connect(n1.binary_addr).await.unwrap();
    let mut c2 = TcpStream::connect(n2.binary_addr).await.unwrap();
    let mut c3 = TcpStream::connect(n3.binary_addr).await.unwrap();
    for c in [&c1, &c2, &c3] {
        c.set_nodelay(true).unwrap();
    }

    let global_key = hash_key(b"crdt", b"global-hot-endpoint");
    let req = CheckRequest {
        key_hash: global_key,
        limit: 15,
        period_ms: 60_000,
        burst: 15,
        cost: 1,
    };

    // Consume 5 tokens on each of the 3 nodes (15 total = exact limit).
    for i in 0..5u32 {
        assert!(
            send_check(&mut c1, i, FLAG_SLIDING_WINDOW, req)
                .await
                .allowed
        );
        assert!(
            send_check(&mut c2, i, FLAG_SLIDING_WINDOW, req)
                .await
                .allowed
        );
        assert!(
            send_check(&mut c3, i, FLAG_SLIDING_WINDOW, req)
                .await
                .allowed
        );
    }

    // Wait ~120ms for 15ms UDP Delta-CRDT PN-Counter broadcasts to propagate across all 3 peers.
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Now all 3 nodes must observe total count == 15 and deny subsequent requests locally!
    let r1 = send_check(&mut c1, 50, FLAG_SLIDING_WINDOW, req).await;
    let r2 = send_check(&mut c2, 51, FLAG_SLIDING_WINDOW, req).await;
    let r3 = send_check(&mut c3, 52, FLAG_SLIDING_WINDOW, req).await;
    assert!(!r1.allowed, "node-1 must enforce merged CRDT global limit");
    assert!(!r2.allowed, "node-2 must enforce merged CRDT global limit");
    assert!(!r3.allowed, "node-3 must enforce merged CRDT global limit");
    assert!(n1.cluster.as_ref().unwrap().stats().crdt_requests >= 6);

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}

/// Spawns a clustered node with Envoy RLS v3 gRPC enabled and preloaded `rules`.
async fn spawn_grpc_cluster_node(
    node_id: &str,
    seeds: Vec<SocketAddr>,
    rules: &RuleSet,
) -> RunningServer {
    let srv_cfg = ServerConfig {
        memory_mb: 2,
        shards: Some(2),
        listen_addr: ephemeral_localhost(),
        grpc_addr: Some(ephemeral_localhost()),
        metrics_addr: None,
        ..ServerConfig::default()
    };
    let mut cluster_cfg = ClusterConfig::new(node_id, ephemeral_localhost(), ephemeral_localhost());
    cluster_cfg.seeds = seeds;
    cluster_cfg.probe_interval_ms = 100;
    cluster_cfg.probe_timeout_ms = 160;
    cluster_cfg.suspect_timeout_ms = 800;
    cluster_cfg.batch_flush_us = 150;
    cluster_cfg.hot_key = HotKeyConfig {
        mode: HotKeyMode::Disabled,
        ..HotKeyConfig::default()
    };
    let srv = start_clustered_server(&srv_cfg, cluster_cfg, Arc::new(FaultInjector::new()))
        .await
        .expect("start clustered grpc node");
    srv.rules.store(Arc::new(rules.clone()));
    srv
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn e2e_clustered_envoy_rls_v3_forwarding_rollback_and_modes() {
    let yaml = r"
domain: cluster_api
descriptors:
  - key: route_limit
    value: public_api
    rate_limit:
      name: public_api_global
      unit: minute
      requests_per_unit: 3
      burst: 3
      algorithm: gcra
  - key: api_key
    rate_limit:
      name: per_api_key
      unit: minute
      requests_per_unit: 2
      burst: 2
      algorithm: sliding_window
";
    let rules = RuleSet::from_yaml_str(yaml).unwrap();

    let n1 = spawn_grpc_cluster_node("node-1", vec![], &rules).await;
    let seed = n1.cluster.as_ref().unwrap().gossip_addr();
    let n2 = spawn_grpc_cluster_node("node-2", vec![seed], &rules).await;
    let n3 = spawn_grpc_cluster_node("node-3", vec![seed], &rules).await;

    wait_ring_size(&[&n1, &n2, &n3], 3, Duration::from_secs(4)).await;

    let connect_grpc = |addr: SocketAddr| async move {
        let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        RateLimitServiceClient::new(ch)
    };
    let mut g1 = connect_grpc(n1.grpc_addr.unwrap()).await;
    let mut g2 = connect_grpc(n2.grpc_addr.unwrap()).await;
    let mut g3 = connect_grpc(n3.grpc_addr.unwrap()).await;

    let make_req = |api_key: &str, mode: QuotaMode, neg: bool| RateLimitRequest {
        domain: "cluster_api".to_string(),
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
                    value: api_key.to_string(),
                }],
                limit: None,
                hits_addend: None,
                is_negative_hits: neg,
            },
        ],
        hits_addend: 1,
        quota_mode: mode as i32,
    };

    // 1. Cross-node strict quota enforcement: send req 1 to node-1, req 2 to node-2, req 3 to node-3.
    let r1 = g1
        .should_rate_limit(make_req("key-alpha", QuotaMode::CheckAndConsume, false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r1.overall_code, ResponseCode::Ok as i32);

    let r2 = g2
        .should_rate_limit(make_req("key-alpha", QuotaMode::CheckAndConsume, false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r2.overall_code, ResponseCode::Ok as i32);

    // Req 3 on node-3 must be denied because key-alpha (limit 2) is exhausted cluster-wide,
    // AND Pass 1 pre-check must NOT charge `public_api` (which still has 1/3 remaining)!
    let r3 = g3
        .should_rate_limit(make_req("key-alpha", QuotaMode::CheckAndConsume, false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r3.overall_code, ResponseCode::OverLimit as i32);

    // 2. Distributed rollback / zero-mutation proof: `key-beta` on node-1 must STILL succeed (public_api 3/3).
    let r4 = g1
        .should_rate_limit(make_req("key-beta", QuotaMode::CheckAndConsume, false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        r4.overall_code,
        ResponseCode::Ok as i32,
        "public_api must not have been charged when key-alpha denied"
    );

    // 3. `QuotaMode::Check` (peek) on node-2 observes OverLimit (public_api exhausted 3/3) without mutating.
    let r5 = g2
        .should_rate_limit(make_req("key-gamma", QuotaMode::Check, false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r5.overall_code, ResponseCode::OverLimit as i32);

    // 4. `is_negative_hits` refund on node-3 refunds 1 token on key-alpha across the cluster,
    // so a single-descriptor `api_key=key-alpha` Check on node-1 observes remaining >= 1!
    let refund_req = RateLimitRequest {
        domain: "cluster_api".to_string(),
        descriptors: vec![RateLimitDescriptor {
            entries: vec![Entry {
                key: "api_key".to_string(),
                value: "key-alpha".to_string(),
            }],
            limit: None,
            hits_addend: None,
            is_negative_hits: true,
        }],
        hits_addend: 1,
        quota_mode: QuotaMode::CheckAndConsume as i32,
    };
    let ref_resp = g3.should_rate_limit(refund_req).await.unwrap().into_inner();
    assert_eq!(ref_resp.overall_code, ResponseCode::Ok as i32);

    let check_alpha = RateLimitRequest {
        domain: "cluster_api".to_string(),
        descriptors: vec![RateLimitDescriptor {
            entries: vec![Entry {
                key: "api_key".to_string(),
                value: "key-alpha".to_string(),
            }],
            limit: None,
            hits_addend: None,
            is_negative_hits: false,
        }],
        hits_addend: 1,
        quota_mode: QuotaMode::Check as i32,
    };
    let peek_after_refund = g1
        .should_rate_limit(check_alpha)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(peek_after_refund.overall_code, ResponseCode::Ok as i32);
    assert!(peek_after_refund.statuses[0].limit_remaining >= 1);

    // Confirm peer forwarding occurred across the 3-node cluster.
    let total_forwarded = n1.cluster.as_ref().unwrap().stats().forwarded_requests
        + n2.cluster.as_ref().unwrap().stats().forwarded_requests
        + n3.cluster.as_ref().unwrap().stats().forwarded_requests;
    assert!(
        total_forwarded > 0,
        "expected clustered Envoy RLS v3 requests to forward across peers"
    );

    n3.shutdown().await;
    n2.shutdown().await;
    n1.shutdown().await;
}
