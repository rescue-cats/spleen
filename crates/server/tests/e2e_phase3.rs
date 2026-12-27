#![forbid(unsafe_code)]
//! End-to-end Phase 3 integration tests:
//! - Binary `RESERVE` / `SETTLE` (refund, overage, idempotency, TTL expiry)
//! - Binary `ACQUIRE` / `RELEASE` + automatic leaked-lease reclamation
//! - Binary `MULTI_CHECK` atomic rollback on rule denial
//! - Envoy RLS v3 gRPC `ShouldRateLimit` (`CHECK_AND_CONSUME`, `CHECK`, `CONSUME`, `hits_addend`,
//!   multi-descriptor atomic rollback, inline `RateLimitOverride`)
//! - Live YAML rules hot-reloading via `ArcSwap` (plus malformed-YAML rejection safety)

use spleen_engine::hash_key;
use spleen_proto::binary::{
    AcquireRequest, CheckRequest, FLAG_PEEK, FLAG_SLIDING_WINDOW, LEASE_RESPONSE_LEN,
    MultiCheckRule, RESP_FLAG_ALREADY_FINALIZED, RESP_FLAG_EXPIRED, RESPONSE_LEN, ReleaseRequest,
    ReserveRequest, SettleRequest, decode_lease_response, decode_response, encode_acquire,
    encode_check, encode_release, encode_reserve, encode_settle, write_multi_check,
};
use spleen_proto::envoy::{
    QuotaMode, RateLimitDescriptor, RateLimitRequest, RateLimitServiceClient, RateLimitUnit,
    ResponseCode,
    rate_limit_descriptor::{Entry, RateLimitOverride},
};
use spleen_server::config::ServerConfig;
use spleen_server::start_server;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::transport::Endpoint;

fn localhost_ephemeral() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn e2e_binary_reserve_settle_semaphore_and_multi_check() {
    let cfg = ServerConfig {
        memory_mb: 2,
        lease_memory_mb: 1,
        shards: Some(2),
        listen_addr: localhost_ephemeral(),
        metrics_addr: None,
        ..ServerConfig::default()
    };
    let srv = start_server(&cfg).expect("start phase3 server");
    let mut stream = TcpStream::connect(srv.binary_addr).await.unwrap();
    stream.set_nodelay(true).unwrap();

    // 1. RESERVE 40 tokens out of 100 -> SETTLE actual 10 (refund 30) -> verify remaining = 90.
    let key = hash_key(b"llm", b"org-a");
    let reserve_frame = encode_reserve(
        1,
        0,
        ReserveRequest {
            key_hash: key,
            limit: 100,
            period_ms: 60_000,
            burst: 100,
            estimated_cost: 40,
            ttl_ms: 5_000,
        },
    );
    stream.write_all(&reserve_frame).await.unwrap();
    let mut lbuf = [0u8; LEASE_RESPONSE_LEN];
    stream.read_exact(&mut lbuf).await.unwrap();
    let (lresp, _) = decode_lease_response(&lbuf).unwrap();
    assert!(lresp.base.allowed);
    assert_eq!(lresp.base.req_id, 1);
    assert_eq!(lresp.base.remaining, 60);
    assert_ne!(lresp.lease_id, 0);

    let settle_frame = encode_settle(
        2,
        SettleRequest {
            key_hash: key,
            lease_id: lresp.lease_id,
            actual_cost: 10,
        },
    );
    stream.write_all(&settle_frame).await.unwrap();
    let mut rbuf = [0u8; RESPONSE_LEN];
    stream.read_exact(&mut rbuf).await.unwrap();
    let (sresp, _) = decode_response(&rbuf).unwrap();
    assert!(sresp.allowed);
    assert_eq!(sresp.flags, 0);

    // Duplicate SETTLE is idempotent.
    stream.write_all(&settle_frame).await.unwrap();
    stream.read_exact(&mut rbuf).await.unwrap();
    let (sresp2, _) = decode_response(&rbuf).unwrap();
    assert!(sresp2.allowed);
    assert_ne!(sresp2.flags & RESP_FLAG_ALREADY_FINALIZED, 0);

    // Peek confirms remaining = 90.
    let peek_frame = encode_check(
        3,
        FLAG_PEEK,
        CheckRequest {
            key_hash: key,
            limit: 100,
            period_ms: 60_000,
            burst: 100,
            cost: 1,
        },
    );
    stream.write_all(&peek_frame).await.unwrap();
    stream.read_exact(&mut rbuf).await.unwrap();
    let (presp, _) = decode_response(&rbuf).unwrap();
    assert_eq!(presp.remaining, 90);

    // Unsettled short-TTL reservation expires cleanly.
    let short_res = encode_reserve(
        4,
        FLAG_SLIDING_WINDOW,
        ReserveRequest {
            key_hash: hash_key(b"llm-exp", b"org-b"),
            limit: 50,
            period_ms: 60_000,
            burst: 50,
            estimated_cost: 20,
            ttl_ms: 40,
        },
    );
    stream.write_all(&short_res).await.unwrap();
    stream.read_exact(&mut lbuf).await.unwrap();
    let (short_lresp, _) = decode_lease_response(&lbuf).unwrap();
    assert!(short_lresp.base.allowed);

    tokio::time::sleep(Duration::from_millis(80)).await;
    let late_settle = encode_settle(
        5,
        SettleRequest {
            key_hash: hash_key(b"llm-exp", b"org-b"),
            lease_id: short_lresp.lease_id,
            actual_cost: 5,
        },
    );
    stream.write_all(&late_settle).await.unwrap();
    stream.read_exact(&mut rbuf).await.unwrap();
    let (late_resp, _) = decode_response(&rbuf).unwrap();
    assert!(!late_resp.allowed);
    assert_ne!(late_resp.flags & RESP_FLAG_EXPIRED, 0);

    // 2. Concurrency Semaphore ACQUIRE / RELEASE + automatic reclamation after TTL.
    let sem_key = hash_key(b"sem", b"worker-pool");
    let acq_req = encode_acquire(
        10,
        AcquireRequest {
            key_hash: sem_key,
            max_concurrency: 1,
            lease_ttl_ms: 60,
        },
    );
    stream.write_all(&acq_req).await.unwrap();
    stream.read_exact(&mut lbuf).await.unwrap();
    let (a1, _) = decode_lease_response(&lbuf).unwrap();
    assert!(a1.base.allowed);
    assert_ne!(a1.lease_id, 0);

    // Second acquire denied immediately while lease is active.
    stream.write_all(&acq_req).await.unwrap();
    stream.read_exact(&mut lbuf).await.unwrap();
    let (a2, _) = decode_lease_response(&lbuf).unwrap();
    assert!(!a2.base.allowed);
    assert_eq!(a2.lease_id, 0);

    // Simulate crashed worker (no RELEASE) -> wait > 60ms -> next ACQUIRE automatically reclaims!
    tokio::time::sleep(Duration::from_millis(90)).await;
    stream.write_all(&acq_req).await.unwrap();
    stream.read_exact(&mut lbuf).await.unwrap();
    let (a3, _) = decode_lease_response(&lbuf).unwrap();
    assert!(a3.base.allowed, "crashed worker lease must be reclaimed");

    // Release a3 cleanly.
    let rel_req = encode_release(
        11,
        ReleaseRequest {
            key_hash: sem_key,
            lease_id: a3.lease_id,
        },
    );
    stream.write_all(&rel_req).await.unwrap();
    stream.read_exact(&mut rbuf).await.unwrap();
    let (rel_resp, _) = decode_response(&rbuf).unwrap();
    assert!(rel_resp.allowed);

    // 3. Atomic MULTI_CHECK: rule #2 denies -> rule #1 stays untouched!
    let k_ip = hash_key(b"bundle", b"ip-1");
    let k_global = hash_key(b"bundle", b"global-1");
    let rules = [
        MultiCheckRule {
            key_hash: k_ip,
            limit: 10,
            period_ms: 60_000,
            burst: 10,
            cost: 1,
            flags: 0,
        },
        MultiCheckRule {
            key_hash: k_global,
            limit: 1,
            period_ms: 60_000,
            burst: 1,
            cost: 1,
            flags: FLAG_SLIDING_WINDOW,
        },
    ];
    let mut mbuf = Vec::new();
    write_multi_check(20, 0, &rules, &mut mbuf).unwrap();
    write_multi_check(21, 0, &rules, &mut mbuf).unwrap();
    stream.write_all(&mbuf).await.unwrap();

    stream.read_exact(&mut rbuf).await.unwrap();
    let (m1, _) = decode_response(&rbuf).unwrap();
    assert!(m1.allowed);
    assert_eq!(m1.req_id, 20);

    stream.read_exact(&mut rbuf).await.unwrap();
    let (m2, _) = decode_response(&rbuf).unwrap();
    assert!(!m2.allowed);
    assert_eq!(m2.req_id, 21);
    assert_eq!(m2.flags >> 1, 1); // denied_index == 1

    // Rule #1 must have remaining == 9 (NOT 8)!
    let peek_ip = encode_check(
        22,
        FLAG_PEEK,
        CheckRequest {
            key_hash: k_ip,
            limit: 10,
            period_ms: 60_000,
            burst: 10,
            cost: 1,
        },
    );
    stream.write_all(&peek_ip).await.unwrap();
    stream.read_exact(&mut rbuf).await.unwrap();
    let (pip, _) = decode_response(&rbuf).unwrap();
    assert_eq!(pip.remaining, 9);

    srv.shutdown().await;
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn e2e_envoy_rls_grpc_modes_rollback_and_hot_reload() {
    let rules_path =
        std::env::temp_dir().join(format!("spleen-phase3-rules-{}.yaml", std::process::id()));
    let yaml_v1 = r"
domain: api
descriptors:
  - key: client_ip
    rate_limit:
      unit: minute
      requests_per_unit: 10
      burst: 10
      algorithm: gcra
  - key: route
    value: /v1/chat
    descriptors:
      - key: tier
        value: free
        rate_limit:
          unit: minute
          requests_per_unit: 3
          algorithm: sliding_window
";
    std::fs::write(&rules_path, yaml_v1).unwrap();

    let cfg = ServerConfig {
        memory_mb: 2,
        shards: Some(2),
        listen_addr: localhost_ephemeral(),
        grpc_addr: Some(localhost_ephemeral()),
        rules_config: Some(rules_path.clone()),
        rules_reload_ms: 50,
        metrics_addr: None,
        ..ServerConfig::default()
    };
    let srv = start_server(&cfg).expect("start grpc server");
    let grpc_addr = srv.grpc_addr.expect("grpc bound");

    let channel = Endpoint::from_shared(format!("http://{grpc_addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = RateLimitServiceClient::new(channel);

    let desc_ip = RateLimitDescriptor {
        entries: vec![Entry {
            key: "client_ip".into(),
            value: "10.0.0.1".into(),
        }],
        limit: None,
        hits_addend: None,
        is_negative_hits: false,
    };
    let desc_chat = RateLimitDescriptor {
        entries: vec![
            Entry {
                key: "route".into(),
                value: "/v1/chat".into(),
            },
            Entry {
                key: "tier".into(),
                value: "free".into(),
            },
        ],
        limit: None,
        hits_addend: None,
        is_negative_hits: false,
    };

    // 1. QuotaMode::CHECK (read-only peek) must mirror quota_mode and NOT mutate state.
    let check_resp = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![desc_ip.clone(), desc_chat.clone()],
            hits_addend: 2,
            quota_mode: QuotaMode::Check as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(check_resp.overall_code, ResponseCode::Ok as i32);
    assert_eq!(check_resp.quota_mode, QuotaMode::Check as i32);
    assert_eq!(check_resp.statuses.len(), 2);
    assert_eq!(check_resp.statuses[0].limit_remaining, 10);
    assert_eq!(check_resp.statuses[1].limit_remaining, 3);

    // 2. QuotaMode::CHECK_AND_CONSUME with hits_addend=2 -> succeeds (remaining: 8 and 1).
    let r1 = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![desc_ip.clone(), desc_chat.clone()],
            hits_addend: 2,
            quota_mode: QuotaMode::CheckAndConsume as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r1.overall_code, ResponseCode::Ok as i32);
    assert_eq!(r1.quota_mode, QuotaMode::CheckAndConsume as i32);
    assert_eq!(r1.statuses[0].limit_remaining, 8);
    assert_eq!(r1.statuses[1].limit_remaining, 1);

    // 3. Another hits_addend=2 -> desc_chat denies (1 < 2), desc_ip MUST stay at 8 (atomic rollback)!
    let r2 = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![desc_ip.clone(), desc_chat.clone()],
            hits_addend: 2,
            quota_mode: QuotaMode::CheckAndConsume as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r2.overall_code, ResponseCode::OverLimit as i32);
    assert_eq!(r2.statuses[1].code, ResponseCode::OverLimit as i32);
    assert!(
        r2.response_headers_to_add
            .iter()
            .any(|h| h.key == "retry-after")
    );

    let peek_after = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![desc_ip.clone()],
            hits_addend: 1,
            quota_mode: QuotaMode::Check as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        peek_after.statuses[0].limit_remaining, 8,
        "denied multi-descriptor gRPC request must not decrement other descriptors"
    );

    // 4. QuotaMode::CONSUME unconditionally deducts even beyond limit and mirrors quota_mode.
    let consume_resp = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![desc_chat.clone()],
            hits_addend: 5,
            quota_mode: QuotaMode::Consume as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(consume_resp.overall_code, ResponseCode::Ok as i32);
    assert_eq!(consume_resp.quota_mode, QuotaMode::Consume as i32);
    assert_eq!(consume_resp.statuses[0].limit_remaining, 0);

    // 5. Inline RateLimitOverride works even for descriptors absent from YAML.
    let ov_desc = RateLimitDescriptor {
        entries: vec![Entry {
            key: "custom".into(),
            value: "ephemeral".into(),
        }],
        limit: Some(RateLimitOverride {
            requests_per_unit: 1,
            unit: RateLimitUnit::Minute as i32,
        }),
        hits_addend: None,
        is_negative_hits: false,
    };
    let ov1 = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![ov_desc.clone()],
            hits_addend: 1,
            quota_mode: QuotaMode::Default as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ov1.overall_code, ResponseCode::Ok as i32);
    let ov2 = client
        .should_rate_limit(RateLimitRequest {
            domain: "api".into(),
            descriptors: vec![ov_desc],
            hits_addend: 1,
            quota_mode: QuotaMode::Default as i32,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ov2.overall_code, ResponseCode::OverLimit as i32);

    // 6. Hot-reload YAML config: first write malformed YAML (must be ignored safely),
    //    then write valid v2 YAML raising tier=free limit to 100!
    std::fs::write(&rules_path, "::: invalid yaml ::: [").unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;

    let yaml_v2 = r"
domain: api
descriptors:
  - key: route
    value: /v1/chat
    descriptors:
      - key: tier
        value: free
        rate_limit:
          unit: minute
          requests_per_unit: 100
          algorithm: sliding_window
";
    std::fs::write(&rules_path, yaml_v2).unwrap();

    // Poll briefly until mtime watcher swaps in the compiled RuleSet.
    let mut reloaded = false;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let probe = client
            .should_rate_limit(RateLimitRequest {
                domain: "api".into(),
                descriptors: vec![desc_chat.clone()],
                hits_addend: 1,
                quota_mode: QuotaMode::Check as i32,
            })
            .await
            .unwrap()
            .into_inner();
        if probe.statuses[0]
            .current_limit
            .as_ref()
            .is_some_and(|l| l.requests_per_unit == 100)
        {
            reloaded = true;
            assert_eq!(probe.overall_code, ResponseCode::Ok as i32);
            break;
        }
    }
    assert!(reloaded, "hot-reload must swap in updated YAML RuleSet");

    srv.shutdown().await;
    let _ = std::fs::remove_file(&rules_path);
}
