#![forbid(unsafe_code)]
//! Phase 2 end-to-end integration tests covering binary protocol, pipelining, partial TCP reads,
//! Unix domain sockets, RESP `CL.THROTTLE`, and Prometheus `/metrics`.

use spleen_engine::{hash_bytes, hash_key};
use spleen_proto::binary::{
    self, CheckRawRequest, CheckRequest, ERR_CODE_ALGO_MISMATCH, FLAG_PEEK, FLAG_SLIDING_WINDOW,
    RESPONSE_LEN, pack_error_flags,
};
use spleen_server::config::ServerConfig;
use spleen_server::start_server;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn ephemeral_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn read_n_responses<S: AsyncReadExt + Unpin>(
    stream: &mut S,
    count: usize,
) -> Vec<binary::BinaryResponse> {
    let mut raw = vec![0u8; count * RESPONSE_LEN];
    stream.read_exact(&mut raw).await.expect("read responses");
    let mut out = Vec::with_capacity(count);
    for chunk in raw.as_chunks::<RESPONSE_LEN>().0 {
        let (resp, _) = binary::decode_response(chunk).expect("decode response");
        out.push(resp);
    }
    out
}

#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn binary_protocol_pipelining_raw_keys_and_errors() {
    let cfg = ServerConfig {
        memory_mb: 4,
        shards: Some(2),
        listen_addr: ephemeral_addr(),
        unix_socket: None,
        resp_addr: None,
        metrics_addr: Some(ephemeral_addr()),
        reuseport_listeners: 2,
        ..ServerConfig::default()
    };
    let srv = start_server(&cfg).expect("start server");

    let mut conn = TcpStream::connect(srv.binary_addr).await.expect("connect");
    conn.set_nodelay(true).unwrap();

    // 1. Pipeline 20 requests in a single write_all():
    //    - PING (req 1)
    //    - 10 GCRA checks on key_a (burst = 5 -> 5 allowed, 5 denied)
    //    - 1 CHECK_RAW on the SAME key_a (cross-protocol key equivalence -> must be denied!)
    //    - 1 GCRA query with FLAG_SLIDING_WINDOW on key_a -> AlgorithmMismatch error flag!
    //    - 5 Sliding-Window checks on key_b (limit = 3 -> 3 allowed, 2 denied)
    //    - 2 FLAG_PEEK checks on key_b (must remain denied with remaining = 0)
    let key_a = hash_key(b"api", b"alice");
    let key_b = hash_key(b"api", b"bob");
    let mut batch = Vec::new();
    batch.extend_from_slice(&binary::encode_ping(1));

    for i in 0..10u32 {
        batch.extend_from_slice(&binary::encode_check(
            10 + i,
            0,
            CheckRequest {
                key_hash: key_a,
                limit: 10,
                period_ms: 10_000,
                burst: 5,
                cost: 1,
            },
        ));
    }

    binary::write_check_raw(
        100,
        0,
        CheckRawRequest {
            namespace: b"api",
            key: b"alice",
            limit: 10,
            period_ms: 10_000,
            burst: 5,
            cost: 1,
        },
        &mut batch,
    )
    .unwrap();

    // Cross-algorithm mismatch on key_a
    batch.extend_from_slice(&binary::encode_check(
        101,
        FLAG_SLIDING_WINDOW,
        CheckRequest {
            key_hash: key_a,
            limit: 10,
            period_ms: 10_000,
            burst: 5,
            cost: 1,
        },
    ));

    // Sliding window on key_b
    for i in 0..5u32 {
        batch.extend_from_slice(&binary::encode_check(
            200 + i,
            FLAG_SLIDING_WINDOW,
            CheckRequest {
                key_hash: key_b,
                limit: 3,
                period_ms: 10_000,
                burst: 0,
                cost: 1,
            },
        ));
    }

    // Two read-only peeks on key_b
    for i in 0..2u32 {
        batch.extend_from_slice(&binary::encode_check(
            300 + i,
            FLAG_SLIDING_WINDOW | FLAG_PEEK,
            CheckRequest {
                key_hash: key_b,
                limit: 3,
                period_ms: 10_000,
                burst: 0,
                cost: 1,
            },
        ));
    }

    // Send in two split chunks (mid-frame split) to verify partial TCP frame reassembly!
    let split = 45;
    conn.write_all(&batch[..split]).await.unwrap();
    conn.write_all(&batch[split..]).await.unwrap();

    let resps = read_n_responses(&mut conn, 20).await;
    // PING
    assert_eq!(resps[0].req_id, 1);
    assert!(resps[0].allowed);

    // 10 GCRA checks on key_a: first 5 allowed, next 5 denied
    for (idx, r) in resps[1..11].iter().enumerate() {
        assert_eq!(r.req_id, 10 + idx as u32);
        if idx < 5 {
            assert!(r.allowed, "idx {idx} should be allowed");
            assert_eq!(r.remaining, 4 - idx as u32);
        } else {
            assert!(!r.allowed, "idx {idx} should be denied");
            assert!(r.retry_after_ms > 0);
        }
    }

    // CHECK_RAW on same ("api", "alice") hits exact same slot -> denied!
    assert_eq!(resps[11].req_id, 100);
    assert!(!resps[11].allowed);
    assert_eq!(resps[11].flags, 0);

    // AlgorithmMismatch error flag
    assert_eq!(resps[12].req_id, 101);
    assert!(!resps[12].allowed);
    assert_eq!(resps[12].flags, pack_error_flags(ERR_CODE_ALGO_MISMATCH));

    // 5 Sliding-Window checks on key_b: 3 allowed, 2 denied
    for (idx, r) in resps[13..18].iter().enumerate() {
        assert_eq!(r.req_id, 200 + idx as u32);
        assert_eq!(r.allowed, idx < 3);
    }

    // 2 peeks on key_b
    for (idx, r) in resps[18..20].iter().enumerate() {
        assert_eq!(r.req_id, 300 + idx as u32);
        assert!(!r.allowed);
        assert_eq!(r.remaining, 0);
    }

    // 2. Scrape Prometheus /metrics on separate admin port and verify exact counts!
    let metrics_addr = srv.metrics_addr.expect("metrics port bound");
    let mut admin = TcpStream::connect(metrics_addr).await.unwrap();
    admin
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut body = String::new();
    admin.read_to_string(&mut body).await.unwrap();
    assert!(
        body.starts_with("HTTP/1.1 200 OK"),
        "unexpected response: {body}"
    );
    assert!(body.contains("spleen_requests_total{protocol=\"binary\",result=\"allowed\"} 8"));
    assert!(body.contains("spleen_requests_total{protocol=\"binary\",result=\"denied\"} 10"));
    assert!(body.contains("spleen_requests_total{protocol=\"binary\",result=\"error\"} 1"));
    assert!(body.contains("spleen_slot_evictions_total 0"));
    assert!(body.contains("spleen_request_duration_microseconds_quantile{quantile=\"0.99\"}"));

    srv.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_domain_socket_pipelined_batch() {
    let sock_path = std::env::temp_dir().join(format!("spleen-e2e-{}.sock", std::process::id()));
    let cfg = ServerConfig {
        memory_mb: 2,
        shards: Some(1),
        listen_addr: ephemeral_addr(),
        unix_socket: Some(sock_path.clone()),
        resp_addr: None,
        metrics_addr: None,
        reuseport_listeners: 1,
        ..ServerConfig::default()
    };
    let srv = start_server(&cfg).expect("start server with unix socket");

    let mut conn = tokio::net::UnixStream::connect(&sock_path)
        .await
        .expect("connect unix socket");

    let batch_size = 128usize;
    let key = hash_bytes(b"uds-hot-key");
    let mut batch = Vec::with_capacity(batch_size * binary::CHECK_FRAME_LEN);
    for i in 0..batch_size {
        batch.extend_from_slice(&binary::encode_check(
            i as u32,
            0,
            CheckRequest {
                key_hash: key,
                limit: 100,
                period_ms: 10_000,
                burst: 64,
                cost: 1,
            },
        ));
    }
    conn.write_all(&batch).await.unwrap();
    let resps = read_n_responses(&mut conn, batch_size).await;
    let allowed = resps.iter().filter(|r| r.allowed).count();
    let denied = resps.iter().filter(|r| !r.allowed).count();
    assert_eq!(allowed, 64);
    assert_eq!(denied, 64);

    srv.shutdown().await;
    assert!(
        !sock_path.exists(),
        "unix socket should be cleaned up on shutdown"
    );
}

#[tokio::test]
async fn resp_cl_throttle_compatibility_and_cross_protocol_equivalence() {
    let cfg = ServerConfig {
        memory_mb: 2,
        shards: Some(1),
        listen_addr: ephemeral_addr(),
        unix_socket: None,
        resp_addr: Some(ephemeral_addr()),
        metrics_addr: None,
        reuseport_listeners: 1,
        ..ServerConfig::default()
    };
    let srv = start_server(&cfg).expect("start server with RESP");
    let resp_addr = srv.resp_addr.expect("resp port bound");

    let mut resp_conn = TcpStream::connect(resp_addr).await.unwrap();
    resp_conn.set_nodelay(true).unwrap();

    // Send pipelined: PING + two CL.THROTTLE commands (max_burst=1 -> total capacity=2,
    // count=10, period=10s, quantity=1) + a 3rd that must be blocked!
    let cmd = concat!(
        "PING\r\n",
        "*5\r\n$11\r\nCL.THROTTLE\r\n$8\r\nuser:42!\r\n$1\r\n1\r\n$2\r\n10\r\n$2\r\n10\r\n",
        "*5\r\n$11\r\nCL.THROTTLE\r\n$8\r\nuser:42!\r\n$1\r\n1\r\n$2\r\n10\r\n$2\r\n10\r\n",
        "*5\r\n$11\r\nCL.THROTTLE\r\n$8\r\nuser:42!\r\n$1\r\n1\r\n$2\r\n10\r\n$2\r\n10\r\n",
        "QUIT\r\n",
    );
    resp_conn.write_all(cmd.as_bytes()).await.unwrap();

    let mut reply = String::new();
    resp_conn.read_to_string(&mut reply).await.unwrap();

    assert!(reply.starts_with("+PONG\r\n"), "reply was: {reply:?}");
    // 1st CL.THROTTLE: allowed (0), limit=2, remaining=1, retry=-1, reset=1
    assert!(
        reply.contains("*5\r\n:0\r\n:2\r\n:1\r\n:-1\r\n:1\r\n"),
        "reply was: {reply:?}"
    );
    // 2nd CL.THROTTLE: allowed (0), limit=2, remaining=0, retry=-1, reset=2
    assert!(
        reply.contains("*5\r\n:0\r\n:2\r\n:0\r\n:-1\r\n:2\r\n"),
        "reply was: {reply:?}"
    );
    // 3rd CL.THROTTLE: blocked (1), limit=2, remaining=0, retry=1, reset=2
    assert!(
        reply.contains("*5\r\n:1\r\n:2\r\n:0\r\n:1\r\n:2\r\n"),
        "reply was: {reply:?}"
    );
    assert!(reply.ends_with("+OK\r\n"), "reply was: {reply:?}");

    // Cross-protocol check: binary OP_CHECK with hash_bytes(b"user:42!") hits the SAME exhausted slot!
    let mut bin_conn = TcpStream::connect(srv.binary_addr).await.unwrap();
    bin_conn.set_nodelay(true).unwrap();
    let frame = binary::encode_check(
        7,
        0,
        CheckRequest {
            key_hash: hash_bytes(b"user:42!"),
            limit: 10,
            period_ms: 10_000,
            burst: 2,
            cost: 1,
        },
    );
    bin_conn.write_all(&frame).await.unwrap();
    let resps = read_n_responses(&mut bin_conn, 1).await;
    assert_eq!(resps[0].req_id, 7);
    assert!(
        !resps[0].allowed,
        "binary check must see slot exhausted by RESP CL.THROTTLE"
    );

    srv.shutdown().await;
}
