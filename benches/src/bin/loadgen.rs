#![forbid(unsafe_code)]
//! Phase 2 end-to-end load generator comparing Spleen (native binary protocol & RESP `CL.THROTTLE`)
//! against Redis/Valkey + Lua GCRA script at 100k, 500k, and 1M active keys.

use spleen_engine::hash_bytes;
use spleen_proto::binary::{self, CheckRequest, RESPONSE_LEN};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Standard atomic Redis/Valkey Lua GCRA script (equivalent to `redis-cell` / Spleen GCRA).
const VALKEY_GCRA_LUA: &str = r"
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local period_ms = tonumber(ARGV[2])
local burst = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
local emission_us = math.floor((period_ms * 1000) / limit)
local dvt_us = emission_us * burst
local inc_us = emission_us * cost
local tat = tonumber(redis.call('GET', key)) or now_us
if tat < now_us then tat = now_us end
local new_tat = tat + inc_us
local allow_at = new_tat - dvt_us
if allow_at <= now_us then
    local ttl_ms = math.ceil((new_tat - now_us) / 1000)
    if ttl_ms < 1 then ttl_ms = 1 end
    redis.call('SET', key, new_tat, 'PX', ttl_ms)
    return 1
else
    return 0
end
";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    SpleenBinary,
    SpleenResp,
    ValkeyLua,
}

struct Config {
    mode: Mode,
    addr: String,
    keys: u64,
    requests: u64,
    connections: usize,
    pipeline: usize,
}

fn parse_args() -> Config {
    let mut mode = Mode::SpleenBinary;
    let mut addr = "127.0.0.1:7379".to_string();
    let mut keys = 100_000u64;
    let mut requests = 500_000u64;
    let mut connections = 16usize;
    let mut pipeline = 64usize;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--mode" => {
                let v = args.next().expect("missing --mode value");
                mode = match v.as_str() {
                    "spleen-binary" => Mode::SpleenBinary,
                    "spleen-resp" => Mode::SpleenResp,
                    "valkey-lua" => Mode::ValkeyLua,
                    other => panic!("unknown mode: {other}"),
                };
            }
            "--addr" => addr = args.next().expect("missing --addr value"),
            "--keys" => keys = args.next().expect("missing --keys").parse().unwrap(),
            "--requests" => requests = args.next().expect("missing --requests").parse().unwrap(),
            "--connections" => {
                connections = args.next().expect("missing --connections").parse().unwrap();
            }
            "--pipeline" => pipeline = args.next().expect("missing --pipeline").parse().unwrap(),
            other => panic!("unknown arg: {other}"),
        }
    }

    Config {
        mode,
        addr,
        keys,
        requests,
        connections,
        pipeline,
    }
}

async fn load_valkey_script(addr: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect valkey");
    stream.set_nodelay(true).unwrap();

    // Flush DB first so RSS reflects strictly the active key count of this run.
    let flush = b"*1\r\n$7\r\nFLUSHDB\r\n";
    stream.write_all(flush).await.unwrap();
    let mut buf = [0u8; 512];
    let _ = stream.read(&mut buf).await.unwrap();

    let mut cmd = Vec::new();
    let script_bytes = VALKEY_GCRA_LUA.as_bytes();
    let header = format!(
        "*3\r\n$6\r\nSCRIPT\r\n$4\r\nLOAD\r\n${}\r\n",
        script_bytes.len()
    );
    cmd.extend_from_slice(header.as_bytes());
    cmd.extend_from_slice(script_bytes);
    cmd.extend_from_slice(b"\r\n");
    stream.write_all(&cmd).await.unwrap();

    let n = stream.read(&mut buf).await.unwrap();
    let reply = core::str::from_utf8(&buf[..n]).expect("utf8 script sha");
    // Format: $<len>\r\n<40-char sha>\r\n
    reply
        .lines()
        .nth(1)
        .expect("script sha line")
        .trim()
        .to_string()
}

async fn query_valkey_rss_bytes(addr: &str) -> Option<u64> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    stream
        .write_all(b"*2\r\n$4\r\nINFO\r\n$6\r\nmemory\r\n")
        .await
        .ok()?;
    let mut buf = vec![0u8; 8192];
    let n = stream.read(&mut buf).await.ok()?;
    let text = core::str::from_utf8(&buf[..n]).ok()?;
    for line in text.lines() {
        if let Some(val) = line.strip_prefix("used_memory_rss:") {
            return val.trim().parse::<u64>().ok();
        }
    }
    None
}

/// Reads `count` simple RESP integer replies (`:<n>\r\n`) or 5-element arrays (`*5\r\n...`)
/// from `stream` into reusable buffers.
async fn read_resp_replies(
    stream: &mut TcpStream,
    read_buf: &mut Vec<u8>,
    chunk: &mut [u8],
    expected: usize,
    lines_per_reply: usize,
) {
    let needed_crlfs = expected * lines_per_reply;
    let mut seen_crlfs = 0usize;
    let mut scan_pos = 0usize;
    read_buf.clear();

    while seen_crlfs < needed_crlfs {
        let n = stream.read(chunk).await.expect("read resp reply");
        assert!(n > 0, "unexpected EOF while reading RESP replies");
        read_buf.extend_from_slice(&chunk[..n]);
        while scan_pos + 1 < read_buf.len() {
            if read_buf[scan_pos] == b'\r' && read_buf[scan_pos + 1] == b'\n' {
                seen_crlfs += 1;
                scan_pos += 2;
            } else {
                scan_pos += 1;
            }
        }
    }
}

async fn run_worker(
    cid: usize,
    cfg: Arc<Config>,
    sha: Option<Arc<String>>,
    reqs_per_conn: u64,
    batches_per_conn: usize,
    total_ops: Arc<AtomicU64>,
) -> Vec<u64> {
    let mut stream = TcpStream::connect(&cfg.addr).await.expect("connect target");
    stream.set_nodelay(true).unwrap();

    let mut write_buf = Vec::with_capacity(cfg.pipeline * 128);
    let mut read_buf = vec![0u8; cfg.pipeline * 64];
    let mut chunk = vec![0u8; 32 * 1024];
    let mut latencies_us = Vec::with_capacity(batches_per_conn);
    let mut seq = (cid as u64).wrapping_mul(reqs_per_conn);

    for b in 0..batches_per_conn {
        write_buf.clear();
        let batch_n = cfg.pipeline;
        match cfg.mode {
            Mode::SpleenBinary => {
                for j in 0..batch_n {
                    let key_id = (seq + j as u64) % cfg.keys;
                    let kh = hash_bytes(&key_id.to_le_bytes());
                    let frame = binary::encode_check(
                        (b * batch_n + j) as u32,
                        0,
                        CheckRequest {
                            key_hash: kh,
                            limit: 10,
                            period_ms: 600_000,
                            burst: 100,
                            cost: 1,
                        },
                    );
                    write_buf.extend_from_slice(&frame);
                }
            }
            Mode::SpleenResp => {
                for j in 0..batch_n {
                    let key_id = (seq + j as u64) % cfg.keys;
                    let key = format!("k:{key_id}");
                    let cmd = format!(
                        "*5\r\n$11\r\nCL.THROTTLE\r\n${}\r\n{key}\r\n$3\r\n100\r\n$2\r\n10\r\n$3\r\n600\r\n",
                        key.len()
                    );
                    write_buf.extend_from_slice(cmd.as_bytes());
                }
            }
            Mode::ValkeyLua => {
                let sha = sha.as_ref().expect("sha loaded");
                for j in 0..batch_n {
                    let key_id = (seq + j as u64) % cfg.keys;
                    let key = format!("k:{key_id}");
                    let cmd = format!(
                        "*8\r\n$7\r\nEVALSHA\r\n${}\r\n{sha}\r\n$1\r\n1\r\n${}\r\n{key}\r\n$2\r\n10\r\n$6\r\n600000\r\n$3\r\n100\r\n$1\r\n1\r\n",
                        sha.len(),
                        key.len()
                    );
                    write_buf.extend_from_slice(cmd.as_bytes());
                }
            }
        }

        let t0 = Instant::now();
        stream.write_all(&write_buf).await.expect("write batch");
        match cfg.mode {
            Mode::SpleenBinary => {
                let expected_bytes = batch_n * RESPONSE_LEN;
                if read_buf.len() < expected_bytes {
                    read_buf.resize(expected_bytes, 0);
                }
                stream
                    .read_exact(&mut read_buf[..expected_bytes])
                    .await
                    .expect("read binary batch");
            }
            Mode::SpleenResp => {
                read_resp_replies(&mut stream, &mut read_buf, &mut chunk, batch_n, 6).await;
            }
            Mode::ValkeyLua => {
                read_resp_replies(&mut stream, &mut read_buf, &mut chunk, batch_n, 1).await;
            }
        }
        latencies_us.push(t0.elapsed().as_micros() as u64);
        seq = seq.wrapping_add(batch_n as u64);
        total_ops.fetch_add(batch_n as u64, Ordering::Relaxed);
    }
    latencies_us
}

#[allow(clippy::cast_precision_loss)]
#[tokio::main]
async fn main() {
    let cfg = Arc::new(parse_args());
    let script_sha = if cfg.mode == Mode::ValkeyLua {
        Some(Arc::new(load_valkey_script(&cfg.addr).await))
    } else {
        None
    };

    let reqs_per_conn = cfg.requests / cfg.connections as u64;
    let batches_per_conn = (reqs_per_conn as usize).div_ceil(cfg.pipeline);
    let total_ops = Arc::new(AtomicU64::new(0));

    let start = Instant::now();
    let mut handles = Vec::with_capacity(cfg.connections);

    for cid in 0..cfg.connections {
        handles.push(tokio::spawn(run_worker(
            cid,
            Arc::clone(&cfg),
            script_sha.clone(),
            reqs_per_conn,
            batches_per_conn,
            Arc::clone(&total_ops),
        )));
    }

    let mut all_latencies = Vec::with_capacity(batches_per_conn * cfg.connections);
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

    let mode_label = match cfg.mode {
        Mode::SpleenBinary => "spleen-binary",
        Mode::SpleenResp => "spleen-resp",
        Mode::ValkeyLua => "valkey-lua",
    };

    let extra_rss = if cfg.mode == Mode::ValkeyLua {
        query_valkey_rss_bytes(&cfg.addr)
            .await
            .map_or_default(|b| format!(" valkey_rss_mib={:.2}", b as f64 / (1024.0 * 1024.0)))
    } else {
        String::new()
    };

    println!(
        "RESULT mode={mode_label} keys={} ops={ops} conns={} pipe={} elapsed_ms={:.1} throughput_ops_s={:.0} batch_p50_us={} batch_p99_us={} batch_p999_us={}{extra_rss}",
        cfg.keys,
        cfg.connections,
        cfg.pipeline,
        elapsed.as_secs_f64() * 1000.0,
        throughput,
        pct(0.50),
        pct(0.99),
        pct(0.999),
    );
}
