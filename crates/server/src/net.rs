//! High-concurrency Tokio network loops (`SO_REUSEPORT`, `TCP_NODELAY`, pipelined batching,
//! Unix domain sockets, optional RESP `CL.THROTTLE`, and Prometheus `/metrics`).

use crate::metrics::Metrics;
use socket2::{Domain, Protocol, Socket, Type};
use spleen_cluster::{ClusterNode, FastRouteOutcome, PendingRoute, RouteOutcome};
use spleen_engine::{
    BundleRule, Clock, Engine, EngineError, GcraParams, LeaseOutcome, MAX_BUNDLE_RULES,
    MonotonicClock, SlidingWindowParams, hash_bytes, hash_key,
};
use spleen_proto::binary::{
    self, AcquireRequest, BinaryRequest, BinaryResponse, CheckRequest, ERR_CODE_ALGO_MISMATCH,
    ERR_CODE_BUNDLE_TOO_LARGE, ERR_CODE_INVALID_PARAMS, ERR_CODE_LEASE_TABLE_FULL,
    ERR_CODE_LEASES_DISABLED, FLAG_CONSUME, FLAG_PEEK, FLAG_REFUND, FLAG_SLIDING_WINDOW,
    LeaseGrantRequest, LeaseResponse, MultiCheckSlice, RESP_FLAG_ALREADY_FINALIZED,
    RESP_FLAG_EXPIRED, RESP_FLAG_NOT_FOUND, ReleaseRequest, ReserveRequest, SettleRequest,
    pack_error_flags,
};
use spleen_proto::resp::{self, RespCommand};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

/// Per-connection reusable read buffer size (64 KiB; allocated once per connection).
const CONN_BUF_CAP: usize = 64 * 1024;

/// Binds a Tokio `TcpListener` configured with `SO_REUSEADDR` and `SO_REUSEPORT`.
pub fn bind_tcp_reuseport(addr: SocketAddr) -> io::Result<TcpListener> {
    let domain = match addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(4096)?;
    TcpListener::from_std(socket.into())
}

/// Handles a pipelined binary wire protocol connection (TCP or Unix domain socket) with
/// zero per-request heap allocations on the single-node and local-lease hot paths, and
/// concurrent pipeline fan-out onto `PeerMesh` for clustered 1-hop forwarding.
pub async fn handle_binary_connection<S>(
    mut stream: S,
    engine: Arc<Engine<MonotonicClock>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut read_buf = vec![0u8; CONN_BUF_CAP];
    let mut filled = 0usize;
    let mut write_buf = Vec::with_capacity(CONN_BUF_CAP);
    let mut pending_remote: Vec<(usize, u8, CheckRequest, PendingRoute)> = Vec::new();

    loop {
        if filled == read_buf.len() {
            // Frame exceeds our 64 KiB connection buffer; close cleanly.
            return;
        }
        let n = match stream.read(&mut read_buf[filled..]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        filled += n;

        let batch_start_ns = engine.clock().now_ns();
        let batch_ms = batch_start_ns / 1_000_000;
        let mut cursor = 0usize;
        let mut allowed_cnt = 0u64;
        let mut denied_cnt = 0u64;
        let mut error_cnt = 0u64;
        write_buf.clear();
        pending_remote.clear();

        loop {
            match binary::decode_request(&read_buf[cursor..filled]) {
                Ok(Some((req, consumed))) => {
                    cursor += consumed;
                    if let Some(ref cluster_node) = cluster {
                        dispatch_clustered_binary_request(
                            &engine,
                            cluster_node,
                            req,
                            batch_start_ns,
                            batch_ms,
                            &mut allowed_cnt,
                            &mut denied_cnt,
                            &mut error_cnt,
                            &mut write_buf,
                            &mut pending_remote,
                        )
                        .await;
                    } else {
                        dispatch_binary_request(
                            &engine,
                            req,
                            batch_start_ns,
                            batch_ms,
                            &mut allowed_cnt,
                            &mut denied_cnt,
                            &mut error_cnt,
                            &mut write_buf,
                        );
                    }
                }
                Ok(None) => break,
                Err(_) => return,
            }
        }

        // Resolve all concurrently enqueued 1-hop peer RPCs for this pipeline batch and
        // write their 20-byte responses into their reserved in-order slots in `write_buf`.
        if let Some(ref cluster_node) = cluster
            && !pending_remote.is_empty()
        {
            finish_pending_remote(
                &engine,
                cluster_node,
                &mut pending_remote,
                batch_start_ns,
                batch_ms,
                &mut allowed_cnt,
                &mut denied_cnt,
                &mut error_cnt,
                &mut write_buf,
            )
            .await;
        }

        if cursor > 0 {
            if cursor < filled {
                read_buf.copy_within(cursor..filled, 0);
            }
            filled -= cursor;
        }

        if !write_buf.is_empty() && stream.write_all(&write_buf).await.is_err() {
            return;
        }

        let batch_dur_us = engine.clock().now_ns().saturating_sub(batch_start_ns) / 1_000;
        metrics.record_binary_batch(allowed_cnt, denied_cnt, error_cnt, batch_dur_us);
    }
}

#[allow(clippy::too_many_arguments)]
async fn finish_pending_remote(
    engine: &Engine<MonotonicClock>,
    cluster_node: &ClusterNode,
    pending_remote: &mut Vec<(usize, u8, CheckRequest, PendingRoute)>,
    batch_start_ns: u64,
    batch_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
    write_buf: &mut [u8],
) {
    for (offset, flags, body, pending) in pending_remote.drain(..) {
        let req_id = pending.req_id();
        let resp = match pending.finish(cluster_node).await {
            RouteOutcome::ExecuteLocal { limit, burst } => eval_check(
                engine,
                req_id,
                flags,
                body.key_hash,
                limit,
                body.period_ms,
                burst,
                body.cost,
                batch_start_ns,
                batch_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            ),
            RouteOutcome::Resolved(resp) => {
                if resp.allowed {
                    *allowed_cnt += 1;
                } else {
                    *denied_cnt += 1;
                }
                resp
            }
        };
        write_buf[offset..offset + binary::RESPONSE_LEN]
            .copy_from_slice(&binary::encode_response(resp));
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_clustered_binary_request(
    engine: &Engine<MonotonicClock>,
    cluster: &ClusterNode,
    req: BinaryRequest<'_>,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
    write_buf: &mut Vec<u8>,
    pending_remote: &mut Vec<(usize, u8, CheckRequest, PendingRoute)>,
) {
    match req {
        BinaryRequest::Check {
            req_id,
            flags,
            body,
        } => {
            route_and_write_check(
                engine,
                cluster,
                req_id,
                flags,
                body,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
                write_buf,
                pending_remote,
            )
            .await;
        }
        BinaryRequest::CheckRaw {
            req_id,
            flags,
            body,
        } => {
            let key_hash = if body.namespace.is_empty() {
                hash_bytes(body.key)
            } else {
                hash_key(body.namespace, body.key)
            };
            let check_body = CheckRequest {
                key_hash,
                limit: body.limit,
                period_ms: body.period_ms,
                burst: body.burst,
                cost: body.cost,
            };
            route_and_write_check(
                engine,
                cluster,
                req_id,
                flags,
                check_body,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
                write_buf,
                pending_remote,
            )
            .await;
        }
        other => {
            dispatch_binary_request(
                engine,
                other,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
                write_buf,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn route_and_write_check(
    engine: &Engine<MonotonicClock>,
    cluster: &ClusterNode,
    req_id: u32,
    flags: u8,
    body: CheckRequest,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
    write_buf: &mut Vec<u8>,
    pending_remote: &mut Vec<(usize, u8, CheckRequest, PendingRoute)>,
) {
    match cluster
        .start_route_check(req_id, flags, body, current_ms)
        .await
    {
        FastRouteOutcome::ExecuteLocal { limit, burst } => {
            let resp = eval_check(
                engine,
                req_id,
                flags,
                body.key_hash,
                limit,
                body.period_ms,
                burst,
                body.cost,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        FastRouteOutcome::Resolved(resp) => {
            if resp.allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            binary::write_response(resp, write_buf);
        }
        FastRouteOutcome::Pending(pending) => {
            let offset = write_buf.len();
            write_buf.resize(offset + binary::RESPONSE_LEN, 0);
            pending_remote.push((offset, flags, body, pending));
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
#[inline]
fn dispatch_binary_request(
    engine: &Engine<MonotonicClock>,
    req: BinaryRequest<'_>,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
    write_buf: &mut Vec<u8>,
) {
    match req {
        BinaryRequest::Ping { req_id } => {
            binary::write_response(
                BinaryResponse {
                    req_id,
                    allowed: true,
                    flags: 0,
                    remaining: 0,
                    retry_after_ms: 0,
                    reset_ms: 0,
                },
                write_buf,
            );
        }
        BinaryRequest::Check {
            req_id,
            flags,
            body,
        } => {
            let resp = eval_check(
                engine,
                req_id,
                flags,
                body.key_hash,
                body.limit,
                body.period_ms,
                body.burst,
                body.cost,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        BinaryRequest::CheckRaw {
            req_id,
            flags,
            body,
        } => {
            let key_hash = if body.namespace.is_empty() {
                hash_bytes(body.key)
            } else {
                hash_key(body.namespace, body.key)
            };
            let resp = eval_check(
                engine,
                req_id,
                flags,
                key_hash,
                body.limit,
                body.period_ms,
                body.burst,
                body.cost,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        BinaryRequest::Reserve {
            req_id,
            flags,
            body,
        } => {
            let resp = eval_reserve(
                engine,
                req_id,
                flags,
                body,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_lease_response(resp, write_buf);
        }
        BinaryRequest::Settle { req_id, body } => {
            let resp = eval_settle(
                engine,
                req_id,
                body,
                now_ns,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        BinaryRequest::Acquire { req_id, body } => {
            let resp = eval_acquire(
                engine,
                req_id,
                body,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_lease_response(resp, write_buf);
        }
        BinaryRequest::Release { req_id, body } => {
            let resp = eval_release(
                engine,
                req_id,
                body,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        BinaryRequest::MultiCheck {
            req_id,
            flags,
            rules,
        } => {
            let resp = eval_multi_check(
                engine,
                req_id,
                flags,
                rules,
                now_ns,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
        BinaryRequest::LeaseGrant {
            req_id,
            flags,
            body,
        } => {
            let resp = eval_lease_grant(
                engine,
                req_id,
                flags,
                body,
                now_ns,
                current_ms,
                allowed_cnt,
                denied_cnt,
                error_cnt,
            );
            binary::write_response(resp, write_buf);
        }
    }
}

/// Owner-side handler for `OP_LEASE_GRANT` (ADR-0010): deducts an adaptive token batch
/// (`1..=desired_tokens`) from the local owner `Engine`, shrinking automatically near exhaustion.
#[allow(clippy::too_many_arguments)]
fn eval_lease_grant(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    flags: u8,
    body: LeaseGrantRequest,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> BinaryResponse {
    let desired = body.desired_tokens.max(1);
    let is_sw = (flags & FLAG_SLIDING_WINDOW) != 0;

    let peek = if is_sw {
        SlidingWindowParams::new(body.limit, body.period_ms, 1)
            .and_then(|p| engine.peek_sliding_window(body.key_hash, p))
    } else {
        GcraParams::new(body.limit, body.period_ms, body.burst, 1)
            .and_then(|p| engine.peek_gcra(body.key_hash, p))
    };

    let peek_dec = match peek {
        Ok(d) => d,
        Err(err) => {
            *error_cnt += 1;
            return BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(engine_error_code(err)),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            };
        }
    };

    if !peek_dec.allowed || peek_dec.remaining == 0 {
        *denied_cnt += 1;
        return BinaryResponse {
            req_id,
            allowed: false,
            flags: 0,
            remaining: 0,
            retry_after_ms: peek_dec.retry_after_ms.max(1),
            reset_ms: peek_dec.reset_ms,
        };
    }

    let mut try_grant = if peek_dec.remaining <= desired {
        (peek_dec.remaining / 2).max(1)
    } else {
        desired
    };

    for _ in 0..3 {
        let attempt = if is_sw {
            SlidingWindowParams::new(body.limit, body.period_ms, try_grant)
                .and_then(|p| engine.check_sliding_window_at(body.key_hash, p, current_ms))
        } else {
            GcraParams::new(body.limit, body.period_ms, body.burst, try_grant)
                .and_then(|p| engine.check_gcra_at(body.key_hash, p, now_ns))
        };

        match attempt {
            Ok(dec) if dec.allowed => {
                *allowed_cnt += 1;
                return BinaryResponse {
                    req_id,
                    allowed: true,
                    flags: 0,
                    remaining: try_grant,
                    retry_after_ms: 0,
                    reset_ms: dec.reset_ms,
                };
            }
            Ok(dec) => {
                if try_grant > 1 {
                    try_grant = (try_grant / 2).max(1);
                } else {
                    *denied_cnt += 1;
                    return BinaryResponse {
                        req_id,
                        allowed: false,
                        flags: 0,
                        remaining: 0,
                        retry_after_ms: dec.retry_after_ms.max(1),
                        reset_ms: dec.reset_ms,
                    };
                }
            }
            Err(err) => {
                *error_cnt += 1;
                return BinaryResponse {
                    req_id,
                    allowed: false,
                    flags: pack_error_flags(engine_error_code(err)),
                    remaining: 0,
                    retry_after_ms: 0,
                    reset_ms: 0,
                };
            }
        }
    }

    *denied_cnt += 1;
    BinaryResponse {
        req_id,
        allowed: false,
        flags: 0,
        remaining: 0,
        retry_after_ms: 1,
        reset_ms: peek_dec.reset_ms,
    }
}

#[inline]
const fn engine_error_code(err: EngineError) -> u8 {
    match err {
        EngineError::AlgorithmMismatch { .. } => ERR_CODE_ALGO_MISMATCH,
        EngineError::InvalidParams(_) | EngineError::InvalidConfig(_) => ERR_CODE_INVALID_PARAMS,
        EngineError::LeasesDisabled => ERR_CODE_LEASES_DISABLED,
        EngineError::LeaseTableFull => ERR_CODE_LEASE_TABLE_FULL,
        EngineError::BundleTooLarge { .. } => ERR_CODE_BUNDLE_TOO_LARGE,
    }
}

#[inline]
const fn lease_outcome_flags(outcome: LeaseOutcome) -> (bool, u8) {
    match outcome {
        LeaseOutcome::Applied => (true, 0),
        LeaseOutcome::AlreadyFinalized => (true, RESP_FLAG_ALREADY_FINALIZED),
        LeaseOutcome::Expired => (false, RESP_FLAG_EXPIRED),
        LeaseOutcome::NotFound => (false, RESP_FLAG_NOT_FOUND),
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_reserve(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    flags: u8,
    body: ReserveRequest,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> LeaseResponse {
    let is_sw = (flags & FLAG_SLIDING_WINDOW) != 0;
    let res = if is_sw {
        SlidingWindowParams::new(body.limit, body.period_ms, body.estimated_cost).and_then(
            |params| {
                engine.reserve_sliding_window_at(body.key_hash, params, body.ttl_ms, current_ms)
            },
        )
    } else {
        GcraParams::new(body.limit, body.period_ms, body.burst, body.estimated_cost)
            .and_then(|params| engine.reserve_gcra_at(body.key_hash, params, body.ttl_ms, now_ns))
    };

    match res {
        Ok(r) => {
            if r.allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            LeaseResponse {
                base: BinaryResponse {
                    req_id,
                    allowed: r.allowed,
                    flags: 0,
                    remaining: r.decision.remaining,
                    retry_after_ms: r.decision.retry_after_ms,
                    reset_ms: r.decision.reset_ms,
                },
                lease_id: r.lease_id,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            LeaseResponse {
                base: BinaryResponse {
                    req_id,
                    allowed: false,
                    flags: pack_error_flags(engine_error_code(err)),
                    remaining: 0,
                    retry_after_ms: 0,
                    reset_ms: 0,
                },
                lease_id: 0,
            }
        }
    }
}

fn eval_settle(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    body: SettleRequest,
    now_ns: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> BinaryResponse {
    match engine.settle_at(body.key_hash, body.lease_id, body.actual_cost, now_ns) {
        Ok(res) => {
            let (allowed, flags) = lease_outcome_flags(res.outcome);
            if allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            BinaryResponse {
                req_id,
                allowed,
                flags,
                remaining: res.actual_cost,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(engine_error_code(err)),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
    }
}

fn eval_acquire(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    body: AcquireRequest,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> LeaseResponse {
    match engine.acquire_semaphore_at(
        body.key_hash,
        body.max_concurrency,
        body.lease_ttl_ms,
        current_ms,
    ) {
        Ok(dec) => {
            if dec.allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            LeaseResponse {
                base: BinaryResponse {
                    req_id,
                    allowed: dec.allowed,
                    flags: 0,
                    remaining: dec.remaining,
                    retry_after_ms: dec.retry_after_ms,
                    reset_ms: dec.in_flight,
                },
                lease_id: dec.lease_id,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            LeaseResponse {
                base: BinaryResponse {
                    req_id,
                    allowed: false,
                    flags: pack_error_flags(engine_error_code(err)),
                    remaining: 0,
                    retry_after_ms: 0,
                    reset_ms: 0,
                },
                lease_id: 0,
            }
        }
    }
}

fn eval_release(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    body: ReleaseRequest,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> BinaryResponse {
    match engine.release_semaphore_at(body.key_hash, body.lease_id, current_ms) {
        Ok(res) => {
            let (allowed, flags) = lease_outcome_flags(res.outcome);
            if allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            BinaryResponse {
                req_id,
                allowed,
                flags,
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(engine_error_code(err)),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn eval_multi_check(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    flags: u8,
    slice: MultiCheckSlice<'_>,
    now_ns: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> BinaryResponse {
    let Ok(dummy_params) = GcraParams::new(1, 1, 1, 1) else {
        unreachable!();
    };
    let mut stack_rules = [BundleRule::Gcra {
        key_hash: 1,
        params: dummy_params,
    }; MAX_BUNDLE_RULES];
    let count = slice.len();
    if count == 0 || count > MAX_BUNDLE_RULES {
        *error_cnt += 1;
        return BinaryResponse {
            req_id,
            allowed: false,
            flags: pack_error_flags(ERR_CODE_BUNDLE_TOO_LARGE),
            remaining: 0,
            retry_after_ms: 0,
            reset_ms: 0,
        };
    }

    for (i, slot) in stack_rules.iter_mut().enumerate().take(count) {
        let Some(r) = slice.get(i) else {
            *error_cnt += 1;
            return BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(ERR_CODE_INVALID_PARAMS),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            };
        };
        let is_sw = (r.flags & FLAG_SLIDING_WINDOW) != 0;
        let built = if is_sw {
            SlidingWindowParams::new(r.limit, r.period_ms, r.cost).map(|params| {
                BundleRule::SlidingWindow {
                    key_hash: r.key_hash,
                    params,
                }
            })
        } else {
            GcraParams::new(r.limit, r.period_ms, r.burst, r.cost).map(|params| BundleRule::Gcra {
                key_hash: r.key_hash,
                params,
            })
        };
        match built {
            Ok(rule) => *slot = rule,
            Err(err) => {
                *error_cnt += 1;
                return BinaryResponse {
                    req_id,
                    allowed: false,
                    flags: pack_error_flags(engine_error_code(err)),
                    remaining: 0,
                    retry_after_ms: 0,
                    reset_ms: 0,
                };
            }
        }
    }

    let is_peek = (flags & FLAG_PEEK) != 0;
    let res = if is_peek {
        engine.peek_bundle_at(&stack_rules[..count], now_ns, None)
    } else {
        engine.check_bundle_at(&stack_rules[..count], now_ns, None)
    };

    match res {
        Ok(b) => {
            if b.allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            let denied_flags = match b.denied_index {
                Some(idx) => ((idx as u8) << 1) & !1u8,
                None => 0,
            };
            BinaryResponse {
                req_id,
                allowed: b.allowed,
                flags: denied_flags,
                remaining: b.decision.remaining,
                retry_after_ms: b.decision.retry_after_ms,
                reset_ms: b.decision.reset_ms,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(engine_error_code(err)),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn eval_check(
    engine: &Engine<MonotonicClock>,
    req_id: u32,
    flags: u8,
    key_hash: u64,
    limit: u32,
    period_ms: u32,
    burst: u32,
    cost: u32,
    now_ns: u64,
    current_ms: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
) -> BinaryResponse {
    let is_sw = (flags & FLAG_SLIDING_WINDOW) != 0;
    let is_peek = (flags & FLAG_PEEK) != 0;
    let is_consume = (flags & FLAG_CONSUME) != 0;
    let is_refund = (flags & FLAG_REFUND) != 0;

    let result = if is_sw {
        SlidingWindowParams::new(limit, period_ms, cost).and_then(|params| {
            if is_refund {
                let _ = engine.refund_sliding_window(key_hash, params)?;
                let peek_p = SlidingWindowParams::new(limit, period_ms, 0)?;
                engine.peek_sliding_window(key_hash, peek_p)
            } else if is_consume {
                engine.consume_sliding_window_at(key_hash, params, current_ms)
            } else if is_peek {
                engine.peek_sliding_window(key_hash, params)
            } else {
                engine.check_sliding_window_at(key_hash, params, current_ms)
            }
        })
    } else {
        GcraParams::new(limit, period_ms, burst, cost).and_then(|params| {
            if is_refund {
                let _ = engine.refund_gcra(key_hash, params)?;
                let peek_p = GcraParams::new(limit, period_ms, burst, 0)?;
                engine.peek_gcra(key_hash, peek_p)
            } else if is_consume {
                engine.consume_gcra_at(key_hash, params, now_ns)
            } else if is_peek {
                engine.peek_gcra(key_hash, params)
            } else {
                engine.check_gcra_at(key_hash, params, now_ns)
            }
        })
    };

    match result {
        Ok(dec) => {
            if dec.allowed {
                *allowed_cnt += 1;
            } else {
                *denied_cnt += 1;
            }
            BinaryResponse {
                req_id,
                allowed: dec.allowed,
                flags: 0,
                remaining: dec.remaining,
                retry_after_ms: dec.retry_after_ms,
                reset_ms: dec.reset_ms,
            }
        }
        Err(err) => {
            *error_cnt += 1;
            BinaryResponse {
                req_id,
                allowed: false,
                flags: pack_error_flags(engine_error_code(err)),
                remaining: 0,
                retry_after_ms: 0,
                reset_ms: 0,
            }
        }
    }
}

/// Handles a pipelined RESP2 connection (`CL.THROTTLE`, `PING`, `QUIT`) with zero
/// per-request heap allocations.
pub async fn handle_resp_connection<S>(
    mut stream: S,
    engine: Arc<Engine<MonotonicClock>>,
    metrics: Arc<Metrics>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut read_buf = vec![0u8; CONN_BUF_CAP];
    let mut filled = 0usize;
    let mut write_buf = Vec::with_capacity(CONN_BUF_CAP);

    loop {
        if filled == read_buf.len() {
            return;
        }
        let n = match stream.read(&mut read_buf[filled..]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        filled += n;

        let batch_start_ns = engine.clock().now_ns();
        let mut cursor = 0usize;
        let mut allowed_cnt = 0u64;
        let mut denied_cnt = 0u64;
        let mut error_cnt = 0u64;
        let mut should_close = false;
        write_buf.clear();

        loop {
            match resp::decode_command(&read_buf[cursor..filled]) {
                Ok(Some((cmd, consumed))) => {
                    cursor += consumed;
                    match cmd {
                        RespCommand::ClThrottle {
                            key,
                            max_burst,
                            count_per_period,
                            period_sec,
                            quantity,
                        } => dispatch_cl_throttle(
                            &engine,
                            key,
                            max_burst,
                            count_per_period,
                            period_sec,
                            quantity,
                            batch_start_ns,
                            &mut allowed_cnt,
                            &mut denied_cnt,
                            &mut error_cnt,
                            &mut write_buf,
                        ),
                        RespCommand::Ping(msg) => resp::encode_pong(msg, &mut write_buf),
                        RespCommand::Quit => {
                            resp::encode_ok(&mut write_buf);
                            should_close = true;
                            break;
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    error_cnt += 1;
                    resp::encode_error(&err.to_string(), &mut write_buf);
                    should_close = true;
                    break;
                }
            }
        }

        if cursor > 0 {
            if cursor < filled {
                read_buf.copy_within(cursor..filled, 0);
            }
            filled -= cursor;
        }

        if !write_buf.is_empty() && stream.write_all(&write_buf).await.is_err() {
            return;
        }

        let batch_dur_us = engine.clock().now_ns().saturating_sub(batch_start_ns) / 1_000;
        metrics.record_resp_batch(allowed_cnt, denied_cnt, error_cnt, batch_dur_us);

        if should_close {
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn dispatch_cl_throttle(
    engine: &Engine<MonotonicClock>,
    key: &[u8],
    max_burst: u32,
    count_per_period: u32,
    period_sec: u32,
    quantity: u32,
    batch_start_ns: u64,
    allowed_cnt: &mut u64,
    denied_cnt: &mut u64,
    error_cnt: &mut u64,
    write_buf: &mut Vec<u8>,
) {
    let total_limit = max_burst.saturating_add(1);
    let period_ms = period_sec.saturating_mul(1_000);
    let Ok(params) = GcraParams::new(count_per_period, period_ms, total_limit, quantity) else {
        *error_cnt += 1;
        resp::encode_error("ERR invalid CL.THROTTLE parameters", write_buf);
        return;
    };

    let key_hash = hash_bytes(key);
    let Ok(dec) = engine.check_gcra_at(key_hash, params, batch_start_ns) else {
        *error_cnt += 1;
        resp::encode_error("ERR key algorithm mismatch", write_buf);
        return;
    };

    if dec.allowed {
        *allowed_cnt += 1;
    } else {
        *denied_cnt += 1;
    }
    let retry_sec = if dec.allowed {
        -1
    } else {
        i64::from(dec.retry_after_ms.div_ceil(1_000))
    };
    let reset_sec = i64::from(dec.reset_ms.div_ceil(1_000));
    resp::encode_cl_throttle_reply(
        dec.allowed,
        total_limit,
        dec.remaining,
        retry_sec,
        reset_sec,
        write_buf,
    );
}

/// Handles a minimal HTTP/1.1 admin connection serving `/metrics` and `/healthz`.
pub async fn handle_admin_connection<S>(
    mut stream: S,
    engine: Arc<Engine<MonotonicClock>>,
    cluster: Option<Arc<ClusterNode>>,
    metrics: Arc<Metrics>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut buf = [0u8; 2048];
    let n = match stream.read(&mut buf).await {
        Ok(0) | Err(_) => return,
        Ok(n) => n,
    };

    let req_line = core::str::from_utf8(&buf[..n])
        .ok()
        .and_then(|s| s.lines().next())
        .unwrap_or("");

    let (status, content_type, body) = if req_line.starts_with("GET /metrics") {
        let cluster_stats = cluster.as_ref().map(|c| c.stats());
        let payload = metrics.render_prometheus(engine.stats(), cluster_stats);
        (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            payload,
        )
    } else if req_line.starts_with("GET /healthz") {
        ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string())
    } else {
        (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".to_string(),
        )
    };

    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(body.as_bytes()).await;
}
