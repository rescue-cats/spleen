---
id: ADR-0005
title: Binary Wire Protocol, Optional RESP Listener, and Tokio Single-Node Daemon
status: accepted
date: "2026-12-26"
updated: "2026-12-26"
summary: Use Tokio (epoll + SO_REUSEPORT) over Arc<Engine> with the spec 8-byte op-framed zero-copy binary protocol, optional RESP CL.THROTTLE listener, and zero-alloc Prometheus metrics.
applies_to:
  - crates/proto/**
  - crates/server/**
  - benches/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - proto
  - server
  - tokio
  - wire-protocol
  - resp
  - metrics
  - phase-2
relates_to:
  - ADR-0006
  - ADR-0007
depends_on:
  - ADR-0001
  - ADR-0002
  - ADR-0003
  - ADR-0004
---

# Binary Wire Protocol, Optional RESP Listener, and Tokio Single-Node Daemon

## Context and Problem Statement

Phase 2 wraps `crates/engine` in a minimal network daemon (`crates/server` + `crates/proto`) serving high-concurrency TCP and Unix-domain-socket traffic with minimal serialization overhead and zero hot-path heap allocations. The networking layer must interoperate cleanly with `Arc<Engine>` (`Send + Sync`), run inside standard Docker containers without elevated `io_uring` privileges, seamlessly support Phase 3 `tonic` gRPC on the same runtime, support pipelined batching of multiple requests per `read()`, optionally expose a `redis-cell`-compatible `CL.THROTTLE` RESP listener for apples-to-apples benchmarking against Redis/Valkey, and export Prometheus metrics on a separate admin port without allocating on the data plane.

## Considered Options

- Tokio (`epoll` + `SO_REUSEPORT`) + Spec 8B header with op-determined framing + optional `--resp-addr` RESP `CL.THROTTLE` + lock-free Prometheus histograms
- Thread-per-core `monoio`/`compio` (`io_uring`) + SPSC cross-core routing
- Universal 12B binary header with explicit `payload_len: u32` on every frame

## Decision Outcome

Build the single-node network daemon on **Tokio** (multi-threaded `epoll` runtime with `SO_REUSEPORT` and `TCP_NODELAY`) sharing `Arc<Engine>` across workers, enforcing strict domain boundaries so `crates/proto` owns all wire codecs/parsers and `crates/server` acts strictly as the composition root and I/O loop: (1) **Compact Binary Wire Protocol (`crates/proto`)**: Use zero-copy little-endian slices (`zerocopy` or manual fixed-offset decoding) with an 8-byte header `[magic: u8, version: u8, op: u8, flags: u8, req_id: u32]` and op-determined payload framing: `CHECK` (`op=1`) carries an exact 24-byte body `[key_hash: u64, limit: u32, period_ms: u32, burst: u32, cost: u32]` and returns an exact 20-byte response `[req_id: u32, allowed: u8, flags: u8, _pad: u16, remaining: u32, retry_after_ms: u32, reset_ms: u32]`; variable-length ops (`CHECK_RAW`, `MULTI_CHECK`, etc.) include a leading `payload_len: u16` / `count: u16` right after the 8-byte header; Phase 3 lease-returning ops (`RESERVE`, `ACQUIRE`) return a 28-byte response appending `lease_id: u64`. Each connection uses pre-allocated reusable read/write buffers to drain and flush pipelined batches across a single `read()`/`write_all()` cycle with zero per-request heap allocation. (2) **Optional RESP Subset (`crates/proto` + `crates/server`)**: When `--resp-addr` is configured, bind a secondary listener parsing `CL.THROTTLE <key> <max_burst> <count_per_period> <period> [quantity]` into fixed per-connection buffers (disabled with zero overhead if unset). (3) **Admin Metrics (`crates/server`)**: Bind a separate admin HTTP listener exposing `/metrics` (requests/sec, allowed/denied, slot evictions, p50/p99/p99.9 latencies) backed by pre-allocated lock-free `AtomicU64` counters and log-linear latency buckets formatted only upon scrape.

## Consequences

### Positive

- Exact fidelity to the compact 32-byte `CHECK` request (8B header + 24B body) and 20-byte `CHECK` response, enabling zero-copy little-endian parsing and high pipelined throughput per `read()` syscall.
- Tokio multi-threaded runtime with `SO_REUSEPORT` and `TCP_NODELAY` runs portably in standard Docker containers without `io_uring` seccomp exemptions and natively hosts Phase 3 `tonic` gRPC.
- Optional `--resp-addr` `CL.THROTTLE` compatibility allows drop-in benchmarking against Redis/Valkey + `redis-cell` with zero runtime overhead when disabled.
- Pre-allocated lock-free log-linear `AtomicU64` histograms keep Prometheus `/metrics` instrumentation strictly zero-allocation on the hot path.

### Negative

- Frame decoders must dispatch on `op` to determine fixed vs. variable frame lengths rather than relying on a uniform length prefix in the header.
- Tokio (`epoll`) has higher per-syscall overhead than `io_uring` for unbatched 1-request-per-read workloads, making pipelined batching important for peak single-node throughput.

