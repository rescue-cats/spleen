---
id: ADR-0008
title: Envoy RLS v3 gRPC Adapter, Hot-Reloadable YAML Rules, and Deferred C FFI
status: accepted
date: "2026-12-26"
updated: "2026-12-27"
summary: Implement Envoy RLS v3 gRPC via tonic/prost with ArcSwap hot-reloaded YAML descriptor configs on the shared Tokio runtime, deferring optional C FFI to a separate future crate.
applies_to:
  - crates/proto/**
  - crates/server/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - proto
  - envoy-rls
  - grpc
  - tonic
  - yaml
  - ffi
  - phase-3
relates_to:
  - ADR-0012
depends_on:
  - ADR-0001
  - ADR-0005
  - ADR-0006
  - ADR-0007
---

# Envoy RLS v3 gRPC Adapter, Hot-Reloadable YAML Rules, and Deferred C FFI

## Context and Problem Statement

Phase 3 requires drop-in API gateway compatibility via Envoy's `envoy.service.ratelimit.v3.RateLimitService::ShouldRateLimit` gRPC interface, supporting `RateLimitRequest.descriptors`, `hits_addend`, and `QuotaMode` (`CHECK_AND_CONSUME`, `CHECK`, `CONSUME`) driven by a hot-reloadable configuration file. We must also decide the boundary and timing of the optional `extern "C"` FFI (`cbindgen`) without bloating Phase 3 or polluting `crates/engine` with serialization or FFI concerns.

## Considered Options

- `tonic` + `prost` Envoy RLS v3 gRPC adapter with `ArcSwap` hot-reloaded YAML descriptor configs; defer optional C FFI to a future `crates/ffi` crate
- TOML descriptor configuration format instead of Envoy-ecosystem YAML
- Include both YAML/TOML configs and `cbindgen` C FFI directly inside Phase 3 core crates

## Decision Outcome

Implement the Envoy RLS v3 gRPC adapter in `crates/proto` (and mount its listener in `crates/server` on the shared Tokio runtime) using `tonic` + `prost`: (1) Implement `envoy.service.ratelimit.v3.RateLimitService::ShouldRateLimit`, translating incoming `(domain, descriptors, hits_addend)` into pre-hashed 64-bit `XXH3` rule lookups executed atomically via `ADR-0007` multi-rule bundles; (2) Map Envoy `QuotaMode` cleanly to engine primitives: `CHECK_AND_CONSUME` -> standard atomic check-and-deduct, `CHECK` -> read-only peek (no state mutation), `CONSUME` -> unconditional deduct/settle; (3) Load policy rules from Envoy-compatible **YAML** files compiled off-the-hot-path into an immutable lookup trie/table published via lock-free `ArcSwap`, reloaded on file watch / `SIGHUP` with validation before swap; (4) Verify end-to-end compatibility using a Docker Compose integration test pairing real Envoy (`envoy.filters.http.ratelimit`) with the `spleen` daemon; (5) Defer the optional `extern "C"` FFI (`cbindgen`) to a dedicated, optional future crate (`crates/ffi`) so Phase 3 remains focused and `crates/engine` stays pure Rust.

## Consequences

### Positive

- Drop-in compatibility with Envoy's `envoy.filters.http.ratelimit` filter using the familiar Envoy YAML descriptor hierarchy (`domain` + nested `descriptors`).
- Runs directly on the shared Tokio runtime (`ADR-0005`) with zero dual-runtime bridge latency, translating multi-descriptor requests cleanly onto `ADR-0007` atomic bundles and `QuotaMode` (`CHECK_AND_CONSUME`, `CHECK`, `CONSUME`).
- Hot-reloading compiled descriptor rule trees via lock-free `ArcSwap` guarantees zero lock contention and zero downtime during policy updates.
- Preserves strict domain boundaries: `crates/proto` owns Envoy gRPC definitions and YAML rule compilation, while `crates/engine` remains completely unaware of gRPC, YAML, or Envoy.

### Negative

- Protobuf decoding via `tonic`/`prost` allocates per gRPC request inside the gRPC codec layer (inherent to HTTP/2 + protobuf), though engine calls remain strictly zero-alloc.
- Deferring the optional C FFI (`cbindgen`) to a future `crates/ffi` crate means in-process Go/Python/Node/C++ embedding is not part of the Phase 3 verification gate.

