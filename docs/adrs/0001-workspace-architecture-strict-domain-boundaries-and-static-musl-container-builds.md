---
id: ADR-0001
title: Workspace Architecture, Strict Domain Boundaries, and Static musl Container Builds
status: accepted
date: "2026-12-26"
summary: Standardize on Rust 1.100+ (Edition 2024), strict 4-crate domain boundaries, and a Container-First Debian-to-scratch static musl build pipeline.
applies_to:
  - Cargo.toml
  - Dockerfile
  - .dockerignore
  - crates/**
  - benches/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - architecture
  - workspace
  - domain-boundaries
  - rust-1-100
  - docker
  - musl
  - phase-1
---

# Workspace Architecture, Strict Domain Boundaries, and Static musl Container Builds

## Context and Problem Statement

Spleen is a single-binary, high-throughput, low-latency distributed rate limiter and sliding-window state store written in Rust. Its non-negotiable engineering constraints require: (1) a zero-dependency static `x86_64-unknown-linux-musl` binary, (2) zero heap allocations on the request hot path, (3) at most 32 bytes per active rate-limit key in a pre-allocated slab, (4) a strictly lock-free data plane (`AtomicU64`/`AtomicU128` CAS loops, no `Mutex`/`RwLock`), (5) zero external state dependencies, and (6) strictly phased execution where Phase N+1 cannot start until Phase N verification gates and benchmarks pass. All compilation, testing, and benchmarking must execute inside reproducible Docker containers rather than host toolchains, targeting Rust 1.100+ (Edition 2024). Without Cargo-enforced domain boundaries, networking, wire codecs, Envoy gRPC types, and SWIM clustering tend to leak into the lock-free storage engine, breaking determinism, `loom` verification, and zero-allocation invariants.

## Considered Options

- Debian Rust 1.100+ builder + `cargo-chef` + `x86_64-unknown-linux-musl` -> `scratch` runtime with strict 4-crate domain boundaries
- Alpine `rust:alpine` builder -> `scratch` runtime with strict 4-crate domain boundaries
- Single monolithic crate with internal modules only (no Cargo-enforced domain boundaries)

## Decision Outcome

Adopt a strict 4-crate Cargo workspace (`crates/engine`, `crates/proto`, `crates/cluster`, `crates/server`) plus `benches/` targeting **Rust 1.100+** (MSRV `1.100`, Edition `2024`), built via a Container-First multi-stage `Dockerfile` (Debian `rust:1.100+` builder with `cargo-chef`, BuildKit cache mounts, `x86_64-unknown-linux-musl`, `-C target-feature=+cmpxchg16b`, and LTO -> `FROM scratch` non-root UID 65532 runtime, with named `--target test`, `--target bench`, `--target builder`, and `--target runtime` stages). Enforce strict unidirectional domain boundaries: (1) `crates/engine` is the pure Storage & Algorithms domain with ZERO dependencies on networking (`tokio`, `hyper`, `tonic`, `socket2`), wire/config serialization (`serde`, `prost`), clustering (`memberlist`), or ambient OS clocks (requires an injected `Clock` trait); (2) `crates/proto` is the pure Wire & Gateway Protocol domain (binary wire frames, optional RESP `CL.THROTTLE` parser, Envoy RLS v3 protobuf/descriptor mapping) with ZERO dependency on `crates/engine` slab internals or `crates/cluster`; (3) `crates/cluster` is the Distributed Membership, Routing & Leasing domain (SWIM, Maglev ring, heavy-hitter sketch, token leasing, delta-CRDTs) depending only on `crates/proto` framing and narrow domain traits/DTOs without accessing raw `Slot`/`Bucket` layouts; (4) `crates/server` is the thin Composition Root wiring CLI/config, Tokio listeners, metrics, and the three domain crates, containing zero rate-limiting or slab math. Boundaries are enforced via `pub(crate)` encapsulation, explicit crate `Cargo.toml` dependency policies, and automated `cargo tree` boundary verification inside the Docker `test` target.

## Consequences

### Positive

- Zero-dependency static `x86_64-unknown-linux-musl` binary packaged into a minimal non-root `scratch` image with no external state stores (no Redis, Valkey, or etcd).
- Strict domain boundaries keep `crates/engine` completely pure, deterministic, and testable with `loom` and `criterion` without networking, serialization, or gossip dependencies.
- Debian Rust 1.100+ builder with `cargo-chef` and BuildKit cache mounts avoids Alpine `protoc`/proc-macro linking friction while delivering fast incremental rebuilds.
- Mechanical boundary enforcement via Cargo workspace dependency hygiene prevents architectural drift across Phases 1–4.

### Negative

- Cross-crate refactors require explicit trait or DTO boundaries rather than reaching into internal structs across crates.
- Enabling `-C target-feature=+cmpxchg16b` requires x86_64 CPUs with CMPXCHG16B support (standard on virtually all server/desktop x86_64 hardware since ~2006).
- Enforcing Rust 1.100+ MSRV and Container-First Docker builds requires Docker BuildKit for all compilation, testing, and benchmarking workflows.

