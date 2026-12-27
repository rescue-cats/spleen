---
id: ADR-0002
title: Fixed-Size Slab Memory Layout and 64-Bit XXH3 Key Identity
status: accepted
date: "2026-12-26"
summary: Define the 32-byte cache-aligned Slot (with 16-byte-aligned state pair), 4-way 128B buckets, power-of-two sharding, and universal 64-bit XXH3 key identity.
applies_to:
  - crates/engine/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - engine
  - memory-layout
  - slab
  - hashing
  - xxh3
  - phase-1
depends_on:
  - ADR-0001
---

# Fixed-Size Slab Memory Layout and 64-Bit XXH3 Key Identity

## Context and Problem Statement

Phase 1 requires a predictable, zero-heap-allocation in-memory storage engine (`crates/engine`) capped at 32 bytes per active key, organized into 4-way set-associative buckets (2 cache lines = 128 bytes per bucket) backed by a single pre-allocated slab sized from configuration (e.g., `--memory-mb 512`). Two critical low-level constraints interact here: (1) Sliding-Window Counter requires atomic 128-bit CAS (`cmpxchg16b`) across `(state_a, state_b)`, which on `x86_64` hardware requires strict 16-byte alignment (an 8-byte-aligned offset triggers a general-protection fault / UB); and (2) storing no raw keys requires a deterministic hash identity strategy that preserves cross-protocol equivalence between pre-hashed 64-bit binary `CHECK` requests and raw-key protocols (binary `CHECK_RAW`, RESP, Envoy RLS).

## Considered Options

- 32-byte `#[repr(C, align(32))]` Slot (`key_hash`, `meta`, 16-byte-aligned `state_a`/`state_b`) in 4-way 128B buckets + 64-bit XXH3 everywhere
- 128-bit XXH3 for raw keys with splitmix64 expansion for 64-bit wire keys (breaks cross-protocol key equivalence)
- 128-bit XXH3 everywhere including binary wire protocol (+8 bytes per CHECK payload, deviates from 24-byte spec)

## Decision Outcome

Define `Slot` as `#[repr(C, align(32))]` (exact size 32 bytes, enforced via `const` assertions) with fields ordered as: bytes `0..8` `key_hash: AtomicU64`, bytes `8..16` `meta: AtomicU64` (`[algo: 8][version_gen: 8][expire_at_ms: 48]`), and bytes `16..32` 16-byte-aligned state storage housing `(state_a, state_b)` accessible as either individual `AtomicU64` (GCRA) or combined `AtomicU128` (Sliding Window). Group 4 `Slot`s into a `#[repr(C, align(64))]` `Bucket` (128 bytes = 2 cache lines). Partition the pre-allocated `Box<[Bucket]>` arena into `N` independent shards (default: power-of-two `>= num_cpus`, each shard's bucket count also power-of-two when possible or fast-mod mapped) indexed by the high bits of `key_hash` and bucket-indexed by low bits so shard and bucket selection use independent bit ranges. Standardize on 64-bit `XXH3` (`xxh3_64`) over `namespace + key` across all layers and wire protocols, remapping hash `0` to `1` so `0` remains strictly reserved for empty slots.

## Consequences

### Positive

- Guarantees strictly 32 bytes per active key slot and 128 bytes (exactly 2 x86_64 cache lines) per 4-way set-associative bucket in a single pre-allocated `Box<[Bucket]>` arena, keeping RSS completely flat under 10M+ unique keys.
- Placing `key_hash` at offset 0..8, `meta` at offset 8..16, and `(state_a, state_b)` at offset 16..32 guarantees 16-byte alignment for hardware `cmpxchg16b` (`AtomicU128`) without padding waste.
- Power-of-two sharding indexed by the high bits of `key_hash` eliminates cross-core false sharing and scales linearly across CPU cores.
- Standardizing on 64-bit XXH3 across all protocols guarantees 100% key equivalence between pre-hashed binary `CHECK` frames (exact 24-byte payload), raw-key binary frames, RESP `CL.THROTTLE`, and Envoy RLS descriptors.

### Negative

- Raw key strings are never stored in the slab, so keys cannot be enumerated or inspected by plaintext string (only hashed counts/evictions are observable).
- Standardizing on 64-bit XXH3 carries a non-zero birthday collision probability (~2.7e-6 across 10M simultaneously active keys, ~2.7e-4 at 100M keys) where two distinct keys could share a slot.
- Reordering `meta` before `(state_a, state_b)` differs slightly from naive struct field order and must be enforced with compile-time `size_of` / `align_of` / `offset_of!` assertions.

