---
id: ADR-0003
title: Lock-Free Slot Concurrency, Zero-Tombstone Eviction, and Monotonic Clock Model
status: accepted
date: "2026-12-26"
summary: Establish the lock-free generation-stamped CAS and odd/even claim protocol, zero-tombstone earliest-expiry eviction, injectable monotonic clock, and edge-case error semantics.
applies_to:
  - crates/engine/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - engine
  - lock-free
  - concurrency
  - eviction
  - clock
  - phase-1
depends_on:
  - ADR-0001
  - ADR-0002
---

# Lock-Free Slot Concurrency, Zero-Tombstone Eviction, and Monotonic Clock Model

## Context and Problem Statement

A 32-byte `Slot` (`key_hash`, `meta`, `state_a`, `state_b`) is wider than any single hardware CAS instruction. Under `Send + Sync` multi-threaded access (Tokio worker pool over `Arc<Engine>`), Thread A may be updating an active key `K1` in slot `i` at the exact instant Thread B selects slot `i` for eviction and overwrites it with `K2`. We must guarantee zero torn reads, zero lost updates, and zero ABA state corruption without `Mutex`/`RwLock` or tombstones. Furthermore, GCRA and expiration checks require a clock immune to NTP backward steps while supporting deterministic unit testing of 56-bit nanosecond and 48-bit millisecond rollover. Finally, edge cases around impossible requests (`cost > capacity`, `limit == 0`) and cross-algorithm key collisions must have unambiguous, DoS-resistant semantics.

## Considered Options

- Generation-stamped CAS + odd/even claim bit in `meta` + zero-tombstone earliest-`expire_at` eviction + injectable `CLOCK_MONOTONIC` trait
- Dual `AtomicU128` halves with sentinel `key_hash` during eviction
- Per-bucket atomic spinlock bit (violates lock-free hot-path requirement)
- Wall-clock `CLOCK_REALTIME` with defensive clamping on backward NTP jumps

## Decision Outcome

Implement a lock-free `Send + Sync` slot concurrency protocol combining generation-stamped CAS with an odd/even claim bit in `meta`: (1) `meta` packs `[algo: 8][gen: 8][expire_at_ms: 48]` where even `gen` denotes a quiescent slot and odd `gen` (`CLAIMING`) denotes an in-progress cold-path claim/eviction; (2) on lookup/update of an existing key, verify `key_hash` and even `gen`, verify `algo` matches (returning `AlgorithmMismatch` otherwise), and execute a single lock-free CAS on `state_a` (or `(state_a, state_b)`) whose top 8 bits carry `gen`, mathematically rejecting any stale CAS after eviction; refresh `meta.expire_at_ms` via CAS only if the new expiry strictly extends the current value; (3) on miss, reject impossible requests (`cost > capacity` or `limit == 0`) immediately without touching the slab; otherwise scan the 4-way bucket for the first empty slot (`key_hash == 0`), else the first expired slot (`now_ms > meta.expire_at_ms`), else the slot with the smallest `expire_at_ms` (zero-tombstone lazy overwrite); (4) claim the chosen victim by CASing `meta` from even `gen` to odd `gen + 1`, writing `key_hash` and initial state stamped with `gen + 2` (wrapping in 8 bits), and Release-storing `meta` with `(new_algo, gen + 2, new_expire_at_ms)`; competing probes observing an odd `gen` retry via bounded `spin_loop` with `thread::yield_now` fallback. Drive all engine timestamps from an injectable `Clock` trait backed in production by process-relative `CLOCK_MONOTONIC` (nanoseconds + milliseconds) using modular signed-delta rollover arithmetic for 56-bit nanosecond TATs and 48-bit millisecond expirations, and exchange only relative TTLs (`ttl_ms`, `retry_after_ms`) across wire and cluster boundaries.

## Consequences

### Positive

- Steady-state updates on existing keys are strictly lock-free (`AtomicU64`/`AtomicU128` CAS) with zero writes to `meta` unless `expire_at` advances.
- Embedding the 8-bit `slot_gen` inside `state_a` mathematically eliminates ABA corruption when a delayed hot-path CAS races with slot eviction.
- Zero tombstones, zero `free()`, and zero background GC threads; earliest-`expire_at` eviction naturally sacrifices short-window keys before long-horizon quotas under bucket pressure.
- Process-relative `CLOCK_MONOTONIC` via an injectable `Clock` trait is immune to NTP clock jumps and enables deterministic millisecond/nanosecond rollover testing via `FakeClock`.
- Rejecting impossible requests (`cost > capacity` or `limit == 0`) before touching the slab eliminates slot-pollution DoS vectors.

### Negative

- If a thread is OS-preempted during the ~5ns cold-path slot claim/eviction window (while `meta.version_gen` is odd), concurrent probes to that specific slot must retry (`spin_loop` with `yield_now` fallback).
- 56-bit nanosecond timestamps wrap after ~2.28 years of continuous uptime, requiring modular signed-delta rollover arithmetic covered by dedicated rollover unit tests.
- Returning `AlgorithmMismatch` on cross-algorithm collisions means operators must namespace keys per algorithm/policy rather than reusing an identical key hash across GCRA and Sliding Window.

