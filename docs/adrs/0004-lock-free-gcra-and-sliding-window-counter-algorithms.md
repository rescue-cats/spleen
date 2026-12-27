---
id: ADR-0004
title: Lock-Free GCRA and Sliding-Window Counter Algorithms
status: accepted
date: "2026-12-26"
summary: Specify lock-free GCRA (single 64-bit CAS) and Sliding-Window Counter (single 128-bit AtomicU128 CAS with 32-bit counters and linear interpolation).
applies_to:
  - crates/engine/**
  - benches/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - engine
  - gcra
  - sliding-window
  - atomic-u128
  - algorithms
  - phase-1
depends_on:
  - ADR-0002
  - ADR-0003
---

# Lock-Free GCRA and Sliding-Window Counter Algorithms

## Context and Problem Statement

Phase 1 requires two core lock-free rate-limiting algorithms inside `crates/engine` fitting within the 16-byte state payload `(state_a, state_b)` of each 32-byte `Slot`: (1) GCRA (Generic Cell Rate Algorithm) supporting `limit`, `period_ms`, `burst`, and weighted `cost > 1`; and (2) Sliding-Window Counter with linear interpolation between current and previous windows. Naive dual-`AtomicU64` sliding windows suffer from a torn-shift race when two threads cross a window boundary simultaneously, while packing both counts and a window ID into a single `AtomicU64` restricts counts to `u16::MAX` (65,535), which is insufficient for global/tenant rate limits. Both algorithms must also expose deterministic read-only inspection and compensating rollback helpers to support Phase 3 atomic multi-rule bundles cleanly without violating `crates/engine` boundaries.

## Considered Options

- GCRA via single 64-bit CAS (`state_a`) + Sliding-Window via single 128-bit `AtomicU128` CAS over `(state_a, state_b)`
- GCRA via 64-bit CAS + Sliding-Window via dual `AtomicU64` (accepts brief concurrent window-boundary skew)
- GCRA via 64-bit CAS + Sliding-Window via single `AtomicU64` packing (caps window counter at 65,535)

## Decision Outcome

Implement both core algorithms directly on the 16-byte aligned `(state_a, state_b)` payload stamped with the slot's 8-bit `gen`: (1) **GCRA (`algo = 1`)**: Pack `state_a = [gen: 8][tat_ns: 56]` (`state_b` reserved/zero). Compute `emission_interval = period_ns / limit`, `delay_variation_tolerance = emission_interval * (burst + 1)` (or exact `burst` capacity semantics documented in unit tests), `increment = emission_interval * cost`. Execute a single `AtomicU64::compare_exchange_weak` loop on `state_a` checking `gen` matches and `allow_at <= now_ns` (using 56-bit modular signed deltas); on allow, advance `new_tat = max(tat, now_ns) + increment` and compute `remaining`, `retry_after_ms = 0`, `reset_ms`; on deny, leave `state_a` untouched and return `retry_after_ms`. (2) **Sliding-Window Counter (`algo = 2`)**: Treat the 16-byte aligned `(state_a, state_b)` pair as a single `AtomicU128` (`portable-atomic::AtomicU128` or stabilized `std::sync::atomic::AtomicU128` in Rust 1.100+, with an atomic `cfg(loom)` shim for `loom` tests) laid out as `state_a = [gen: 8][window_id: 56]` and `state_b = [curr_count: 32][prev_count: 32]`. In one 128-bit CAS loop, verify `gen`, compute `curr_window = now_ms / period_ms`, shift `(curr, prev)` according to `curr_window - stored_window` (0 -> unchanged, 1 -> `(0, curr)`, >=2 -> `(0, 0)`), evaluate linear interpolation `estimated = prev * (period_ms - elapsed_in_window) / period_ms + curr`, and if `estimated + cost <= limit`, commit `(gen, curr_window, curr + cost, prev)` atomically. Both algorithms must pass Phase 1 verification gates: burst/steady-state/rollover/boundary unit tests, `loom` and high-contention stress tests, and `criterion` benchmarks (< 40 ns single-threaded GCRA, > 10M ops/sec on 8 cores, flat RSS under 10M unique keys).

## Consequences

### Positive

- GCRA executes in a single `AtomicU64::compare_exchange_weak` on `state_a`, targeting < 40 ns single-threaded and > 10M ops/sec on 8 cores.
- Sliding-Window Counter performs window advancement, `curr_count -> prev_count` rollover, and `+cost` increment in a single atomic 128-bit CAS, eliminating window-boundary race skew completely.
- 32-bit per-window counters (`u32::MAX` = 4.29B requests/window) handle global and high-volume tenant quotas without overflow.
- Full support for weighted `cost > 1`, configurable `burst`, accurate `remaining`, `retry_after_ms`, and `reset_ms` return values, plus read-only `peek` and compensating `refund` primitives needed by Phase 3 multi-rule bundles.

### Negative

- Requires hardware `cmpxchg16b` (`-C target-feature=+cmpxchg16b` on x86_64) via `portable-atomic` (or `std::sync::atomic::AtomicU128` if stabilized in our pinned Rust 1.100+ toolchain).
- Requires a lightweight `cfg(loom)` atomic wrapper emulating `AtomicU128` as a single atomic unit during `loom` exhaustive concurrency verification.
- GCRA stores a 56-bit nanosecond TAT (with 8-bit `gen`), requiring modular signed-delta math to handle ~2.28-year wraparound cleanly.

