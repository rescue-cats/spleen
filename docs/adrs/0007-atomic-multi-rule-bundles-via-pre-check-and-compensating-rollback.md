---
id: ADR-0007
title: Atomic Multi-Rule Bundles via Pre-Check and Compensating Rollback
status: accepted
date: "2026-12-26"
updated: "2026-12-26"
summary: Execute Phase 3 multi-rule bundles (K <= 32) via a lock-free, zero-alloc read-only pre-check followed by deterministic apply and compensating rollback on concurrent races.
applies_to:
  - crates/engine/**
  - crates/proto/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - engine
  - proto
  - multi-rule
  - atomicity
  - rollback
  - phase-3
relates_to:
  - ADR-0005
depends_on:
  - ADR-0001
  - ADR-0003
  - ADR-0004
---

# Atomic Multi-Rule Bundles via Pre-Check and Compensating Rollback

## Context and Problem Statement

Real-world API gateways routinely evaluate K stacked rate-limit dimensions simultaneously on a single incoming request (e.g., Client IP + API Key + Tenant + Global). If rule #4 denies the request, incrementing rules #1–#3 unfairly penalizes the client and wastes downstream quota. Phase 3 requires atomic multi-rule bundles inside `crates/engine` and `crates/proto` without breaking the lock-free, zero-heap-allocation hot-path guarantees.

## Considered Options

- Two-pass read-only pre-check + lock-free apply + compensating rollback with compile-time stack cap `K <= 32`
- Two-phase multi-slot holds/locks across sorted keys (sacrifices strict lock-freedom and adds latency on every bundle)

## Decision Outcome

Implement `check_bundle` in `crates/engine` (exposed via `MULTI_CHECK` in `crates/proto` and multi-descriptor Envoy RLS requests) as a strictly lock-free, zero-allocation two-pass protocol bounded by a compile-time stack cap `MAX_BUNDLE_RULES = 32`: (1) Validate `0 < rules.len() <= MAX_BUNDLE_RULES` and reject impossible rules (`cost > capacity` or `limit == 0`) before touching any slot; (2) **Pass 1 (Read-Only Pre-Check)**: Peek every rule in the bundle without modifying any atomic state—if any rule would deny, immediately return the denying rule's index and retry metadata with zero mutations; (3) **Pass 2 (Atomic Apply with Compensating Rollback)**: Deduplicate/order operations deterministically and apply each rule `i = 0..K-1`, recording applied deltas into a stack-allocated `[AppliedDelta; MAX_BUNDLE_RULES]`. If rule `j` fails due to a concurrent race after Pass 1, immediately execute lock-free compensating refunds in reverse order across `0..j-1` (subtracting `cost` from Sliding-Window `curr_count` saturating at 0 if still in the same window, or subtracting `emission_interval * cost` from GCRA TAT clamped to `now_ns`) and return denied.

## Consequences

### Positive

- Strictly lock-free and zero heap allocations on the hot path using fixed-size stack arrays (`[AppliedRule; 32]`).
- Pass 1 read-only pre-check rejects ~99% of denied bundles under steady overload without mutating a single slot or incurring any rollback traffic.
- Deterministic key-hash ordering prevents livelock/contention amplification and guarantees that a denied rule `#j` leaves rules `#1..#(j-1)` unincremented after completion.

### Negative

- Bundles are capped at a compile-time maximum of `MAX_BUNDLE_RULES = 32` rules per request to guarantee stack-only zero-allocation execution (requests with `K > 32` are rejected upfront).
- During a rare concurrent race between Pass 1 and Pass 2 where rule `j` is exhausted by another thread, another concurrent reader could momentarily observe rules `0..j-1` incremented for a few nanoseconds before compensating rollback completes.

