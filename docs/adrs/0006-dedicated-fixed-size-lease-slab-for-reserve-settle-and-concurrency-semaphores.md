---
id: ADR-0006
title: Dedicated Fixed-Size Lease Slab for Reserve/Settle and Concurrency Semaphores
status: accepted
date: "2026-12-26"
updated: "2026-12-26"
summary: Back Phase 3 Reserve/Settle and Concurrency Semaphores with an optional, eviction-isolated, fixed-size lease slab providing exact O(1) idempotent settlement and TTL reclamation.
applies_to:
  - crates/engine/**
  - crates/proto/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - engine
  - leases
  - reserve-settle
  - semaphores
  - llm-quotas
  - phase-3
relates_to:
  - ADR-0005
depends_on:
  - ADR-0001
  - ADR-0002
  - ADR-0003
---

# Dedicated Fixed-Size Lease Slab for Reserve/Settle and Concurrency Semaphores

## Context and Problem Statement

Phase 3 introduces two stateful lease primitives inside `crates/engine`: (1) Two-Phase `RESERVE(key, estimated_cost, ttl_ms) -> lease_id` / `SETTLE(key, lease_id, actual_cost)` for LLM token and metered quotas, where unsettled reservations auto-expire after `ttl_ms`; and (2) In-Flight Concurrency Semaphores `ACQUIRE(key, max_concurrency, lease_ttl_ms) -> lease_id` / `RELEASE(key, lease_id)` that automatically reclaim leaked leases from crashed workers. A single active key can hold dozens or thousands of simultaneous in-flight leases, each with distinct `lease_id`, `estimated_cost`, and `expire_at_ms`, which cannot fit inside a single 32-byte key slot without sacrificing exactness or idempotency. Placing lease slots inside the primary key slab is also unsafe because random IP rate-limit churn could evict an active semaphore or reservation slot.

## Considered Options

- Dedicated configurable fixed-size lease slab carved from `--memory-mb` (0 overhead if unused, eviction-isolated)
- Unified 32-byte slab mixing rate-limit keys and individual lease slots (vulnerable to cross-eviction of active leases)
- Single 32-byte key slot with self-describing encoded `lease_id` and time-bucketed counters (coarse TTLs and no double-settle idempotency)

## Decision Outcome

Allocate an optional, dedicated, fixed-size **Lease Slab** (configured via `--lease-memory-mb` or a configurable fraction of `--memory-mb`, defaulting to disabled / 0 bytes when lease primitives are unused) strictly isolated from the primary rate-limit key slab: (1) Each pre-allocated 32-byte `LeaseSlot` stores `(key_hash, lease_meta [state_flags | gen | expire_at_ms], cost_or_weight, parent_link_or_seq)` with zero hot-path heap allocation; (2) `lease_id: u64` encodes `(shard_id, lease_slot_index, generation)` for O(1) direct-indexed lookup and ABA-safe validation on `SETTLE` and `RELEASE`; (3) `RESERVE` atomically deducts `estimated_cost` from the parent key slot and claims a free/expired `LeaseSlot`; `SETTLE` atomically transitions the `LeaseSlot` from `ACTIVE` to `SETTLED` (making retries idempotent) and applies the signed delta `(actual_cost - estimated_cost)` (refunding unused tokens or debiting overage) to the parent key slot; (4) `ACQUIRE` / `RELEASE` tracks in-flight concurrency against `max_concurrency`, lazily reclaiming expired `LeaseSlot`s belonging to the key when `now_ms > expire_at_ms` so crashed workers never permanently leak permits; (5) if the lease slab reaches 100% unexpired capacity, return an explicit `LeaseTableFull` error rather than silently evicting an active lease.

## Consequences

### Positive

- Strong eviction isolation: bursts of ephemeral rate-limit keys in the primary key slab can never evict an active concurrency lease or an unsettled LLM reservation.
- Strictly zero heap allocations on the hot path and zero memory overhead when Phase 3 lease primitives are not configured.
- Exact O(1) `SETTLE` refund/overage calculation and idempotent double-`SETTLE` / double-`RELEASE` protection via per-lease state flags and generation-encoded `lease_id`.
- Automatic reclamation of leaked leases from crashed workers once `ttl_ms` / `lease_ttl_ms` elapses without external timers or background GC.

### Negative

- Operators enabling Phase 3 lease primitives must size the dedicated lease slab (e.g., `--lease-memory-mb` or percentage of `--memory-mb`), and requests exceeding active lease table capacity receive an explicit `LeaseTableFull` backpressure error.
- Reclaiming expired leases lazily without background GC requires tracking parent-key active counts carefully (bounded lazy reclamation on `ACQUIRE` / `RESERVE` or epoch-indexed lease validation).

