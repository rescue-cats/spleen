---
id: ADR-0010
title: Adaptive Hot-Key Token Leasing and Opt-In Delta-CRDT Broadcasts
status: accepted
date: "2026-12-26"
updated: "2026-12-26"
summary: Detect hot keys with a zero-alloc heavy-hitter sketch, serving them locally via default Adaptive Token Leasing (bounded overshoot) and opt-in 10–25ms Delta-CRDT PN-Counter UDP broadcasts.
applies_to:
  - crates/cluster/**
  - crates/proto/**
  - crates/server/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - cluster
  - hot-keys
  - token-leasing
  - crdt
  - heavy-hitter
  - phase-4
depends_on:
  - ADR-0001
  - ADR-0003
  - ADR-0009
---

# Adaptive Hot-Key Token Leasing and Opt-In Delta-CRDT Broadcasts

## Context and Problem Statement

Under strict consistent-hash routing (`ADR-0009`), a single global or celebrity key (e.g., a tenant-wide quota or viral endpoint) routes 100% of cluster traffic to one Maglev owner node, turning that node into a CPU/network bottleneck and exposing non-owner requests to cross-node RTT. Phase 4 requires an adaptive hot-key tier in `crates/cluster` that automatically detects hot keys with zero hot-path heap allocations, keeps local hot-key p99 latency under 1 ms even under 50ms inter-node RTT, and bounds worst-case cluster overshoot within configured margins while also offering an eventual CRDT mode for massive-fanout global counters.

## Considered Options

- Fixed-size heavy-hitter sketch + Adaptive Token Leasing (default hot-key mode, bounded overshoot) + Opt-in Delta-CRDT PN-Counter UDP broadcasts
- Adaptive Token Leasing only (omit Delta-CRDT mode)
- Delta-CRDT broadcast only for all hot keys (unbounded burst overshoot during broadcast intervals)

## Decision Outcome

Implement a two-mode adaptive hot-key subsystem inside `crates/cluster` driven by a fixed-size, pre-allocated per-node heavy-hitter detector (Count-Min Sketch / Space-Saving table with zero hot-path allocations): (1) **Default Hot-Key Mode — Adaptive Token Leasing (Bounded Overshoot)**: When a non-owner node observes a key's local request rate crossing the configured hot-key threshold, it asynchronously requests a short-lived **token lease** (e.g., `N` tokens valid for relative `lease_ttl_ms = 100ms`, sized adaptively from local rate and remaining owner capacity) from the Maglev owner over the existing multiplexed TCP peer mesh (`ADR-0009`). While the local lease has remaining tokens and has not expired against the local monotonic clock (`ADR-0003`), requests are served locally via lock-free atomic decrement in nanoseconds (p99 < 1 ms), with background prefetch renewal before exhaustion; when the owner cannot grant a full lease (near quota exhaustion), lease sizes shrink automatically to 1 or fall back to strict 1-hop forwarding, bounding worst-case cluster overshoot within the configured lease margin. (2) **Opt-In Eventual Mode — Delta-CRDT PN-Counter Broadcast**: For rules explicitly configured as `eventual-crdt` (such as global sliding-window counters), nodes accumulate compact per-key local counter deltas in a fixed-size delta buffer and broadcast batched delta packets over UDP to peers every 10–25ms, merging remote per-node contributions idempotently via PN-Counter CRDT semantics. Verify both strict forwarding recovery and hot-key overshoot/latency bounds under 3-node and 5-node local cluster fault-injection tests (packet loss, 50ms artificial RTT, and simulated split-brain).

## Consequences

### Positive

- Serves hot-key requests locally in nanoseconds (keeping p99 < 1 ms even under artificial 50ms inter-node RTT) without hammering the single Maglev owner node.
- Fixed-size pre-allocated heavy-hitter sketch (Count-Min Sketch or Space-Saving) preserves strictly zero hot-path heap allocations.
- Relative-TTL leases (`lease_ttl_ms`, e.g., 100ms) align cleanly with `ADR-0003`'s monotonic clock model, eliminating cross-node clock-skew bugs.
- Opt-in Delta-CRDT PN-Counter UDP broadcasts (10–25ms flush) give operators an ultra-low-coordination eventual mode for massive-fanout global sliding-window counters when desired.

### Negative

- Token leasing introduces a strictly bounded cluster-wide overshoot up to `lease_size * (num_non_owners)` when a hot key approaches exhaustion across multiple nodes simultaneously.
- Supporting an opt-in Delta-CRDT UDP broadcast mode alongside token leasing adds a second replication path that must be tested under packet-loss and split-brain fault injection.
- Heavy-hitter sketches have small probabilistic false-positive rates on near-threshold keys (harmlessly promoting a warm key to short-lived leasing, never violating safety).

