---
id: ADR-0009
title: SWIM Membership, Maglev Consistent Hashing, Peer Forwarding, and Partition Degradation
status: accepted
date: "2026-12-26"
updated: "2026-12-26"
summary: Use memberlist (Tokio SWIM), an ArcSwap-published Maglev O(1) ring, multiplexed persistent TCP reusing crates/proto frames, and configurable degradation defaulting to local-fallback.
applies_to:
  - crates/cluster/**
  - crates/server/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - cluster
  - swim
  - memberlist
  - maglev
  - consistent-hashing
  - tcp
  - phase-4
depends_on:
  - ADR-0001
  - ADR-0002
  - ADR-0005
---

# SWIM Membership, Maglev Consistent Hashing, Peer Forwarding, and Partition Degradation

## Context and Problem Statement

Phase 4 enables multi-node deployment in `crates/cluster` with zero external state or coordination stores. Nodes must discover peers (static seeds and DNS SRV), detect crashes within bounded SWIM timeouts, deterministically route strict-mode requests to the owning peer with a 1-hop budget, and degrade gracefully during network partitions or peer failures. Notably, while Jump Consistent Hash maps keys cleanly to contiguous bucket indices `0..N-1`, removing an arbitrary crashed node from the middle of a dynamic SWIM cluster shifts downstream indices and remaps ~50% of all keys—making Jump Hash unsuitable for dynamic membership. Inter-node RPC must also remain low-latency and zero-friction inside LAN/VPC and Docker test clusters without sacrificing domain boundaries (`crates/cluster` must never reach into `crates/engine` raw slab internals).

## Considered Options

- `memberlist` (Tokio SWIM) + Maglev O(1) ring (`ArcSwap` LUT) + multiplexed persistent TCP reusing `crates/proto` + default `local-fallback` degradation
- Custom minimal UDP SWIM + Jump Consistent Hash (suffers ~50% key remap on non-tail node failure)
- `memberlist` + QUIC (`quinn`) peer mesh (higher LAN CPU overhead and certificate lifecycle complexity)

## Decision Outcome

Implement Redis-free clustering inside `crates/cluster` (wired in `crates/server`) using four coordinated mechanisms: (1) **Membership & Discovery**: Integrate `memberlist` (Tokio SWIM) for decentralized gossip, incarnation numbers, indirect `ping-req` probing, and suspicion-based failure detection, supporting both static seed lists and periodic DNS SRV discovery for Kubernetes/Docker headless services; (2) **Consistent Hash Ring (Maglev)**: Maintain a deterministic **Maglev** lookup table (prime table size `M`, e.g., 65537) over the sorted live SWIM member IDs, rebuilt off-the-hot-path on membership changes and published atomically via `ArcSwap` so `owner(key_hash)` executes as a single lock-free O(1) array lookup (`lut[key_hash % M]`) with only ~1/N key churn when any node joins or crashes; (3) **Strict-Mode 1-Hop Forwarding**: Maintain persistent, multiplexed TCP connections between peers reusing `crates/proto` binary frames (with a hop-count flag enforcing a strict 1-hop budget) and configurable micro-batching (100–250µs flush window or max batch size) to amortize syscalls under high load; (4) **Graceful Degradation**: Support configurable global and per-rule partition policies (`local-fallback`, `fail-open`, `fail-closed`), defaulting to **`local-fallback`** (evaluating locally against a scaled local limit such as `limit / max(1, live_peers)` while the owner is unreachable or times out).

## Consequences

### Positive

- Zero external coordination services (no Redis, Valkey, etcd, or Consul); supports both static seed peers and Kubernetes/Docker headless DNS SRV discovery.
- Maglev consistent hashing avoids Jump Consistent Hash's ~50% key remap pitfall on arbitrary middle-node failures, limiting churn to ~1/N keys while keeping routing lookup strictly O(1) (~2ns) via an `ArcSwap` lookup table.
- Persistent multiplexed TCP peer connections directly reuse `crates/proto` zero-copy binary frames with configurable 100–250µs micro-batching and lowest LAN CPU overhead.
- Configurable per-rule/global degradation (`local-fallback` default, `fail-open`, `fail-closed`) balances availability and backend protection during partitions.

### Negative

- Adds `memberlist` (Tokio SWIM) dependency to `crates/cluster`, modestly increasing binary size compared to a hand-rolled UDP gossip implementation.
- Strict-mode 1-hop peer forwarding adds one LAN RTT + micro-batch flush window (100–250µs) for non-local keys (mitigated for hot keys by `ADR-0010`).
- Defaulting unreachable-owner degradation to `local-fallback` permits bounded temporary overshoot during split-brain partitions unless an operator explicitly configures `fail-closed` for billing/strict rules.

