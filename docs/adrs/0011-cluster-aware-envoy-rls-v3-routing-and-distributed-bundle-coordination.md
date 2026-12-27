---
id: ADR-0011
title: Cluster-Aware Envoy RLS v3 Routing and Distributed Bundle Coordination
status: accepted
date: "2026-12-27"
summary: Wire ClusterNode into EnvoyRlsService using concurrent PeerMesh fan-out, two-pass distributed pre-check with compensating rollback, and OP_CHECK FLAG_CONSUME/FLAG_REFUND wire flags.
applies_to:
  - crates/proto/**
  - crates/cluster/**
  - crates/server/**
deciders:
  - Project Owner
  - Architecture Review
tags:
  - envoy-rls
  - grpc
  - cluster
  - maglev
  - bundles
  - phase-4
depends_on:
  - ADR-0007
  - ADR-0008
  - ADR-0009
  - ADR-0010
---

# Cluster-Aware Envoy RLS v3 Routing and Distributed Bundle Coordination

## Context and Problem Statement

ADR-0008 mounted Envoy RLS v3 gRPC (ShouldRateLimit) directly on the shared Tokio runtime backed by local Engine::check_bundle_at, while ADR-0009 and ADR-0010 added Redis-free SWIM/Maglev 1-hop forwarding, Adaptive Hot-Key Token Leasing, and Eventual Delta-CRDTs on the binary wire path. In a clustered deployment, Envoy sidecars or edge proxies send RateLimitRequest RPCs containing one or more descriptors to any Spleen node; without cluster routing inside EnvoyRlsService, Envoy traffic would only observe local node state instead of cluster-wide quotas. We need cluster-aware Envoy RLS v3 routing that preserves lock-free non-blocking execution, supports all Envoy QuotaModes (CHECK_AND_CONSUME, CHECK, CONSUME) and negative hits, and avoids charging earlier descriptors when a later descriptor denies.

## Considered Options

- Extend OP_CHECK with FLAG_CONSUME and FLAG_REFUND flags and wire Option<Arc<ClusterNode>> into EnvoyRlsService with concurrent two-pass PeerMesh fan-out
- Route Envoy RLS only on local Engine and require Envoy to perform consistent-hash load balancing across Spleen pods
- Introduce a distributed two-phase commit (2PC) lock protocol across peers for multi-descriptor Envoy requests

## Decision Outcome

Wire Option<Arc<ClusterNode>> into EnvoyRlsService and extend the existing 32-byte OP_CHECK binary frame flags in crates/proto with FLAG_CONSUME (1 << 3, unconditional consumption for Envoy QuotaMode::CONSUME) and FLAG_REFUND (1 << 4, compensating rollback and is_negative_hits refund). Keep single-node deployments (cluster == None) and clustered requests where every matched descriptor is locally owned (outside EventualCrdt mode) on the existing zero-overhead local Engine bundle fast path. When at least one matched descriptor must route through ClusterNode: (1) For multi-descriptor CheckAndConsume bundles (non-EventualCrdt), execute a concurrent Pass 1 read-only pre-check (FLAG_PEEK) fanned out in parallel via ClusterNode::start_route_check so any denying descriptor short-circuits with zero remote mutations; (2) Execute Pass 2 concurrently across all descriptors via start_route_check (leveraging Maglev 1-hop PeerMesh micro-batching, Adaptive Hot-Key Token Leasing, Eventual Delta-CRDTs, and configured DegradationMode); (3) If a concurrent race causes any non-shadow descriptor to deny during Pass 2 after Pass 1 succeeded, issue best-effort concurrent compensating refunds (FLAG_REFUND) for all descriptors that were incremented in Pass 2; (4) Route QuotaMode::CHECK via FLAG_PEEK, QuotaMode::CONSUME via FLAG_CONSUME, and is_negative_hits via FLAG_REFUND using the same 1-hop PeerMesh channel.

## Consequences

### Positive

- Envoy RLS v3 traffic seamlessly gains full Phase 4 clustering capabilities (Maglev 1-hop forwarding, Adaptive Hot-Key Token Leasing, Eventual Delta-CRDTs, and LocalFallback/FailOpen/FailClosed degradation) with zero Envoy config changes.
- Reusing OP_CHECK with FLAG_CONSUME and FLAG_REFUND avoids introducing new wire frame types or complicating PeerMesh while preserving the 1-hop budget (FLAG_FORWARDED).
- Single-node deployments and all-local descriptor bundles retain the zero-overhead local Engine::check_bundle_at fast path untouched.
- Concurrent PeerMesh fan-out ensures K remote descriptors in a single ShouldRateLimit RPC execute in parallel (1 RTT per pass) rather than sequentially.

### Negative

- Cross-node multi-descriptor rollback on concurrent races is best-effort via compensating FLAG_REFUND RPCs rather than distributed 2PC locks, which preserves lock-free sub-millisecond latency at the cost of a narrow race window if a peer crashes mid-rollback.
- Multi-descriptor clustered CheckAndConsume requests with remote descriptors incur a concurrent Pass 1 peek RTT before Pass 2 apply (2 RTTs total), whereas single-descriptor or all-local requests remain 1 RTT / 0 RTT respectively.

