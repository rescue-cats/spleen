# Spleen

**Spleen** is a high-throughput, low-latency, single-binary distributed rate limiter and sliding-window state store written in Rust (`1.100+`, Edition 2024).

It ships as a **3.11 MiB zero-dependency static binary** (`x86_64-unknown-linux-musl` packaged in `FROM scratch`, running as non-root `65532:65532`) with **zero external state dependencies** (no Redis, no Valkey, no etcd).

## Core Engineering Guarantees

- **Predictable Memory (32 B / active key):** Pre-allocated fixed-size slab of 32-byte cache-aligned `Slot`s grouped into 4-way set-associative 128-byte `Bucket`s. Flat RSS under 10M+ unique keys with zero tombstones and lazy earliest-expiration eviction.
- **Lock-Free Concurrency:** Zero `Mutex` or `RwLock` on the data plane—single-CAS 64-bit GCRA (`AtomicU64` with division-free Barrett reciprocal arithmetic) and single-CAS 128-bit Sliding-Window Counter (`cmpxchg16b` `AtomicU128`), formally verified with `loom`.
- **Zero Hot-Path Allocations:** Pre-allocated slab & dedicated lease slab, stack-bounded atomic multi-rule bundles (`MAX_BUNDLE_RULES = 32`), zero-copy binary/RESP framing, and zero-alloc Envoy descriptor rule matching + streaming `XXH3` hashing.
- **Domain-Native Rate-Limiting Primitives:**
  - **GCRA** & **Sliding-Window Counter** (`CHECK`, `CHECK_RAW`, `PEEK`)
  - **Two-Phase Reserve / Settle** for LLM & metered quotas (`RESERVE` / `SETTLE` with atomic refund, overage debit, and auto-expiring leases)
  - **In-Flight Concurrency Semaphores** (`ACQUIRE` / `RELEASE` with O(1) fast-deny and automatic crashed-worker lease reclamation)
  - **Atomic Multi-Rule Bundles** (`MULTI_CHECK` with read-only pre-check and lock-free compensating rollback)
- **Drop-In Gateway & Client Compatibility:**
  - Compact zero-copy **Binary Wire Protocol** (TCP + Unix domain sockets, pipelined batching)
  - Optional **RESP2 `CL.THROTTLE`** listener (`redis-cell` syntax)
  - **Envoy RLS v3 gRPC** (`envoy.service.ratelimit.v3.RateLimitService::ShouldRateLimit`) with hot-reloadable YAML descriptor rules (`ArcSwap` + mtime watch / `SIGHUP`)
  - Lock-free **Prometheus `/metrics`** & `/healthz` admin endpoint
- **Redis-Free Multi-Node Clustering:**
  - Embedded **SWIM gossip** membership & failure detection (static `--seeds` and RFC 1035 `--dns-srv` discovery)
  - **Maglev O(1) consistent hashing** (`M = 65537`, ~1/N minimal churn) with persistent multiplexed TCP 1-hop forwarding and adaptive sub-millisecond micro-batching
  - **Adaptive Hot-Key Token Leasing** (16 KiB Count-Min Sketch + lock-free 4-way local lease cache with async low-watermark prefetch and bounded cluster overshoot)
  - Opt-in **Eventual Delta-CRDT** PN-Counter UDP broadcasts (`10–25 ms` flush)
  - Configurable partition degradation (`local-fallback`, `fail-open`, `fail-closed`)

---

## Architecture & Domain Boundaries

Strict crate boundaries are documented in [docs/adrs](docs/adrs) (`ADR-0001` through `ADR-0011`) and enforced automatically by [scripts/check_boundaries.sh](scripts/check_boundaries.sh) on every CI/test build:

```text
/
├── Cargo.toml
├── Dockerfile                # Multi-stage cargo-chef + static musl FROM scratch
├── crates/
│   ├── engine/               # Pure storage & lock-free algorithms (zero net/wire/cluster/serde deps)
│   ├── proto/                # Compact binary protocol, RESP CL.THROTTLE, Envoy RLS v3 & YAML rules
│   ├── cluster/              # SWIM gossip, Maglev ring, PeerMesh, Token Leasing, Delta-CRDTs
│   └── server/               # Thin composition root (CLI, Tokio SO_REUSEPORT, clustered gRPC, /metrics)
├── benches/                  # Criterion microbenchmarks + Phase 1/2/3/4 E2E load generators
├── deploy/                   # 3-node cluster Compose, Kubernetes StatefulSet, Grafana dashboard
├── docs/adrs/                # 11 accepted MADR Architecture Decision Records
├── scripts/                  # Boundary checks, Envoy Compose gate, Valkey & cluster benchmarks
└── tests/envoy/              # Real Envoy v1.31 proxy integration test configs
```

---

## Benchmarks

All benchmarks run inside Docker containers (`spleen:phase4-runtime` + `spleen:phase4-bench`, `DOCKER_BUILDKIT=1`).

### 1. Criterion Microbenchmarks & Phase 1 Gates

| Benchmark | Result |
| --- | ---: |
| `gcra_single_thread_hot_key` | **16.47 ns/op** |
| `gcra_single_thread_4k_keys` | **29.56 ns/op** |
| `sliding_window_single_thread_hot_key` (`cmpxchg16b`) | **35.83 ns/op** |
| 8-core GCRA throughput (`phase1_gate`, 40M ops) | **112.18M ops/sec** |
| 10M unique keys in 64 MiB slab RSS delta | **0 KiB** (`66.27 -> 66.27 MiB`) |
| `phase3_reserve_settle_gcra_roundtrip` | **95.20 ns/pair** |
| `phase3_semaphore_acquire_release_roundtrip` | **94.86 ns/pair** |
| `phase3_semaphore_saturated_fast_deny` (O(1) 128-bit) | **20.10 ns/op** |
| `phase3_bundle_4_rules_allowed` / `precheck_deny` | **258.60 ns** / **123.05 ns** |
| `phase3_envoy_rule_match_nested` / `match_and_hash` (0 allocs) | **92.18 ns** / **137.31 ns** |
| `phase4_maglev_owner_lookup` (5 nodes / 50 nodes) | **3.39 ns** / **3.34 ns** |
| `phase4_heavy_hitter_sketch_record_4k` | **32.39 ns/op** |
| `phase4_token_lease_cache_hit` | **12.43 ns/op** |
| `phase4_crdt_check_and_increment_hot_key` | **14.56 ns/op** |

### 2. Single-Node Load Test vs. Valkey 8 + Lua GCRA (`16` conns, pipeline `64`)

| Active Keys | Spleen Binary | Spleen RESP `CL.THROTTLE` | Valkey 8 + Lua GCRA |
| --- | --- | --- | --- |
| **100k keys** | **8.22M ops/s** · p99 `289 µs` · `64.98 MiB` | **4.31M ops/s** · p99 `569 µs` · `64.98 MiB` | `162.3k ops/s` · p99 `9.87 ms` · `19.54 MiB` |
| **500k keys** | **7.56M ops/s** · p99 `348 µs` · `64.98 MiB` | **4.46M ops/s** · p99 `560 µs` · `64.98 MiB` | `161.1k ops/s` · p99 `11.92 ms` · `63.07 MiB` |
| **1M keys** | **8.08M ops/s** · p99 `338 µs` · `65.00 MiB` (**53× faster**) | **4.09M ops/s** · p99 `682 µs` · `64.98 MiB` | `152.5k ops/s` · p99 `13.88 ms` · `105.72 MiB` |

### 3. Phase 3 Primitives & Envoy RLS v3 gRPC (`64 MiB` slab + `16 MiB` lease slab = `81.2 MiB` flat RSS)

| Workload | Conns / Pipe | Throughput | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: |
| `OP_MULTI_CHECK` (4-rule atomic bundle, 100k keys) | 16 / 32 | **2.71M bundles/s** (`10.8M` checks/s) | 161 µs | 461 µs | 761 µs |
| `OP_RESERVE` + `OP_SETTLE` (full pair, 100k keys) | 16 / 32 | **2.77M pairs/s** (`5.54M` RPCs/s) | 162 µs | 409 µs | 635 µs |
| `OP_ACQUIRE` + `OP_RELEASE` (full pair, 100k keys) | 16 / 32 | **2.88M pairs/s** (`5.77M` RPCs/s) | 160 µs | 354 µs | 474 µs |
| Envoy RLS v3 gRPC (`ShouldRateLimit`, 2 descriptors) | 32 / 1 | **48.1k RPCs/s** | 630 µs | 1.47 ms | 2.45 ms |
| Envoy RLS v3 gRPC Multiplexed HTTP/2 (256 streams) | 8 / 32 | **55.2k RPCs/s** (`110.3k` checks/s) | 4.37 ms | 9.85 ms | 11.85 ms |

### 4. Phase 4 3-Node Cluster (`SWIM + Maglev`, `~33.4 MiB` RSS/node)

Hot-key scenarios route 100% of traffic to non-owner `node-1` for a key owned by `node-3`:

| Scenario | Conns / Pipe | Throughput | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: |
| **Strict Mode** (100k keys across 3 nodes, 1-hop TCP) | 18 / 32 | **1.80M–1.95M ops/s** | 276–302 µs | 629–670 µs | 1.07–1.29 ms |
| **Strict Hot Key** (`disabled`, 100% remote 1-hop) | 8 / 1 | **109.5k ops/s** | 69 µs | 126 µs | 215 µs |
| **Strict Hot Key** (`disabled`, 100% remote 1-hop) | 16 / 32 | **1.19M–1.21M ops/s** | 416–422 µs | 631–683 µs | 1.60–1.99 ms |
| **Adaptive Token Leasing** (`max-lease-tokens=256`) | 8 / 1 | **211.8k–213.6k ops/s** | **36–37 µs** | **75 µs** | **96–103 µs** |
| **Adaptive Token Leasing** (`max-lease-tokens=256`) | 16 / 32 | **3.03M–3.08M ops/s** | **149–152 µs** | **439–493 µs** | **837 µs–1.01 ms** |
| **Eventual Delta-CRDT** (15 ms UDP flush) | 8 / 1 | **220.3k–232.8k ops/s** | **34–35 µs** | **69–72 µs** | **98–129 µs** |
| **Eventual Delta-CRDT** (15 ms UDP flush) | 16 / 32 | **5.88M–6.39M ops/s** | **83–86 µs** | **161–181 µs** | **207–234 µs** |

---

## Quickstart (Docker / BuildKit)

All builds, tests, `loom` concurrency checks, and benchmarks run inside Docker containers—no host Rust toolchain is required.

### Build & Test

```bash
# Run formatting, domain boundary checks, clippy -D warnings, workspace tests, and loom
DOCKER_BUILDKIT=1 docker build --target test -t spleen:phase4-test .

# Build the 3.11 MiB static musl FROM scratch runtime image
DOCKER_BUILDKIT=1 docker build --target runtime -t spleen:phase4-runtime .

# Build Criterion + E2E load generator benchmark image
DOCKER_BUILDKIT=1 docker build --target bench -t spleen:phase4-bench .
```

### Run Single-Node Daemon

```bash
docker run --rm -p 7379:7379 -p 6380:6380 -p 50051:50051 -p 9090:9090 \
  -v "$PWD/tests/envoy/rules.yaml:/etc/spleen/rules.yaml:ro" \
  spleen:phase4-runtime \
  --memory-mb 64 \
  --lease-memory-mb 16 \
  --listen-addr 0.0.0.0:7379 \
  --resp-addr 0.0.0.0:6380 \
  --grpc-addr 0.0.0.0:50051 \
  --rules-config /etc/spleen/rules.yaml \
  --metrics-addr 0.0.0.0:9090 \
  --listeners 4
```

### Run Verification Gates, Deployments & Benchmarks

```bash
# Real Envoy v1.31 proxy RLS v3 integration test
bash scripts/test_phase3_envoy.sh

# 3-node local SWIM + Maglev cluster demo (binary, clustered Envoy gRPC, RESP, /metrics)
docker compose -f deploy/docker-compose.cluster.yml up -d

# Kubernetes 3-node StatefulSet + headless DNS SRV service + ConfigMap
kubectl apply -f deploy/k8s/spleen-cluster.yaml

# Grafana dashboard JSON for Prometheus /metrics
# Import deploy/grafana/spleen-dashboard.json in Grafana

# Phase 1 gates + Criterion microbenchmarks (engine + cluster)
docker run --rm spleen:phase4-bench

# Phase 2 load test vs. Valkey 8 + Lua GCRA (100k, 500k, 1M keys)
bash scripts/bench_phase2_vs_valkey.sh

# Phase 3 single-node & Phase 4 3-node cluster benchmarks
bash scripts/bench_phase3_phase4.sh
```

---

## CLI Reference

| Flag | Default | Description |
| --- | --- | --- |
| `--memory-mb <N>` | `64` | Fixed primary slab memory budget in MiB |
| `--lease-memory-mb <N>` | `0` | Dedicated eviction-isolated lease slab budget in MiB (`0` = disabled) |
| `--shards <N>` | auto (`>= cores`) | Explicit power-of-two slab shard count |
| `--listen-addr <ADDR>` | `0.0.0.0:7379` | Compact binary protocol TCP listen address |
| `--unix-socket <PATH>` | *(off)* | Optional Unix domain socket for binary protocol |
| `--resp-addr <ADDR>` | *(off)* | Optional RESP2 `CL.THROTTLE` TCP listen address |
| `--grpc-addr <ADDR>` | *(off)* | Optional Envoy RLS v3 gRPC listen address |
| `--rules-config <PATH>` | *(off)* | Hot-reloadable Envoy YAML descriptor rules file |
| `--rules-reload-ms <N>` | `1000` | YAML rules mtime poll interval in ms (`SIGHUP` also triggers reload) |
| `--metrics-addr <ADDR>` | `0.0.0.0:9090` | Admin HTTP `/metrics` & `/healthz` address (`--no-metrics` disables) |
| `--listeners <N>` | `1` | Number of `SO_REUSEPORT` accept loops per TCP port |
| `--node-id <ID>` | `spleen-<gossip>` | Unique cluster node identifier |
| `--gossip-addr <ADDR>` | *(off)* | Enable Phase 4 SWIM gossip clustering on UDP `ADDR` |
| `--peer-addr <ADDR>` | `--listen-addr` | Advertised peer forwarding TCP address |
| `--crdt-addr <ADDR>` | *(off)* | Optional UDP bind address for Delta-CRDT broadcasts |
| `--seeds <A,B,...>` | *(empty)* | Comma-separated static SWIM seed gossip addresses |
| `--dns-srv <NAME>` | *(off)* | Optional DNS SRV / headless service name for peer discovery |
| `--degradation-mode <M>` | `local-fallback` | Partition policy: `local-fallback`, `fail-open`, or `fail-closed` |
| `--hot-key-mode <M>` | `adaptive-lease` | Hot-key mode: `adaptive-lease`, `eventual-crdt`, or `disabled` |
| `--hot-key-threshold <N>` | `20` | Heavy-hitter Count-Min Sketch promotion threshold |
| `--lease-ttl-ms <N>` | `100` | Adaptive token lease relative TTL in ms |
| `--max-lease-tokens <N>` | `16` | Max tokens per adaptive lease grant (bounds cluster overshoot) |
| `--batch-flush-us <N>` | `150` | Outbound peer TCP micro-batch coalescing window in µs |
| `--crdt-flush-ms <N>` | `15` | Delta-CRDT UDP broadcast interval in ms |

## License

Dual-licensed under MIT OR Apache-2.0.
