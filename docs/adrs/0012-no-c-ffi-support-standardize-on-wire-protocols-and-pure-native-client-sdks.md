---
id: ADR-0012
title: No C FFI Support; Standardize on Wire Protocols and Pure Native Client SDKs
status: accepted
date: "2026-12-27"
summary: Explicitly decline C FFI (extern "C" / cbindgen) support for the foreseeable future; standardize on binary TCP/Unix socket, Envoy RLS gRPC, RESP, and pure native-language client SDKs.
applies_to:
  - crates/**
  - sdks/**
deciders:
  - Project Owner
tags:
  - ffi
  - non-goal
  - sdk
  - architecture
  - api
relates_to:
  - ADR-0008
depends_on:
  - ADR-0001
  - ADR-0005
  - ADR-0008
---

# No C FFI Support; Standardize on Wire Protocols and Pure Native Client SDKs

## Context and Problem Statement

The original project specification listed an optional embeddable C FFI (extern "C" header via cbindgen) for in-process embedding in Go, Python, Node, and C++ proxies, which ADR-0008 deferred to a potential future crates/ffi crate. Evaluating the operational and engineering tradeoffs toward v1.0.0 shows that an in-process C FFI only exposes single-process local slab state (losing multi-node SWIM/Maglev clustering and shared state across replicas), introduces an unsafe ABI boundary to audit and stabilize, disables pure-Go static builds (cgo), and imposes heavy cross-platform native wheel/prebuild packaging overhead across Linux (glibc/musl), macOS, and Windows. Meanwhile, Spleen already provides sub-millisecond local Unix domain socket and TCP binary wire protocols, Envoy RLS v3 gRPC, and RESP CL.THROTTLE in a 3.1 MiB static binary.

## Considered Options

- Do not ship C FFI (extern "C" / cbindgen) for the foreseeable future; standardize on wire protocols (binary TCP/Unix socket, Envoy RLS v3 gRPC, RESP) and pure native-language client SDKs
- Implement a thin crates/ffi crate with cbindgen exposing local spleen-engine in-process to C/C++/Go/Python/Node
- Embed the full Tokio + SWIM cluster runtime inside a C FFI shared library

## Decision Outcome

Do not build or ship C FFI (extern "C" / cbindgen / cdylib / staticlib) support for the foreseeable future. Standardize all external language integrations on Spleen's network and IPC interfaces—specifically the zero-copy compact binary wire protocol over TCP or Unix domain sockets, Envoy RLS v3 gRPC, and RESP CL.THROTTLE—backed by pure native-language client SDKs. Do not propose, scaffold, or revisit crates/ffi unless explicitly instructed by the project owner via a future superseding ADR.

## Consequences

### Positive

- Eliminates unsafe extern "C" pointer/handle lifecycle surfaces, ABI stability liabilities, and cross-platform native packaging overhead (glibc/musl wheels, cgo, npm prebuilds).
- Keeps all language clients pure-native over TCP or Unix domain sockets (supporting CGO_ENABLED=0 in Go and zero-native-dependency installs in Python/TypeScript).
- Ensures all clients automatically benefit from multi-node SWIM/Maglev clustering, Adaptive Hot-Key Token Leasing, Eventual Delta-CRDTs, and centralized Prometheus /metrics rather than being trapped in single-process state.
- Explicitly documents C FFI as an out-of-scope non-goal so contributors and automation do not propose or scaffold crates/ffi unless explicitly requested.

### Negative

- Single-process C/C++/NGINX callers cannot invoke spleen-engine directly in-process via a C ABI without a Unix domain socket or TCP hop.
- Reintroducing C FFI in the future will require a new superseding ADR and an explicit unsafe ABI audit plus cross-platform native build/packaging pipelines.

