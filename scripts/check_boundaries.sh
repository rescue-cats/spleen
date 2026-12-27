#!/usr/bin/env bash
set -euo pipefail

check_forbidden() {
    local pkg="$1"
    shift
    local tree
    tree="$(cargo tree -p "$pkg" --edges normal --prefix none --format '{p}')"
    for forbidden in "$@"; do
        if grep -Eq "^${forbidden} v" <<<"$tree"; then
            echo "DOMAIN BOUNDARY VIOLATION (ADR-0001): crate '${pkg}' must NOT depend on '${forbidden}'" >&2
            exit 1
        fi
    done
    echo "OK: '${pkg}' domain boundaries verified."
}

# crates/engine: pure storage & algorithms domain (zero net/wire/cluster deps)
check_forbidden spleen-engine \
    tokio hyper tonic prost serde serde_json serde_yaml toml socket2 memberlist \
    spleen-proto spleen-cluster spleen-server

# crates/proto: pure wire & gateway protocol domain (zero engine/cluster/socket deps)
check_forbidden spleen-proto \
    spleen-engine spleen-cluster spleen-server memberlist socket2

# crates/cluster: distributed domain (never touches engine raw slab internals directly)
check_forbidden spleen-cluster \
    spleen-engine spleen-server
