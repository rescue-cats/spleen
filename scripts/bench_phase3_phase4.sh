#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

NET="spleen-p34-bench-net"
SUBNET="172.30.240.0/24"
IP_P3="172.30.240.10"
IP_N1="172.30.240.11"
IP_N2="172.30.240.12"
IP_N3="172.30.240.13"

SPLEEN_RUNTIME_IMAGE="${SPLEEN_RUNTIME_IMAGE:-spleen:phase4-runtime}"
SPLEEN_BENCH_IMAGE="${SPLEEN_BENCH_IMAGE:-spleen:phase4-bench}"

CONTAINERS=(spleen-p3-srv spleen-c1 spleen-c2 spleen-c3)

cleanup_containers() {
    docker rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
}

cleanup() {
    cleanup_containers
    docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create --subnet "$SUBNET" "$NET" >/dev/null

fetch_metrics() {
    local ip="$1"
    docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" bash -c \
        "exec 3<>/dev/tcp/${ip}/9090; printf 'GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3; cat <&3"
}

wait_metrics_up() {
    local ip="$1"
    for _ in $(seq 1 40); do
        if fetch_metrics "$ip" >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.25
    done
    echo "ERROR: metrics endpoint on ${ip}:9090 did not come up" >&2
    exit 1
}

wait_cluster_converged() {
    for ip in "$IP_N1" "$IP_N2" "$IP_N3"; do
        local converged=0
        for _ in $(seq 1 60); do
            if fetch_metrics "$ip" 2>/dev/null | grep -q '^spleen_cluster_members 3$'; then
                converged=1
                break
            fi
            sleep 0.25
        done
        if [ "$converged" -ne 1 ]; then
            echo "ERROR: cluster node ${ip} failed to converge to 3 members" >&2
            fetch_metrics "$ip" || true
            exit 1
        fi
    done
}

ctr_mem() {
    docker stats --no-stream --format '{{.MemUsage}}' "$1" | awk '{print $1}'
}

echo "========================================================================"
echo " PART A: Phase 3 Single-Node End-to-End Benchmarks"
echo "========================================================================"

docker run -d --name spleen-p3-srv --network "$NET" --ip "$IP_P3" \
    -v "${REPO_ROOT}/benches/envoy_bench_rules.yaml:/rules.yaml:ro" \
    "$SPLEEN_RUNTIME_IMAGE" \
    --memory-mb 64 \
    --lease-memory-mb 16 \
    --listen-addr 0.0.0.0:7379 \
    --grpc-addr 0.0.0.0:8081 \
    --rules-config /rules.yaml \
    --metrics-addr 0.0.0.0:9090 \
    --listeners 4 >/dev/null

wait_metrics_up "$IP_P3"

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode multi-check --addrs "${IP_P3}:7379" \
    --keys 100000 --requests 500000 --connections 16 --pipeline 32

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode reserve-settle --addrs "${IP_P3}:7379" \
    --keys 100000 --requests 250000 --connections 16 --pipeline 32

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode semaphore --addrs "${IP_P3}:7379" \
    --keys 100000 --requests 250000 --connections 16 --pipeline 32

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode envoy-grpc --addrs "${IP_P3}:8081" \
    --keys 100000 --requests 50000 --connections 32 --pipeline 1

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode envoy-grpc --addrs "${IP_P3}:8081" \
    --keys 100000 --requests 100000 --connections 8 --pipeline 32

echo "  phase3_container_mem=$(ctr_mem spleen-p3-srv)"
fetch_metrics "$IP_P3" | grep -E '^(spleen_requests_total|spleen_lease_slots_total|spleen_lease_bytes)' || true

cleanup_containers

start_cluster() {
    local mode="$1"
    shift
    local extra_args=("$@")
    local seeds="${IP_N1}:7946,${IP_N2}:7946,${IP_N3}:7946"

    local idx=1
    for ip in "$IP_N1" "$IP_N2" "$IP_N3"; do
        local name="spleen-c${idx}"
        local node_id="node-${idx}"
        local crdt_args=()
        if [ "$mode" = "eventual-crdt" ]; then
            crdt_args=(--crdt-addr "${ip}:7947" --crdt-flush-ms 15)
        fi
        docker run -d --name "$name" --network "$NET" --ip "$ip" \
            "$SPLEEN_RUNTIME_IMAGE" \
            --memory-mb 32 \
            --listen-addr "${ip}:7379" \
            --metrics-addr "${ip}:9090" \
            --listeners 2 \
            --node-id "$node_id" \
            --gossip-addr "${ip}:7946" \
            --peer-addr "${ip}:7379" \
            --seeds "$seeds" \
            --hot-key-mode "$mode" \
            "${crdt_args[@]}" \
            "${extra_args[@]}" >/dev/null
        idx=$((idx + 1))
    done
    wait_cluster_converged
}

echo ""
echo "========================================================================"
echo " PART B: Phase 4 3-Node Cluster Benchmarks (SWIM + Maglev)"
echo "========================================================================"

echo ""
echo "--- Scenario 1: Strict Mode (1-Hop Multiplexed TCP Forwarding, --hot-key-mode disabled) ---"
start_cluster disabled --batch-flush-us 150

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-strict \
    --addrs "${IP_N1}:7379,${IP_N2}:7379,${IP_N3}:7379" \
    --keys 100000 --requests 300000 --connections 18 --pipeline 32

echo "  Hot key owned by node-3, 100% traffic sent to non-owner node-1:"
docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 20000 --connections 8 --pipeline 1

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 200000 --connections 16 --pipeline 32

echo "  node-1 cluster metrics:"
fetch_metrics "$IP_N1" | grep -E '^spleen_cluster_' || true
echo "  node-1_mem=$(ctr_mem spleen-c1) node-2_mem=$(ctr_mem spleen-c2) node-3_mem=$(ctr_mem spleen-c3)"
cleanup_containers

echo ""
echo "--- Scenario 2: Adaptive Token Leasing (--hot-key-mode adaptive-lease, max-lease-tokens=256) ---"
start_cluster adaptive-lease --hot-key-threshold 20 --lease-ttl-ms 100 --max-lease-tokens 256 --batch-flush-us 150

echo "  Hot key owned by node-3, 100% traffic sent to non-owner node-1:"
docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 50000 --connections 8 --pipeline 1

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 500000 --connections 16 --pipeline 32

echo "  node-1 cluster metrics:"
fetch_metrics "$IP_N1" | grep -E '^spleen_cluster_' || true
echo "  node-1_mem=$(ctr_mem spleen-c1) node-2_mem=$(ctr_mem spleen-c2) node-3_mem=$(ctr_mem spleen-c3)"
cleanup_containers

echo ""
echo "--- Scenario 3: Eventual Delta-CRDT (--hot-key-mode eventual-crdt, 15ms UDP flush) ---"
start_cluster eventual-crdt

echo "  Hot key owned by node-3, 100% traffic sent to non-owner node-1:"
docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 50000 --connections 8 --pipeline 1

docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
    /app/phase34_bench --mode cluster-hotkey \
    --addrs "${IP_N1}:7379" --owner-node node-3 \
    --requests 500000 --connections 16 --pipeline 32

echo "  node-1 cluster metrics:"
fetch_metrics "$IP_N1" | grep -E '^spleen_cluster_' || true
echo "  node-1_mem=$(ctr_mem spleen-c1) node-2_mem=$(ctr_mem spleen-c2) node-3_mem=$(ctr_mem spleen-c3)"
