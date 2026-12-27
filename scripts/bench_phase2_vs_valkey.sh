#!/usr/bin/env bash
set -euo pipefail

NET="spleen-bench-net"
SPLEEN_CTR="spleen-bench-srv"
VALKEY_CTR="valkey-bench-srv"
SPLEEN_RUNTIME_IMAGE="${SPLEEN_RUNTIME_IMAGE:-spleen:phase4-runtime}"
SPLEEN_BENCH_IMAGE="${SPLEEN_BENCH_IMAGE:-spleen:phase4-bench}"

cleanup() {
    docker rm -f "$SPLEEN_CTR" "$VALKEY_CTR" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create "$NET" >/dev/null

# Start Spleen with a 64 MiB fixed slab (2,097,152 slots -> fits 1M+ active keys at flat RSS)
docker run -d --name "$SPLEEN_CTR" --network "$NET" "$SPLEEN_RUNTIME_IMAGE" \
    --memory-mb 64 \
    --listen-addr 0.0.0.0:7379 \
    --resp-addr 0.0.0.0:6380 \
    --metrics-addr 0.0.0.0:9090 \
    --listeners 4 >/dev/null

# Start Valkey (pure in-memory, persistence disabled for fair comparison)
docker run -d --name "$VALKEY_CTR" --network "$NET" valkey/valkey:8-alpine \
    valkey-server --save "" --appendonly no >/dev/null

sleep 2

spleen_rss() {
    docker stats --no-stream --format '{{.MemUsage}}' "$SPLEEN_CTR" | awk '{print $1}'
}

valkey_ctr_rss() {
    docker stats --no-stream --format '{{.MemUsage}}' "$VALKEY_CTR" | awk '{print $1}'
}

echo "=== Phase 2 Load Test: Spleen vs. Valkey + Lua GCRA (16 conns, pipeline 64) ==="

for KEYS in 100000 500000 1000000; do
    REQS="$KEYS"
    if [ "$REQS" -lt 500000 ]; then
        REQS=500000
    fi
    echo ""
    echo "--- Active Keys: ${KEYS} (Requests: ${REQS}) ---"

    docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
        /app/loadgen --mode spleen-binary --addr "${SPLEEN_CTR}:7379" \
        --keys "$KEYS" --requests "$REQS" --connections 16 --pipeline 64
    echo "  spleen_container_mem=$(spleen_rss)"

    docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
        /app/loadgen --mode spleen-resp --addr "${SPLEEN_CTR}:6380" \
        --keys "$KEYS" --requests "$REQS" --connections 16 --pipeline 64
    echo "  spleen_container_mem=$(spleen_rss)"

    docker run --rm --network "$NET" "$SPLEEN_BENCH_IMAGE" \
        /app/loadgen --mode valkey-lua --addr "${VALKEY_CTR}:6379" \
        --keys "$KEYS" --requests "$REQS" --connections 16 --pipeline 64
    echo "  valkey_container_mem=$(valkey_ctr_rss)"
done
