#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="docker-compose.envoy.yml"
PROJECT_NAME="spleen-envoy-test"

cleanup() {
    docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "=== Starting Spleen + Envoy RLS v3 Docker Compose stack ==="
docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
docker compose -p "${PROJECT_NAME}" -f "${COMPOSE_FILE}" up -d

echo "Waiting for Spleen (/healthz) and Envoy (/ready)..."
for _ in $(seq 1 60); do
    if curl -fsS http://127.0.0.1:19090/healthz >/dev/null 2>&1 && \
       curl -fsS http://127.0.0.1:19901/ready >/dev/null 2>&1; then
        break
    fi
    sleep 0.25
done
curl -fsS http://127.0.0.1:19090/healthz >/dev/null
curl -fsS http://127.0.0.1:19901/ready >/dev/null
echo "Stack ready!"

call_envoy() {
    local api_key="$1"
    local hdr_file
    hdr_file="$(mktemp)"
    local code
    code="$(curl -sS -D "${hdr_file}" -o /dev/null -w '%{http_code}' \
        -H "x-api-key: ${api_key}" http://127.0.0.1:18080/api)"
    echo "api_key=${api_key} -> HTTP ${code}" >&2
    grep -iE '^(x-ratelimit-|retry-after:)' "${hdr_file}" >&2 || true
    rm -f "${hdr_file}"
    echo "${code}"
}

echo "--- Test 1: key-alpha (limit 2/min) + public_api (limit 3/min) ---"
C1="$(call_envoy key-alpha)"
C2="$(call_envoy key-alpha)"
C3="$(call_envoy key-alpha)"
test "${C1}" = "200" || { echo "FAIL: Req 1 expected 200, got ${C1}"; exit 1; }
test "${C2}" = "200" || { echo "FAIL: Req 2 expected 200, got ${C2}"; exit 1; }
test "${C3}" = "429" || { echo "FAIL: Req 3 expected 429 (key-alpha exhausted), got ${C3}"; exit 1; }

echo "--- Test 2: Atomic multi-rule rollback proof via Envoy ---"
# Req 3 was denied by key-alpha; public_api MUST still have 1/3 remaining so key-beta's 1st call succeeds!
C4="$(call_envoy key-beta)"
C5="$(call_envoy key-beta)"
test "${C4}" = "200" || { echo "FAIL: Req 4 expected 200 (public_api not decremented by Req 3), got ${C4}"; exit 1; }
test "${C5}" = "429" || { echo "FAIL: Req 5 expected 429 (public_api now exhausted 3/3), got ${C5}"; exit 1; }

echo "--- Test 3: Verify Spleen Prometheus /metrics gRPC counters ---"
METRICS="$(curl -fsS http://127.0.0.1:19090/metrics)"
echo "${METRICS}" | grep -E 'spleen_requests_total\{protocol="grpc"'
echo "${METRICS}" | grep -q 'spleen_requests_total{protocol="grpc",result="allowed"} 3'
echo "${METRICS}" | grep -q 'spleen_requests_total{protocol="grpc",result="denied"} 2'

echo "=== ALL ENVOY RLS v3 INTEGRATION CHECKS PASSED! ==="
