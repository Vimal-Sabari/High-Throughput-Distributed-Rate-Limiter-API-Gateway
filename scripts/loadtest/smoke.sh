#!/usr/bin/env bash
set -euo pipefail

# Stage 1 Compose Smoke Runner: runs all 9 k6 scenarios in short (~10-15s), low-rate SMOKE=1
# mode against the live Docker Compose Redis+Gateway+Prometheus stack (grafana/k6:2.2.0).
# Verifies dropped_iterations == 0 and zero unexpected errors. Smoke outputs are saved under
# docs/perf/loadtest/smoke-* and flagged smoke=true (excluded from benchreport tables).
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
cd "$REPO_ROOT"

export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"
export GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-changeme-dev-only}"
export K6_MODE="${K6_MODE:-docker}"

COMPOSE_FILES=(
  -f deployments/compose/docker-compose.yml
  -f deployments/compose/docker-compose.observability.yml
  -f deployments/compose/docker-compose.loadtest.yml
)

if [ "$K6_MODE" = "docker" ]; then
  BACKEND_URL="${BACKEND_URL:-http://mockbackend:9000}"
  GATEWAY1_URL="${GATEWAY1_URL:-http://gateway-1:8080}"
  GATEWAY_LIST="${TARGETS:-http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080}"
else
  BACKEND_URL="${BACKEND_URL:-http://127.0.0.1:9000}"
  GATEWAY1_URL="${GATEWAY1_URL:-http://127.0.0.1:8081}"
  GATEWAY_LIST="${TARGETS:-http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083}"
fi

run_smoke() {
  local id="$1"
  local script="$2"
  shift 2
  env SMOKE=1 SETTLE_SEC=0 WARMUP_SEC=2 SAMPLE_INTERVAL=1 \
    RUN_ID="$id" SCENARIO="$script" SCENARIO_NAME="smoke_$(basename "$script" .js)" \
    "$@" "${SCRIPT_DIR}/run_scenario.sh"
}

export LT_ROUTES_FILE="../../loadtest/config/routes.full.json" LT_LIMITER_BACKEND="redis" LT_REDIS_REQUIRE="true"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate redis mockbackend gateway-1 gateway-2 gateway-3 prometheus redis_exporter

run_smoke "smoke-calibrate-backend" "calibrate_backend.js" ARM=direct TARGET_URL="$BACKEND_URL" CALIBRATION_MODE=open
run_smoke "smoke-calibrate-gateway" "calibrate_gateway.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" REPLICAS=1
run_smoke "smoke-overhead" "overhead.js" ARM=gateway VARIANT="smoke" TARGET_URL="$GATEWAY1_URL" REPLICAS=1
run_smoke "smoke-stress-ramp" "stress_ramp.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" REPLICAS=1
run_smoke "smoke-spike" "spike.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" REPLICAS=1
run_smoke "smoke-soak" "soak.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" REPLICAS=1
run_smoke "smoke-replica-scaling" "replica_scaling.js" ARM=gateway TARGETS="$GATEWAY_LIST" REPLICAS=3

# Switch gateway-1..3 to routes.hotkey.json for enforcement & hot-key contention smokes.
export LT_ROUTES_FILE="../../loadtest/config/routes.hotkey.json"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1 gateway-2 gateway-3
run_smoke "smoke-enforcement" "enforcement.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" ALGO=tb SMOKE_RATE=260 SMOKE_MEASURE=6s
run_smoke "smoke-redis-contention" "redis_contention.js" ARM=gateway TARGET_URL="$GATEWAY1_URL" CLIENT_MODE=unlim_key

# Verify every smoke run finished with k6_exit_code == 0.
for mf in docs/perf/loadtest/smoke-*/manifest.json; do
  if grep -q '"k6_exit_code": [^0]' "$mf"; then
    echo "error: non-zero k6_exit_code in $mf" >&2
    exit 1
  fi
done

echo "All 9 Stage 1 Compose k6 smokes finished cleanly."
