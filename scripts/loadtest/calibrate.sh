#!/usr/bin/env bash
set -euo pipefail

# Stage 2 Calibration Orchestrator (S0a backend capacity, S0b k6 generator ceiling,
# S0c single-gateway FULL capacity knee) -> writes loadtest/rates.json via benchreport.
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

export LT_ROUTES_FILE="../../loadtest/config/routes.full.json"
export LT_LIMITER_BACKEND="redis"
export LT_REDIS_REQUIRE="true"

if [ "$K6_MODE" = "docker" ]; then
  BACKEND_URL="${BACKEND_URL:-http://mockbackend:9000}"
  GATEWAY1_URL="${GATEWAY1_URL:-http://gateway-1:8080}"
else
  BACKEND_URL="${BACKEND_URL:-http://127.0.0.1:9000}"
  GATEWAY1_URL="${GATEWAY1_URL:-http://127.0.0.1:8081}"
fi

echo "Configuring Compose stack (single gateway-1 + dependencies)..."
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate redis mockbackend gateway-1 prometheus redis_exporter
docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true

# S0a: Backend closed-loop capacity probe (explicitly labeled CLOSED_LOOP_CAPACITY_PROBE).
RUN_ID="cal-s0a-backend-closed" SCENARIO="calibrate_backend.js" SCENARIO_NAME="s0_backend_closed" \
  ARM="direct" CALIBRATION_MODE="closed" WARMUP_SEC=0 MEASURE_DURATION="60s" TARGET_URL="$BACKEND_URL" \
  LT_CONTAINERS="compose-mockbackend-1" REPLICAS=0 "${SCRIPT_DIR}/run_scenario.sh"

# S0a/S0b: Open-loop ramp against zero-byte backend response to find k6 & backend ceiling.
RUN_ID="cal-s0b-open-ramp" SCENARIO="calibrate_backend.js" SCENARIO_NAME="s0_open_ceiling" \
  ARM="direct" CALIBRATION_MODE="open" PAYLOAD_SIZE=0 WARMUP_SEC=0 MEASURE_DURATION="120s" TARGET_URL="$BACKEND_URL" \
  LT_CONTAINERS="compose-mockbackend-1" REPLICAS=0 "${SCRIPT_DIR}/run_scenario.sh"

# S0c: Single-gateway FULL configuration open-loop ramp to knee.
RUN_ID="cal-s0c-gateway-full" SCENARIO="calibrate_gateway.js" SCENARIO_NAME="s0_gateway_full" \
  ARM="gateway" WARMUP_SEC=15 WARMUP_DURATION="15s" MEASURE_DURATION="160s" TARGET_URL="$GATEWAY1_URL" REPLICAS=1 \
  LT_CONTAINERS="gateway-dev-redis,compose-mockbackend-1,compose-gateway-1-1,gateway-obs-prometheus,gateway-obs-redis-exporter" \
  "${SCRIPT_DIR}/run_scenario.sh"

go run ./cmd/benchreport \
  -calibrate \
  -runs-dir docs/perf/loadtest \
  -rates-out loadtest/rates.json
