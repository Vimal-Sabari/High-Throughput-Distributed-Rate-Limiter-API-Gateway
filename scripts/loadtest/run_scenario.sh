#!/usr/bin/env bash
set -euo pipefail

# Execute a single k6 loadtest scenario run with resource sampling, Redis snapshots,
# Prometheus range collection, and deterministic manifest.json generation.
# Exit code 99 (k6 threshold failure) is captured cleanly inside manifest.json without
# discarding artifacts (Rule 4: invalid runs are kept and labeled, never silently dropped).
#
# Usage:
#   RUN_ID=... SCENARIO=overhead.js [K6_MODE=host|docker] ./scripts/loadtest/run_scenario.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
cd "$REPO_ROOT"

# Prevent Git Bash / MSYS2 from rewriting container-internal POSIX paths (/loadtest, /results).
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

RUN_ID="${RUN_ID:-run-$(date -u +%Y%m%dT%H%M%SZ)}"
SCENARIO_JS="${SCENARIO:?set SCENARIO (e.g. overhead.js or loadtest/k6/scenarios/overhead.js)}"
case "$SCENARIO_JS" in
  loadtest/k6/scenarios/*|/loadtest/k6/scenarios/*) ;;
  *) SCENARIO_JS="loadtest/k6/scenarios/${SCENARIO_JS}" ;;
esac

OUT_DIR="${OUT_DIR:-docs/perf/loadtest/${RUN_ID}}"
mkdir -p "$OUT_DIR"

K6_MODE="${K6_MODE:-host}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
SAMPLE_INTERVAL="${SAMPLE_INTERVAL:-2}"
SETTLE_SEC="${SETTLE_SEC:-5}"
SMOKE_FLAG="false"
case "${SMOKE:-}" in
  1|true|TRUE|yes|YES) SMOKE_FLAG="true" ;;
esac

COMPOSE_FILES=(
  -f deployments/compose/docker-compose.yml
  -f deployments/compose/docker-compose.observability.yml
  -f deployments/compose/docker-compose.loadtest.yml
)

ACTIVE_CONTAINERS="${LT_CONTAINERS:-gateway-dev-redis,compose-mockbackend-1,compose-gateway-1-1,compose-gateway-2-1,compose-gateway-3-1,gateway-obs-prometheus,gateway-obs-redis-exporter}"
if [ "$K6_MODE" = "docker" ]; then
  ACTIVE_CONTAINERS="${ACTIVE_CONTAINERS},gateway-loadtest-k6"
fi

git_commit="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
git_dirty="false"
if [ -n "$(git status --porcelain -- . ':(exclude)docs/perf/loadtest' 2>/dev/null)" ]; then
  git_dirty="true"
fi
go_version="$(go version 2>/dev/null || echo unknown)"
docker_ver="$(docker version --format '{{.Server.Version}}' 2>/dev/null || echo offline)"
compose_ver="$(docker compose version --short 2>/dev/null || echo unknown)"
os_uname="$(uname -srm 2>/dev/null || echo unknown)"
k6_ver="$(k6 version 2>/dev/null | head -n 1 || echo "grafana/k6:2.2.0")"

if [ "${SMOKE_FLAG}" = "false" ] && [ "${ALLOW_DIRTY:-false}" != "true" ] && [ "$git_dirty" = "true" ]; then
  echo "note: working tree is dirty; manifest.json will mark git_dirty=true" >&2
fi

json_escape() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g' | tr '\n' ' '
}

"${SCRIPT_DIR}/redis_snapshot.sh" before "$OUT_DIR"

start_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
start_epoch="$(date -u +%s)"

"${SCRIPT_DIR}/sample_resources.sh" "$OUT_DIR" "$SAMPLE_INTERVAL" "$ACTIVE_CONTAINERS" &
sampler_pid=$!

summary_file="${OUT_DIR}/summary.json"
k6_log="${OUT_DIR}/k6.log"
k6_exit=0

set +e
if [ "$K6_MODE" = "docker" ]; then
  docker compose "${COMPOSE_FILES[@]}" --profile k6 run --rm --name gateway-loadtest-k6 \
    -e TARGET_URL="${TARGET_URL:-http://gateway-1:8080}" \
    -e TARGETS="${TARGETS:-}" \
    -e TARGET_PATH="${TARGET_PATH:-/load}" \
    -e BACKEND_DELAY="${BACKEND_DELAY:-0s}" \
    -e PAYLOAD_SIZE="${PAYLOAD_SIZE:-256}" \
    -e RATE="${RATE:-}" \
    -e RATE_KEY="${RATE_KEY:-}" \
    -e SMOKE="${SMOKE:-}" \
    -e SMOKE_RATE="${SMOKE_RATE:-}" \
    -e SMOKE_MEASURE="${SMOKE_MEASURE:-}" \
    -e SMOKE_WARMUP="${SMOKE_WARMUP:-}" \
    -e ALGO="${ALGO:-}" \
    -e CLIENT_MODE="${CLIENT_MODE:-}" \
    -e CALIBRATION_MODE="${CALIBRATION_MODE:-}" \
    -e MEASURE_DURATION="${MEASURE_DURATION:-}" \
    -e WARMUP_DURATION="${WARMUP_DURATION:-}" \
    -e EXPECTED_P99_SEC="${EXPECTED_P99_SEC:-}" \
    -e SPIKE_RATE="${SPIKE_RATE:-}" \
    -e API_KEY="${API_KEY:-}" \
    -e API_KEY_SWL="${API_KEY_SWL:-}" \
    -e API_KEY_UNLIM="${API_KEY_UNLIM:-}" \
    -e API_KEY_UNLIM_SWL="${API_KEY_UNLIM_SWL:-}" \
    k6 run \
    --summary-export "/results/${RUN_ID}/summary.json" \
    --summary-trend-stats="min,avg,med,p(50),p(90),p(95),p(99),max" \
    "/loadtest/k6/scenarios/$(basename "$SCENARIO_JS")" > "$k6_log" 2>&1
  k6_exit=$?
else
  k6 run \
    --summary-export "$summary_file" \
    --summary-trend-stats="min,avg,med,p(50),p(90),p(95),p(99),max" \
    "$SCENARIO_JS" > "$k6_log" 2>&1
  k6_exit=$?
fi
set -e

end_iso="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
end_epoch="$(date -u +%s)"

kill "$sampler_pid" >/dev/null 2>&1 || true
wait "$sampler_pid" >/dev/null 2>&1 || true

"${SCRIPT_DIR}/redis_snapshot.sh" after "$OUT_DIR"

# Compute measurement-window start (after warm-up if warm-up is used).
warmup_sec="${WARMUP_SEC:-20}"
if [ "$SMOKE_FLAG" = "true" ]; then
  warmup_sec="${WARMUP_SEC:-2}"
fi
measure_start_epoch=$((start_epoch + warmup_sec))
if [ "$measure_start_epoch" -ge "$end_epoch" ]; then
  measure_start_epoch="$start_epoch"
fi
measure_start_iso="$(date -u -d "@${measure_start_epoch}" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo "$start_iso")"

"${SCRIPT_DIR}/collect_prometheus.sh" "$OUT_DIR" "$measure_start_iso" "$end_iso" "$PROM_URL" "${PROM_STEP:-5s}"

# Inspect container restarts / OOMKills and configured HostConfig limits.
inspect_json="${OUT_DIR}/containers.json"
IFS=',' read -r -a cnames <<< "$ACTIVE_CONTAINERS"
valid_cnames=()
for cn in "${cnames[@]}"; do
  [ -n "$cn" ] && docker inspect "$cn" >/dev/null 2>&1 && valid_cnames+=("$cn")
done
if [ "${#valid_cnames[@]}" -gt 0 ]; then
  docker inspect "${valid_cnames[@]}" > "$inspect_json" 2>/dev/null || echo '[]' > "$inspect_json"
else
  echo '[]' > "$inspect_json"
fi

cat > "${OUT_DIR}/manifest.json" <<EOF
{
  "run_id": "$(json_escape "$RUN_ID")",
  "scenario": "$(json_escape "${SCENARIO_NAME:-$(basename "$SCENARIO_JS" .js)}")",
  "scenario_file": "$(json_escape "$SCENARIO_JS")",
  "variant": "$(json_escape "${VARIANT:-}")",
  "arm": "$(json_escape "${ARM:-gateway}")",
  "smoke": ${SMOKE_FLAG},
  "git_commit": "$(json_escape "$git_commit")",
  "git_dirty": ${git_dirty},
  "go_version": "$(json_escape "$go_version")",
  "k6_version": "$(json_escape "$([ "$K6_MODE" = "docker" ] && echo "grafana/k6:2.2.0" || echo "$k6_ver")")",
  "k6_mode": "$(json_escape "$K6_MODE")",
  "docker_vm_cpus": "$(docker info --format '{{.NCPU}}' 2>/dev/null || echo unknown)",
  "docker_vm_mem_bytes": "$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo unknown)",
  "docker_version": "$(json_escape "$docker_ver")",
  "compose_version": "$(json_escape "$compose_ver")",
  "platform": "$(json_escape "$os_uname")",
  "host_cpu_model": "$(json_escape "${HOST_CPU_MODEL:-13th Gen Intel(R) Core(TM) i7-13700HX}")",
  "host_physical_cores": ${HOST_PHYSICAL_CORES:-16},
  "host_logical_cpus": ${HOST_LOGICAL_CPUS:-24},
  "host_ram_mb": ${HOST_RAM_MB:-16092},
  "replicas": ${REPLICAS:-1},
  "backend_instances": ${BACKEND_INSTANCES:-1},
  "limiter_backend": "$(json_escape "${LT_LIMITER_BACKEND:-redis}")",
  "limiter_algorithm": "$(json_escape "${LT_ALGO:-token_bucket}")",
  "target_rate": ${RATE:-0},
  "backend_delay": "$(json_escape "${BACKEND_DELAY:-0s}")",
  "payload_size_bytes": ${PAYLOAD_SIZE:-256},
  "warmup_duration": "$(json_escape "${WARMUP_DURATION:-20s}")",
  "measure_duration": "$(json_escape "${MEASURE_DURATION:-30s}")",
  "start_time_utc": "${start_iso}",
  "measure_start_time_utc": "${measure_start_iso}",
  "end_time_utc": "${end_iso}",
  "k6_exit_code": ${k6_exit},
  "limits": {
    "gateway_cpus": "$(json_escape "${LT_GW_CPUS:-2.0}")",
    "gateway_mem": "$(json_escape "${LT_GW_MEM:-512m}")",
    "backend_cpus": "$(json_escape "${LT_BACKEND_CPUS:-2.0}")",
    "backend_mem": "$(json_escape "${LT_BACKEND_MEM:-512m}")",
    "redis_cpus": "$(json_escape "${LT_REDIS_CPUS:-1.5}")",
    "redis_mem": "$(json_escape "${LT_REDIS_MEM:-512m}")",
    "k6_cpus": "$(json_escape "${LT_K6_CPUS:-3.0}")",
    "k6_mem": "$(json_escape "${LT_K6_MEM:-1024m}")",
    "prometheus_cpus": "$(json_escape "${LT_PROM_CPUS:-1.0}")",
    "prometheus_mem": "$(json_escape "${LT_PROM_MEM:-1024m}")"
  },
  "env": {
    "LT_ROUTES_FILE": "$(json_escape "${LT_ROUTES_FILE:-loadtest/config/routes.full.json}")",
    "LT_MAX_CONNECTIONS": "${LT_MAX_CONNECTIONS:-10000}",
    "LT_MAX_IN_FLIGHT": "${LT_MAX_IN_FLIGHT:-5000}",
    "LT_QUEUE_SIZE": "${LT_QUEUE_SIZE:-0}",
    "LT_ACCESS_LOG_MODE": "${LT_ACCESS_LOG_MODE:-all}",
    "LT_ACCESS_LOG_MAX_PER_SECOND": "${LT_ACCESS_LOG_MAX_PER_SECOND:-50}",
    "LT_PPROF_ENABLED": "${LT_PPROF_ENABLED:-false}",
    "LT_TRUSTED_PROXIES": "$(json_escape "${LT_TRUSTED_PROXIES:-}")"
  }
}
EOF

echo "Completed ${RUN_ID} (k6 exit=${k6_exit}) -> ${OUT_DIR}"
if [ "$SETTLE_SEC" -gt 0 ]; then
  sleep "$SETTLE_SEC"
fi
