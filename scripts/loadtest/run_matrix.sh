#!/usr/bin/env bash
set -euo pipefail

# Stage 3 Full Loadtest Matrix (Option 1: full 30s S1 windows across V0..V5, 0ms & 10ms, plus S2..S7
# and both negative controls). Assumes Stage 2 calibration has generated loadtest/rates.json.
# Supports SKIP_EXISTING=true to resume cleanly if interrupted mid-matrix.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
cd "$REPO_ROOT"

export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"
export GRAFANA_ADMIN_PASSWORD="${GRAFANA_ADMIN_PASSWORD:-changeme-dev-only}"
export K6_MODE="${K6_MODE:-docker}"

if [ ! -f loadtest/rates.json ]; then
  echo "error: loadtest/rates.json not found; run scripts/loadtest/calibrate.sh (Stage 2) first" >&2
  exit 1
fi

COMPOSE_FILES=(
  -f deployments/compose/docker-compose.yml
  -f deployments/compose/docker-compose.observability.yml
  -f deployments/compose/docker-compose.loadtest.yml
)

read_rate() {
  local key="$1"
  sed -n "s/.*\"${key}\"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p" loadtest/rates.json | head -n 1
}

R_SAT="$(read_rate r_sat)"
R_25="$(read_rate r_25)"
R_50="$(read_rate r_50)"
R_75="$(read_rate r_75)"
SKIP_EXISTING="${SKIP_EXISTING:-false}"

should_skip() {
  local id="$1"
  if [ "$SKIP_EXISTING" = "true" ] && [ -f "docs/perf/loadtest/${id}/manifest.json" ]; then
    echo "Skipping existing ${id}"
    return 0
  fi
  return 1
}

run_one() {
  local id="$1"
  shift
  if should_skip "$id"; then
    return 0
  fi
  env RUN_ID="$id" "$@" "${SCRIPT_DIR}/run_scenario.sh"
}

run_interleaved_ab() {
  local variant="$1"
  local rate="$2"
  local delay="$3"
  local reps="$4"
  local gw_urls="$5"
  local gw_reps="$6"
  local p99_hint="$7"

  for rep in $(seq 1 "$reps"); do
    run_one "s1-${variant}-r${rate}-${delay}-rep${rep}-direct" \
      SCENARIO="overhead.js" SCENARIO_NAME="s1_overhead" VARIANT="${variant}" ARM="direct" \
      TARGET_URL="http://mockbackend:9000" TARGETS="" RATE="$rate" BACKEND_DELAY="$delay" \
      EXPECTED_P99_SEC="$p99_hint" WARMUP_DURATION="20s" MEASURE_DURATION="30s" WARMUP_SEC=20 \
      REPLICAS=0

    run_one "s1-${variant}-r${rate}-${delay}-rep${rep}-gateway" \
      SCENARIO="overhead.js" SCENARIO_NAME="s1_overhead" VARIANT="${variant}" ARM="gateway" \
      TARGETS="$gw_urls" RATE="$rate" BACKEND_DELAY="$delay" \
      EXPECTED_P99_SEC="$p99_hint" WARMUP_DURATION="20s" MEASURE_DURATION="30s" WARMUP_SEC=20 \
      REPLICAS="$gw_reps"
  done
}

run_s1_variant() {
  local variant="$1"
  local routes_rel="$2"
  local backend_mode="$3"
  local gw_count="$4"
  local gw_urls="$5"

  export LT_ROUTES_FILE="../../loadtest/config/${routes_rel}"
  export LT_LIMITER_BACKEND="$backend_mode"
  if [ "$backend_mode" = "redis" ]; then
    export LT_REDIS_REQUIRE="true"
  else
    export LT_REDIS_REQUIRE="false"
  fi
  docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate redis mockbackend gateway-1 gateway-2 gateway-3 prometheus redis_exporter
  if [ "$gw_count" -eq 1 ]; then
    docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true
  fi

  for delay in "0ms" "10ms"; do
    local hint="0.03"
    [ "$delay" = "10ms" ] && hint="0.04"
    run_interleaved_ab "${variant}" "$R_25" "$delay" 3 "$gw_urls" "$gw_count" "$hint"
    run_interleaved_ab "${variant}" "$R_50" "$delay" 5 "$gw_urls" "$gw_count" "$hint"
    run_interleaved_ab "${variant}" "$R_75" "$delay" 3 "$gw_urls" "$gw_count" "$hint"
  done
}

# ==============================================================================
# S1 Overhead (Interleaved A/B across V1..V5, 25/50/75% R_sat, 0ms & 10ms)
# ==============================================================================
run_s1_variant "v1-proxy-only" "routes.proxy-only.json" "local" 1 "http://gateway-1:8080"
run_s1_variant "v2-local-tb"   "routes.local-tb.json"   "local" 1 "http://gateway-1:8080"
run_s1_variant "v3-redis-tb"   "routes.redis-tb.json"   "redis" 1 "http://gateway-1:8080"
run_s1_variant "v4-redis-swl"  "routes.redis-swl.json"  "redis" 1 "http://gateway-1:8080"
run_s1_variant "v5-full-3gw"   "routes.full.json"       "redis" 3 "http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080"

# ==============================================================================
# S2 Quota Enforcement under load + Negative Control 2 (3 replicas local backend)
# ==============================================================================
export LT_ROUTES_FILE="../../loadtest/config/routes.hotkey.json"
export LT_LIMITER_BACKEND="redis"
export LT_REDIS_REQUIRE="true"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate redis mockbackend gateway-1 gateway-2 gateway-3 prometheus redis_exporter

# Flush Redis keys cleanly before each S2 bucket check so buckets start full.
flush_redis() { docker exec gateway-dev-redis redis-cli FLUSHDB >/dev/null; }

flush_redis
run_one "s2-1gw-tb" SCENARIO="enforcement.js" SCENARIO_NAME="s2_enforcement" VARIANT="1gw-tb" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" ALGO="tb" LT_ALGO="token_bucket" RATE=800 \
  MEASURE_DURATION="20s" WARMUP_SEC=0 REPLICAS=1

flush_redis
run_one "s2-1gw-swl" SCENARIO="enforcement.js" SCENARIO_NAME="s2_enforcement" VARIANT="1gw-swl" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" ALGO="swl" LT_ALGO="sliding_window" RATE=800 \
  MEASURE_DURATION="20s" WARMUP_SEC=0 REPLICAS=1

flush_redis
run_one "s2-3gw-tb" SCENARIO="enforcement.js" SCENARIO_NAME="s2_enforcement" VARIANT="3gw-tb" ARM="gateway" \
  TARGETS="http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" ALGO="tb" LT_ALGO="token_bucket" RATE=800 \
  MEASURE_DURATION="20s" WARMUP_SEC=0 REPLICAS=3

flush_redis
run_one "s2-3gw-swl" SCENARIO="enforcement.js" SCENARIO_NAME="s2_enforcement" VARIANT="3gw-swl" ARM="gateway" \
  TARGETS="http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" ALGO="swl" LT_ALGO="sliding_window" RATE=800 \
  MEASURE_DURATION="20s" WARMUP_SEC=0 REPLICAS=3

# Negative Control 2: 3 replicas running with local backend -> fails global bound check (~3x quota).
# Cap local limiter key table to 500 for this single-key test so routes.hotkey.json's 50k SWL route fits within the 512 MiB local SWL worst-case guard.
export LT_LIMITER_BACKEND="local" LT_REDIS_REQUIRE="false" LT_LIMITER_MAX_KEYS="500"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1 gateway-2 gateway-3
run_one "s2-3gw-local-negctrl" SCENARIO="enforcement.js" SCENARIO_NAME="s2_enforcement" VARIANT="3gw-local-negctrl" ARM="gateway" \
  TARGETS="http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" ALGO="tb" LT_ALGO="token_bucket" RATE=800 \
  MEASURE_DURATION="20s" WARMUP_SEC=0 REPLICAS=3

# ==============================================================================
# S3 Stress Ramp + Negative Control 1 (deliberately saturated backend cpus=0.25)
# ==============================================================================
export LT_ROUTES_FILE="../../loadtest/config/routes.full.json" LT_LIMITER_BACKEND="redis" LT_REDIS_REQUIRE="true" LT_LIMITER_MAX_KEYS="100000"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate mockbackend gateway-1 prometheus redis_exporter
docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true

run_one "s3-stress-ramp" SCENARIO="stress_ramp.js" SCENARIO_NAME="s3_stress_ramp" VARIANT="full-1gw" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" RATE=12000 WARMUP_DURATION="20s" MEASURE_DURATION="540s" WARMUP_SEC=20 \
  EXPECTED_P99_SEC="0.06" REPLICAS=1

# Negative Control 1: constrain backend to 0.25 CPU at 50% R_sat -> must be marked RIG-LIMITED.
LT_BACKEND_CPUS="0.25" docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate mockbackend
run_one "s1-negctrl-sat-backend" SCENARIO="overhead.js" SCENARIO_NAME="s1_overhead" VARIANT="negctrl-sat-backend" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" RATE="$R_50" BACKEND_DELAY="0ms" \
  WARMUP_DURATION="20s" MEASURE_DURATION="30s" WARMUP_SEC=20 LT_BACKEND_CPUS="0.25" REPLICAS=1
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate mockbackend

# ==============================================================================
# S4 Spike (with Module 13 MAX_IN_FLIGHT=85 cap vs uncapped MAX_IN_FLIGHT=0)
# Using BACKEND_DELAY=15ms so steady 3000 RPS holds ~48 slots (<85), while 8000 RPS spike >125 (>85).
# ==============================================================================
LT_MAX_IN_FLIGHT="85" LT_MAX_CONNECTIONS="10000" docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1
run_one "s4-spike-capped" SCENARIO="spike.js" SCENARIO_NAME="s4_spike" VARIANT="capped-85" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" SPIKE_RATE=8000 BACKEND_DELAY="15ms" \
  LT_MAX_IN_FLIGHT="85" EXPECTED_P99_SEC="0.05" WARMUP_DURATION="20s" MEASURE_DURATION="107s" WARMUP_SEC=20 REPLICAS=1

LT_MAX_IN_FLIGHT="0" LT_MAX_CONNECTIONS="0" docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1
run_one "s4-spike-uncapped" SCENARIO="spike.js" SCENARIO_NAME="s4_spike" VARIANT="uncapped" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" SPIKE_RATE=8000 BACKEND_DELAY="15ms" \
  LT_MAX_IN_FLIGHT="0" LT_MAX_CONNECTIONS="0" EXPECTED_P99_SEC="0.05" WARMUP_DURATION="20s" MEASURE_DURATION="107s" WARMUP_SEC=20 REPLICAS=1

# Restore defaults before S5/S6/S7.
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1

# ==============================================================================
# S6 Redis Contention (hot key, 10k XFF IPs, 1% skew) x (TB, SWL) x (1gw, 3gw)
# ==============================================================================
run_s6_suite() {
  local reps="$1"
  local gw_urls="$2"
  local routes_rel="$3"
  local trusted="$4"

  export LT_ROUTES_FILE="../../loadtest/config/${routes_rel}"
  export LT_TRUSTED_PROXIES="$trusted"
  export LT_LIMITER_BACKEND="redis" LT_REDIS_REQUIRE="true"
  docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1 gateway-2 gateway-3
  if [ "$reps" -eq 1 ]; then
    docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true
  fi

  local modes=()
  if [ "$routes_rel" = "routes.hotkey.json" ]; then
    modes=("unlim_key")
  else
    modes=("many_ips" "skewed_1pct")
  fi

  for cm in "${modes[@]}"; do
    for algo in "tb" "swl"; do
      local path="/load"
      local alg_name="token_bucket"
      local req_client="$cm"
      if [ "$algo" = "swl" ]; then
        path="/load/swl"
        alg_name="sliding_window"
        [ "$cm" = "unlim_key" ] && req_client="unlim_key_swl"
      fi
      flush_redis
      run_one "s6-${cm}-${algo}-${reps}gw" SCENARIO="redis_contention.js" SCENARIO_NAME="s6_redis_contention" \
        VARIANT="${cm}-${algo}-${reps}gw" ARM="gateway" TARGETS="$gw_urls" TARGET_PATH="$path" \
        CLIENT_MODE="$req_client" LT_ALGO="$alg_name" RATE="$R_50" EXPECTED_P99_SEC="0.03" \
        WARMUP_DURATION="20s" MEASURE_DURATION="30s" WARMUP_SEC=20 REPLICAS="$reps" LT_TRUSTED_PROXIES="$trusted"
    done
  done
}

run_s6_suite 1 "http://gateway-1:8080" "routes.hotkey.json" ""
run_s6_suite 3 "http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" "routes.hotkey.json" ""
run_s6_suite 1 "http://gateway-1:8080" "routes.manykeys.json" "172.28.0.0/16"
run_s6_suite 3 "http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" "routes.manykeys.json" "172.28.0.0/16"
export LT_TRUSTED_PROXIES=""

# ==============================================================================
# S7 Replica Scaling (1, 2, 3 replicas through 0.5x..3.0x R_sat)
# ==============================================================================
export LT_ROUTES_FILE="../../loadtest/config/routes.full.json" LT_LIMITER_BACKEND="redis" LT_REDIS_REQUIRE="true"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1 gateway-2 gateway-3

docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true
run_one "s7-scale-1gw" SCENARIO="replica_scaling.js" SCENARIO_NAME="s7_replica_scaling" VARIANT="1gw" ARM="gateway" \
  TARGETS="http://gateway-1:8080" RATE="$((R_SAT * 3))" EXPECTED_P99_SEC="0.04" \
  WARMUP_DURATION="15s" MEASURE_DURATION="180s" WARMUP_SEC=15 REPLICAS=1

docker compose "${COMPOSE_FILES[@]}" start gateway-2 >/dev/null 2>&1 || docker compose "${COMPOSE_FILES[@]}" up -d --wait gateway-2
run_one "s7-scale-2gw" SCENARIO="replica_scaling.js" SCENARIO_NAME="s7_replica_scaling" VARIANT="2gw" ARM="gateway" \
  TARGETS="http://gateway-1:8080,http://gateway-2:8080" RATE="$((R_SAT * 3))" EXPECTED_P99_SEC="0.04" \
  WARMUP_DURATION="15s" MEASURE_DURATION="180s" WARMUP_SEC=15 REPLICAS=2

docker compose "${COMPOSE_FILES[@]}" start gateway-3 >/dev/null 2>&1 || docker compose "${COMPOSE_FILES[@]}" up -d --wait gateway-3
run_one "s7-scale-3gw" SCENARIO="replica_scaling.js" SCENARIO_NAME="s7_replica_scaling" VARIANT="3gw" ARM="gateway" \
  TARGETS="http://gateway-1:8080,http://gateway-2:8080,http://gateway-3:8080" RATE="$((R_SAT * 3))" EXPECTED_P99_SEC="0.04" \
  WARMUP_DURATION="15s" MEASURE_DURATION="180s" WARMUP_SEC=15 REPLICAS=3

# ==============================================================================
# S5 Soak (30m at 50% R_sat with pprof enabled + 10s goroutine/Prometheus/docker sampling)
# ==============================================================================
export LT_PPROF_ENABLED="true"
docker compose "${COMPOSE_FILES[@]}" up -d --wait --force-recreate gateway-1
docker compose "${COMPOSE_FILES[@]}" stop gateway-2 gateway-3 >/dev/null 2>&1 || true
run_one "s5-soak-30m" SCENARIO="soak.js" SCENARIO_NAME="s5_soak" VARIANT="full-1gw" ARM="gateway" \
  TARGET_URL="http://gateway-1:8080" TARGETS="" RATE="$R_50" EXPECTED_P99_SEC="0.03" \
  WARMUP_DURATION="20s" MEASURE_DURATION="30m" WARMUP_SEC=20 SAMPLE_INTERVAL=2 \
  LT_PPROF_ENABLED="true" PPROF_ADMIN_URLS="http://127.0.0.1:9201" REPLICAS=1
export LT_PPROF_ENABLED="false"

go run ./cmd/benchreport -runs-dir docs/perf/loadtest -update-benchmarks docs/BENCHMARKS.md
