#!/usr/bin/env bash
set -euo pipefail

# Query Prometheus HTTP query_range API over [START_RFC3339, END_RFC3339] and store raw JSON.
# Usage: ./scripts/loadtest/collect_prometheus.sh <OUT_DIR> <START_ISO> <END_ISO> [PROM_URL] [STEP]
OUT_DIR="${1:?usage: collect_prometheus.sh <OUT_DIR> <START_ISO> <END_ISO> [PROM_URL] [STEP]}"
START_ISO="${2:?missing START_ISO}"
END_ISO="${3:?missing END_ISO}"
PROM_URL="${4:-http://127.0.0.1:9090}"
STEP="${5:-5s}"

export MSYS_NO_PATHCONV=1
mkdir -p "${OUT_DIR}/prometheus"
PROM_URL="${PROM_URL%/}"

if ! curl -sSf --max-time 3 "${PROM_URL}/-/ready" >/dev/null 2>&1; then
  echo "{\"status\":\"unavailable\",\"url\":\"${PROM_URL}\"}" > "${OUT_DIR}/prometheus/_status.json"
  exit 0
fi

echo "{\"status\":\"ok\",\"url\":\"${PROM_URL}\",\"start\":\"${START_ISO}\",\"end\":\"${END_ISO}\",\"step\":\"${STEP}\"}" > "${OUT_DIR}/prometheus/_status.json"

query_range() {
  local name="$1"
  local expr="$2"
  local dest="${OUT_DIR}/prometheus/${name}.json"
  curl -sS --max-time 10 -G "${PROM_URL}/api/v1/query_range" \
    --data-urlencode "query=${expr}" \
    --data-urlencode "start=${START_ISO}" \
    --data-urlencode "end=${END_ISO}" \
    --data-urlencode "step=${STEP}" \
    -o "$dest" || echo '{"status":"error"}' > "$dest"
}

query_range "gateway_cpu" 'sum by (instance) (rate(process_cpu_seconds_total{job="gateway"}[1m]))'
query_range "gateway_rss" 'process_resident_memory_bytes{job="gateway"}'
query_range "gateway_goroutines" 'go_goroutines{job="gateway"}'
query_range "gateway_heap" 'go_memstats_heap_inuse_bytes{job="gateway"}'
query_range "gateway_open_fds" 'process_open_fds{job="gateway"}'
query_range "gateway_in_flight" 'gateway_http_in_flight_requests'
query_range "gateway_shed_rate" 'sum by (instance, reason) (rate(gateway_overload_shed_total[1m]) + rate(gateway_pool_overload_shed_total[1m]))'
query_range "gateway_shed_total" 'sum by (reason) (gateway_overload_shed_total) or sum by (pool) (gateway_pool_overload_shed_total)'
query_range "gateway_ratelimit_429" 'sum by (policy, decision) (rate(gateway_ratelimit_decisions_total{decision="denied"}[1m]))'
query_range "gateway_redis_op_p99" 'histogram_quantile(0.99, sum by (le, op) (rate(gateway_redis_operation_duration_seconds_bucket[1m])))'
query_range "gateway_redis_op_buckets" 'sum by (le) (increase(gateway_redis_operation_duration_seconds_bucket[1m]))'
query_range "gateway_pre_upstream_p99" 'histogram_quantile(0.99, sum by (le) (rate(gateway_pre_upstream_duration_seconds_bucket[1m])))'
query_range "gateway_pre_upstream_p50" 'histogram_quantile(0.50, sum by (le) (rate(gateway_pre_upstream_duration_seconds_bucket[1m])))'
query_range "gateway_redis_pool_hits" 'sum by (instance) (gateway_redis_pool_hits_total)'
query_range "gateway_redis_pool_misses" 'sum by (instance) (gateway_redis_pool_misses_total)'
query_range "gateway_redis_pool_timeouts" 'sum by (instance) (gateway_redis_pool_timeouts_total)'
query_range "redis_exporter_cmds_rate" 'sum by (cmd) (rate(redis_commands_total[1m]))'
query_range "redis_exporter_mem" 'redis_memory_used_bytes'
