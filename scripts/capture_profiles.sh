#!/usr/bin/env bash
set -euo pipefail

# Capture a consistent profiling bundle from the isolated gateway admin listener.
# Usage: ./scripts/capture_profiles.sh [ADMIN_URL] [CPU_SECONDS] [OUT_BASE_DIR]
ADMIN_URL="${1:-http://127.0.0.1:9102}"
CPU_SECONDS="${2:-30}"
OUT_BASE="${3:-profiles}"

if ! command -v curl >/dev/null 2>&1; then
  echo "error: curl is required but not installed in PATH" >&2
  exit 1
fi

if ! [[ "$CPU_SECONDS" =~ ^[0-9]+$ ]] || [ "$CPU_SECONDS" -le 0 ] || [ "$CPU_SECONDS" -gt 60 ]; then
  echo "error: CPU_SECONDS must be an integer in [1, 60], got '$CPU_SECONDS'" >&2
  exit 1
fi

ADMIN_URL="${ADMIN_URL%/}"

probe_code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "${ADMIN_URL}/debug/pprof/" || echo "000")"
if [ "$probe_code" = "000" ]; then
  echo "error: failed to connect to admin endpoint at ${ADMIN_URL}/debug/pprof/" >&2
  exit 1
fi
if [ "$probe_code" = "404" ]; then
  echo "error: pprof is disabled at ${ADMIN_URL}/debug/pprof/ (HTTP 404). Start gateway with GATEWAY_PPROF_ENABLED=true." >&2
  exit 1
fi
if [ "$probe_code" != "200" ]; then
  echo "error: unexpected HTTP status $probe_code from ${ADMIN_URL}/debug/pprof/" >&2
  exit 1
fi

ts="$(date -u +%Y%m%d-%H%M%S)"
out_dir="${OUT_BASE}/${ts}"
mkdir -p "$out_dir"

echo "Capturing environment metadata -> ${out_dir}/env.txt"
{
  echo "timestamp_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "admin_url=${ADMIN_URL}"
  echo "cpu_seconds=${CPU_SECONDS}"
  echo "uname=$(uname -a 2>/dev/null || echo unknown)"
  echo "go_version=$(go version 2>/dev/null || echo unavailable)"
  echo "gomaxprocs_env=${GOMAXPROCS:-<unset>}"
  if command -v nproc >/dev/null 2>&1; then
    echo "nproc=$(nproc)"
  fi
  if command -v lscpu >/dev/null 2>&1; then
    lscpu | grep -E "Model name|CPU\(s\)|Thread|Core" || true
  fi
} > "${out_dir}/env.txt"

capture_one() {
  local name="$1"
  local endpoint="$2"
  local dest="${out_dir}/${name}"
  local timeout_sec="$3"
  local code
  code="$(curl -sS -f --max-time "$timeout_sec" -o "$dest" -w '%{http_code}' "${ADMIN_URL}${endpoint}")" || {
    echo "error: failed capturing ${endpoint} -> ${dest}" >&2
    exit 1
  }
  echo "Saved ${dest} (HTTP ${code}, $(wc -c < "$dest") bytes)"
}

echo "Capturing ${CPU_SECONDS}s CPU profile..."
capture_one "cpu.pb.gz" "/debug/pprof/profile?seconds=${CPU_SECONDS}" "$((CPU_SECONDS + 15))"

echo "Capturing 5s execution trace..."
capture_one "trace.out" "/debug/pprof/trace?seconds=5" "20"

capture_one "heap.pb.gz" "/debug/pprof/heap" "15"
capture_one "allocs.pb.gz" "/debug/pprof/allocs" "15"
capture_one "goroutine.pb.gz" "/debug/pprof/goroutine" "15"
capture_one "mutex.pb.gz" "/debug/pprof/mutex" "15"
capture_one "block.pb.gz" "/debug/pprof/block" "15"
capture_one "metrics.prom" "/metrics" "15"

echo "Capture complete: ${out_dir}"
echo "Reminder: do NOT commit raw captures larger than 1 MiB."
