#!/usr/bin/env bash
set -euo pipefail

# Periodically sample `docker stats --no-stream` (default ~2s interval) and readable host
# `/proc/stat` CPU counters to CSV. Note: polling every 2s invokes the Docker CLI per loop
# iteration (~100-400ms overhead recorded in self_sample_ms); never claim sub-second precision.
# Usage: ./scripts/loadtest/sample_resources.sh <OUT_DIR> [INTERVAL_SEC] [CONTAINER_NAMES_COMMA_SEPARATED]
OUT_DIR="${1:?usage: sample_resources.sh <OUT_DIR> [INTERVAL_SEC] [CONTAINERS]}"
INTERVAL="${2:-2}"
CONTAINERS_CSV="${3:-}"

mkdir -p "$OUT_DIR"
CSV_FILE="${OUT_DIR}/resources.csv"
HOST_CPU_FILE="${OUT_DIR}/host_cpu.csv"
PPROF_FILE="${OUT_DIR}/pprof_goroutines.csv"

echo "timestamp_utc,self_sample_ms,container,cpu_pct,mem_usage,mem_pct,net_io,block_io,pids" > "$CSV_FILE"
if [ -r /proc/stat ]; then
  echo "timestamp_utc,user,nice,system,idle,iowait,irq,softirq,steal" > "$HOST_CPU_FILE"
fi
if [ -n "${PPROF_ADMIN_URLS:-}" ]; then
  echo "timestamp_utc,admin_url,goroutines" > "$PPROF_FILE"
fi

stop_flag=0
trap 'stop_flag=1' TERM INT
pprof_tick=0

while [ "$stop_flag" -eq 0 ]; do
  ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  t0_ms="$(date +%s%3N 2>/dev/null || echo 0)"

  # Query all running containers cleanly (explicit missing names like transient k6 would fail docker stats).
  stats_out="$(docker stats --no-stream --format "{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}},{{.NetIO}},{{.BlockIO}},{{.PIDs}}" 2>/dev/null || true)"
  t1_ms="$(date +%s%3N 2>/dev/null || echo "$t0_ms")"
  sample_ms=$((t1_ms - t0_ms))

  if [ -n "$stats_out" ]; then
    while IFS= read -r line; do
      [ -z "$line" ] && continue
      cname="${line%%,*}"
      if [ -n "$CONTAINERS_CSV" ]; then
        case ",${CONTAINERS_CSV}," in
          *",${cname},"*) ;;
          *) continue ;;
        esac
      fi
      echo "${ts},${sample_ms},${line}" >> "$CSV_FILE"
    done <<< "$stats_out"
  fi

  if [ -r /proc/stat ]; then
    cpu_line="$(awk '/^cpu /{print $2","$3","$4","$5","$6","$7","$8","$9; exit}' /proc/stat 2>/dev/null || true)"
    [ -n "$cpu_line" ] && echo "${ts},${cpu_line}" >> "$HOST_CPU_FILE"
  fi

  # Optional ~10s admin pprof goroutine count sampling for soak scenario.
  if [ -n "${PPROF_ADMIN_URLS:-}" ]; then
    if [ $((pprof_tick % 5)) -eq 0 ]; then
      IFS=',' read -r -a urls <<< "$PPROF_ADMIN_URLS"
      for u in "${urls[@]}"; do
        [ -z "$u" ] && continue
        gcount="$(curl -sS --max-time 3 "${u%/}/debug/pprof/goroutine?debug=1" 2>/dev/null | head -n 1 | sed -n 's/.*total \([0-9][0-9]*\).*/\1/p' || true)"
        [ -n "$gcount" ] && echo "${ts},${u},${gcount}" >> "$PPROF_FILE"
      done
    fi
    pprof_tick=$((pprof_tick + 1))
  fi

  sleep "$INTERVAL" &
  wait $! || break
done
