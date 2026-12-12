#!/usr/bin/env bash
set -euo pipefail

# Capture Redis INFO stats, commandstats, memory, and cpu before/after a run.
# Usage: ./scripts/loadtest/redis_snapshot.sh <before|after> <OUT_DIR> [COMPOSE_ARGS_STRING]
PHASE="${1:?usage: redis_snapshot.sh <before|after> <OUT_DIR>}"
OUT_DIR="${2:?missing OUT_DIR}"
REDIS_CONTAINER="${LT_REDIS_CONTAINER:-gateway-dev-redis}"

mkdir -p "$OUT_DIR"
DEST="${OUT_DIR}/redis_${PHASE}.txt"

if ! docker inspect "$REDIS_CONTAINER" >/dev/null 2>&1; then
  echo "# redis container unavailable" > "$DEST"
  exit 0
fi

{
  echo "# timestamp_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  docker exec "$REDIS_CONTAINER" redis-cli INFO commandstats stats memory cpu 2>/dev/null || echo "# redis-cli INFO failed"
} > "$DEST"
