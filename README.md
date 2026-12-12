# High-Throughput Distributed Rate Limiter & API Gateway

A Go-based distributed API gateway and rate limiter designed to enforce consistent per-client traffic policies across multiple gateway replicas backed by Redis, with explicit failure-handling semantics, circuit breaking, load shedding, and observability.

> **Current status (Module 17):** Open-model `k6` load & stress testing (`S0`–`S7`), single-host Compose resource/Prometheus capture, `cmd/benchreport` Markdown generation, and `248` full calibration/matrix runs + `9` smoke runs are complete and documented in [docs/LOADTEST.md](docs/LOADTEST.md) and [docs/BENCHMARKS.md](docs/BENCHMARKS.md). Production Docker hardening and chaos injection remain planned (Modules 18–20).

## Prerequisites

- Go 1.26+ (minimum directive 1.22; `github.com/redis/go-redis/v9` added in Module 08)
- `make` and Docker (for `make redis-up`, `make test-redis`, and `make compose-up`)

## Quick Start

### Build

```sh
make build
# builds bin/gateway, bin/mockbackend, bin/hashkey, bin/quotacheck, and bin/dashcheck
```

### Generate an API Key Hash (`cmd/hashkey`)

Never place raw API keys in config files or command-line arguments. Pipe the key via stdin to `cmd/hashkey`:

```sh
printf 'my-secret-key' | go run ./cmd/hashkey
```

Place the resulting 64-character hex digest into `api_keys[].key_sha256` in your routes config file.

### Run Mock Backends + Gateway

```sh
go run ./cmd/mockbackend -addr :9001
go run ./cmd/mockbackend -addr :9002
GATEWAY_ROUTES_FILE=configs/gateway.example.json go run ./cmd/gateway
```

### Multi-Replica Verification (`cmd/quotacheck` + Dev Compose)

```sh
# Start 3 gateway replicas (ports 8081, 8082, 8083) + Redis + mockbackend
make compose-up

# Verify combined quota enforcement across all 3 replicas
make quotacheck-compose

# Tear down the dev Compose stack
make compose-down
```

You can also invoke `cmd/quotacheck` directly against any list of gateway URLs:

```sh
QUOTACHECK_API_KEY=compose-demo-key go run ./cmd/quotacheck \
  -targets http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083 \
  -path /api/users -algo tb -burst 20 -rate 50 -per 1s -duration 5s -concurrency 12
```

### Observability Stack & Dashboard Validation (Module 15)

```sh
# Validate Grafana dashboards & alerts statically against compiled Prometheus metrics
make dashcheck-static

# Copy deployments/compose/.env.example -> deployments/compose/.env, then start the stack
make obs-up

# Query live Prometheus (/api/v1/query) for every dashboard & alert query
make dashcheck-live

# Tear down observability + compose services
make obs-down
```

Localhost URLs: Grafana `http://127.0.0.1:3000`, Prometheus `http://127.0.0.1:9090`, replica admin `/metrics` on `127.0.0.1:9201`–`9203`, `redis_exporter` on `127.0.0.1:9121/metrics`.

### Test & Verify

```sh
make test          # go test -count=1 ./... (includes TestGatewayFullAllocsPerRun)
make race          # go test -race -count=1 ./...
make vet           # go vet ./...
make fmt           # fails if any Go file needs gofmt
make bench-tools   # installs pinned benchstat tool cleanly outside go.mod
make bench         # runs -count=10 full gateway benchmarks with -benchmem
```

### Load & Stress Testing (`k6` + Compose Overlay, Module 17)

```sh
make loadtest-smoke       # smoke-test all 9 k6 scenarios against Compose
make loadtest-calibrate   # run S0 capacity probes and regenerate loadtest/rates.json
make loadtest-matrix      # run full S1-S7 matrix (set SKIP_EXISTING=true to resume)
make loadtest-report      # regenerate benchreport tables inside docs/BENCHMARKS.md
make loadtest-down        # tear down the loadtest Compose stack
```

## Routes & Policy File Schema

See [configs/gateway.example.json](configs/gateway.example.json) for a full example:

```json
{
  "pools": [
    {
      "name": "users",
      "instances": [
        { "url": "http://localhost:9001" },
        { "url": "http://localhost:9002" }
      ],
      "health_check": {
        "enabled": true,
        "path": "/healthz",
        "interval": "5s",
        "timeout": "2s",
        "unhealthy_threshold": 3,
        "healthy_threshold": 2
      },
      "circuit_breaker": {
        "enabled": true,
        "window": "10s",
        "min_requests": 20,
        "failure_ratio": 0.5,
        "open_timeout": "10s",
        "max_open_timeout": "60s",
        "half_open_max_requests": 1,
        "half_open_successes": 2,
        "failure_statuses": [502, 503, 504]
      },
      "retry": {
        "enabled": false,
        "max_attempts": 2,
        "backoff_base": "25ms",
        "backoff_max": "250ms",
        "budget_ratio": 0.2,
        "budget_min_per_second": 5,
        "methods": ["GET", "HEAD", "OPTIONS"],
        "statuses": [502, 503, 504],
        "max_retry_body_bytes": 0
      },
      "header_timeout": "3s",
      "max_concurrent": 200,
      "queue_size": 0,
      "queue_timeout": "50ms"
    }
  ],
  "policies": [
    { "id": "free", "algorithm": "token_bucket", "limit": 100, "per": "1m", "burst": 20 },
    { "id": "pro",  "algorithm": "sliding_window", "limit": 1000, "window": "1m" }
  ],
  "api_keys": [
    {
      "key_sha256": "e0744bf7c2c13640a99924124cc8e110f5e246a64c5a37360d4bc1c811bc12be",
      "policy": "pro",
      "label": "acme-prod"
    }
  ],
  "routes": [
    { "id": "users-default", "path_prefix": "/users", "pool": "users", "policy": "free", "timeout": "15s" },
    { "id": "orders-open",   "path_prefix": "/orders", "pool": "users" }
  ]
}
```

- **`pools[].circuit_breaker`** *(optional)*: Enabled by default per instance; see [docs/RESILIENCE.md](docs/RESILIENCE.md) for the state machine, 10-bucket failure ratio window, and failure status table. Pools support up to 64 instances.
- **`pools[].retry`** *(optional)*: Disabled by default (`enabled: false`); enforces a 10s sliding retry budget (`max(requests * budget_ratio, 10 * budget_min_per_second)`), full-jitter backoff, and safe idempotent methods (`POST`/`PATCH` are rejected by validation).
- **`pools[].header_timeout`**, **`max_concurrent`**, **`queue_size`**, **`queue_timeout`** *(optional)*: `header_timeout` (`> 0` and `<= GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT`) limits per-attempt header wait; `max_concurrent` (`>= 0`, `0` = none) isolates per-pool concurrency with optional bounded `queue_size` (`>= 0`) and `queue_timeout` (`> 0` when `queue_size > 0`).
- **`routes[].timeout`** *(optional)*: Overrides `GATEWAY_REQUEST_TIMEOUT` for a route (`> 0` and strictly `< GATEWAY_WRITE_TIMEOUT`).
- **`policies`**: Unique `id` matching `^[a-z0-9][a-z0-9_-]{0,63}$`; `algorithm` in `{"token_bucket", "sliding_window"}`; optional `failure_mode` in `{"fail_closed", "fail_open", "bounded_local", "lease"}` (`fail_closed` default; `"lease"` requires `"token_bucket"`). `token_bucket` requires `limit > 0`, `per > 0`, `burst >= 1`; `sliding_window` requires `limit >= 1`, `window > 0`.
- **`api_keys`**: `key_sha256` (64-char hex, unique), existing `policy`, non-empty unique `label`. Unknown/empty/oversized `X-API-Key` requests fail with `401` and never fall back to IP limiting.
- **`routes[].policy`** *(optional)*: Default policy for anonymous/IP clients on that route; routes without `policy` are not rate limited for anonymous requests.

## Environment Configuration

| Environment Variable | Default | Validation / Allowed Values | Description |
| --- | --- | --- | --- |
| `GATEWAY_ROUTES_FILE` | *(required)* | Non-empty file path | Path to the JSON pools, policies, keys, and routes file. |
| `GATEWAY_TRUSTED_PROXIES` | *(empty)* | Comma-separated IPv4/IPv6 CIDRs | Trusted proxy CIDRs allowed to supply `X-Forwarded-For` (rightmost-untrusted). Empty ignores `X-Forwarded-For`. |
| `GATEWAY_LIMITER_MAX_KEYS` | `100000` | Integer `> 0` | Max tracked keys per local policy limiter instance. |
| `GATEWAY_LIMITER_BACKEND` | `local` | `local` or `redis` | Rate-limiter backend (`redis` requires `GATEWAY_REDIS_ADDR`). |
| `GATEWAY_INSTANCE_ID` | OS hostname (`"unknown"` fallback) | Matches `^[A-Za-z0-9._-]{1,64}$` | Instance identifier attached as `"instance"` to every app log line. |
| `GATEWAY_LISTEN_ADDR` | `:8080` | `host:port` (numeric port `0`–`65535`) | HTTP server bind address. |
| `GATEWAY_ADMIN_ADDR` | `127.0.0.1:9102` | `host:port` (empty disables metrics/admin; cannot conflict with `GATEWAY_LISTEN_ADDR`) | Unauthenticated admin listener serving `/metrics`, `/healthz`, and opt-in `/debug/pprof/`. |
| `GATEWAY_PPROF_ENABLED` | `false` | `true` or `false` (requires non-empty `GATEWAY_ADMIN_ADDR`) | Mounts `/debug/pprof/` on admin listener (`seconds <= 60`, max 1 concurrent capture, raises `WriteTimeout` to `75s`). |
| `GATEWAY_PPROF_MUTEX_FRACTION` | `0` | Integer `>= 0` | Sets `runtime.SetMutexProfileFraction` (`0` disables mutex contention sampling). |
| `GATEWAY_PPROF_BLOCK_RATE` | `0` | Integer `>= 0` | Sets `runtime.SetBlockProfileRate` in nanoseconds (`0` disables blocking profile sampling). |
| `GATEWAY_SHUTDOWN_TIMEOUT` | `15s` | Go duration `> 0` | Graceful drain deadline before forcing `Close()`. |
| `GATEWAY_READ_HEADER_TIMEOUT` | `5s` | Go duration `> 0` | Max time to read client request headers. |
| `GATEWAY_READ_TIMEOUT` | `30s` | Go duration `> 0` | Max time to read the entire client request (headers + body). |
| `GATEWAY_WRITE_TIMEOUT` | `60s` | Go duration `> 0` and `> GATEWAY_REQUEST_TIMEOUT` | Max time before timing out writes of the response. |
| `GATEWAY_IDLE_TIMEOUT` | `120s` | Go duration `> 0` | Max idle keep-alive time between client requests. |
| `GATEWAY_REQUEST_TIMEOUT` | `30s` | Go duration `> 0` | End-to-end proxy request deadline per request. |
| `GATEWAY_MAX_CONNECTIONS` | `10000` | Integer `>= 0` (`0` = unlimited) | Max concurrent accepted client TCP sockets. |
| `GATEWAY_MAX_IN_FLIGHT` | `5000` | Integer `>= 0` (`0` = unlimited) | Global concurrency cap before shed / wait queue. |
| `GATEWAY_QUEUE_SIZE` | `0` | Integer `>= 0` (`0` = no queue) | Bounded global wait queue length when `MAX_IN_FLIGHT` is full. |
| `GATEWAY_QUEUE_TIMEOUT` | `100ms` | Go duration (`> 0` when `QUEUE_SIZE > 0`) | Max wait time in global overload queue before `503 queue_timeout`. |
| `GATEWAY_MAX_REQUEST_BODY_BYTES` | `10485760` | Integer `>= 0` (`0` = unlimited) | Max inbound request body bytes (`10 MiB` default; `413` on excess). |
| `GATEWAY_MAX_HEADER_BYTES` | `65536` | Integer `> 0` | Applied to `http.Server.MaxHeaderBytes` (`431` on excess). |
| `GATEWAY_UPSTREAM_DIAL_TIMEOUT` | `2s` | Go duration `> 0` | TCP connect timeout to upstream instances. |
| `GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT` | `5s` | Go duration `> 0` | TLS handshake timeout with upstream instances. |
| `GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT` | `10s` | Go duration `> 0` | Max wait for upstream response headers after writing request. |
| `GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT` | `90s` | Go duration `> 0` | Max time an idle upstream connection stays in the pool. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS` | `512` | Integer `> 0` | Total pooled idle upstream connections across all pools. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST` | `128` | Integer `> 0` | Pooled idle connections kept per upstream host (Go default is `2`). |
| `GATEWAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` | Minimum structured log level. |
| `GATEWAY_LOG_FORMAT` | `json` | `json`, `text` | Structured log output format (`log/slog`). |
| `GATEWAY_ACCESS_LOG_MODE` | `all` | `all`, `errors_and_slow`, `off` | Access-log emission mode (`off` still populates metrics). |
| `GATEWAY_ACCESS_LOG_SLOW_THRESHOLD` | `1s` | Go duration `> 0` | Slow-request cutoff logged in `errors_and_slow` mode. |
| `GATEWAY_ACCESS_LOG_SAMPLE_RATE` | `0` | Finite float `0`–`1` | Deterministic FNV-1a+SplitMix64 sample rate for fast `<400` requests in `errors_and_slow` mode. |
| `GATEWAY_ACCESS_LOG_MAX_PER_SECOND` | `50` | Integer `>= 0` (`0` = unlimited) | Per-`Outcome` cap/s on `status >= 400` access logs across every mode. |
| `GATEWAY_REDIS_ADDR` | *(empty — disabled)* | Empty or `host:port` | Optional Redis server address (`host:port`). Empty disables Redis client initialization. |
| `GATEWAY_REDIS_PASSWORD` | *(empty)* | Any string | Redis `AUTH` password (redacted from logs, `%v`/`%+v`, and error outputs). |
| `GATEWAY_REDIS_DB` | `0` | Integer `>= 0` | Redis logical database index. |
| `GATEWAY_REDIS_KEY_PREFIX` | `rl` | Matches `^[a-z0-9][a-z0-9_-]{0,31}$` | Namespace prefix for distributed rate-limit Redis keys. |
| `GATEWAY_REDIS_POOL_SIZE` | `10 * GOMAXPROCS` | Integer `>= 1` | Maximum connections in the Redis client pool. |
| `GATEWAY_REDIS_MIN_IDLE_CONNS` | `4` | Integer `0..POOL_SIZE` | Minimum idle connections retained in the Redis pool. |
| `GATEWAY_REDIS_DIAL_TIMEOUT` | `200ms` | Go duration `> 0` | TCP connect timeout to Redis. |
| `GATEWAY_REDIS_READ_TIMEOUT` | `50ms` | Go duration `> 0` | Socket read timeout per Redis command. |
| `GATEWAY_REDIS_WRITE_TIMEOUT` | `50ms` | Go duration `> 0` | Socket write timeout per Redis command. |
| `GATEWAY_REDIS_POOL_TIMEOUT` | `25ms` | Go duration `> 0` | Max wait for a free connection from the Redis pool. |
| `GATEWAY_REDIS_OP_TIMEOUT` | `50ms` | Go duration `> 0` | Per-operation context deadline applied by `redisstore.Client.OpContext`. |
| `GATEWAY_REDIS_REQUIRE_ON_START` | `false` | `true` or `false` | When `true` and `GATEWAY_REDIS_ADDR` is set, abort startup if the initial `PING` fails. |
| `GATEWAY_REDIS_FAILURE_THRESHOLD` | `5` | Integer `>= 1` | Consecutive Redis failures before switching the detector to `Degraded`. |
| `GATEWAY_REDIS_PROBE_INTERVAL` | `1s` | Go duration `> 0` | Base interval between single-flight recovery probes while `Degraded`. |
| `GATEWAY_REDIS_PROBE_MAX_INTERVAL` | `10s` | Go duration `>= PROBE_INTERVAL` | Maximum exponential backoff interval between recovery probes. |
| `GATEWAY_EXPECTED_REPLICAS` | `0` *(unset)* | Integer `>= 0` (`>= 1` required if using `bounded_local` or `lease`) | Expected gateway replica count used to scale local fallback budgets and lease chunks. |
| `GATEWAY_FALLBACK_SAFETY_PERCENT` | `80` | Integer `1..100` | Safety scaling factor (`%`) applied to local fallback sizing and lease chunks. |
| `GATEWAY_LEASE_TTL` | `2s` | Go duration `> 0` | Lifetime of per-client token lease chunks cached locally in `lease` mode. |

## Documentation

- [docs/API.md](docs/API.md): Gateway endpoints, `RateLimit-*` headers, and error codes (`401`, `404`, `429`, `502`, `503`, `504`).
- [docs/ALGORITHMS.md](docs/ALGORITHMS.md): Token bucket vs. sliding window log math, memory measurements, and benchmarks.
- [docs/REDIS.md](docs/REDIS.md): Redis key schema, lossless TTL formulas, error classification, and local test stack.
- [docs/REDIS_SCRIPTS.md](docs/REDIS_SCRIPTS.md): Line-by-line annotated Lua scripts, atomicity, precision (`2^52` bound), and failover caveats.
- [docs/DISTRIBUTED_LIMITING.md](docs/DISTRIBUTED_LIMITING.md): Multi-replica quota bounds, reload semantics, and Compose verification workflow.
- [docs/FAILURE_MODES.md](docs/FAILURE_MODES.md): Detector state machine, failure policies, local sizing bounds, Stage B leasing, and trade-offs.
- [docs/RESILIENCE.md](docs/RESILIENCE.md): Per-instance circuit breakers, budgeted retries, full-jitter backoff, and amplification bounds.
- [docs/OVERLOAD.md](docs/OVERLOAD.md): Connection/concurrency shedding, Little's Law sizing, deadlines, and body limits.
- [docs/METRICS.md](docs/METRICS.md): Prometheus metrics catalog, label cardinality policy, admin endpoint bounds, and histogram buckets.
- [docs/LOGGING.md](docs/LOGGING.md): Access-log JSON schema, volume control, correlation (`logging.FromContext`), redaction, and sample outputs.
- [docs/OPERATIONS.md](docs/OPERATIONS.md): Alert playbooks, dashboard guide, latency caveats, and observability stack commands.
- [docs/PROFILING.md](docs/PROFILING.md): Isolated `pprof` workflow, `scripts/capture_profiles.sh`, `gctrace` reading, `GOGC`/`GOMEMLIMIT` measurements, and Go 1.26 `GOMAXPROCS`.
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md): Full-chain benchmark methodology, interleaved `benchstat` before/after comparison, top allocation sites, Module 17 `k6` load-test results, and environment caveats.
- [docs/LOADTEST.md](docs/LOADTEST.md): Open-model `k6 v2.2.0` methodology, validity rules, error-rate definitions, and threats to validity.
- [ARCHITECTURE.md](ARCHITECTURE.md): Request lifecycle, security choices, and limitations.
- [DEVELOPMENT.md](DEVELOPMENT.md): Contributor workflow and coding standards.
- [docs/PROGRESS.md](docs/PROGRESS.md): Module-by-module implementation tracker.
