# High-Throughput Distributed Rate Limiter & API Gateway

A Go-based distributed API gateway and rate limiter designed to enforce consistent per-client traffic policies across multiple gateway replicas backed by Redis, with explicit failure-handling semantics, circuit breaking, load shedding, and observability.

> **Current status (Module 04):** Lock-free round-robin load balancing across healthy instances and bounded, hysteresis-based active HTTP health checking with health-state carryover on `SIGHUP` reloads. Circuit breakers, retries, passive failure detection, rate limiting, Redis, and metrics remain planned.

## Prerequisites

- Go 1.25+ (minimum directive 1.22; standard library only in Modules 01–04)
- `make` (optional, for convenience targets)

## Quick Start

### Build

```sh
make build
# builds bin/gateway and bin/mockbackend
```

### Run Three Mock Backends + Gateway

Start three mock backends in separate terminals:

```sh
go run ./cmd/mockbackend -addr :9001
go run ./cmd/mockbackend -addr :9002
go run ./cmd/mockbackend -addr :9003
```

Start the gateway using [configs/gateway.example.json](configs/gateway.example.json):

```sh
GATEWAY_ROUTES_FILE=configs/gateway.example.json go run ./cmd/gateway
```

Test round-robin load balancing and active health checks:

```sh
# Requests spread across :9001, :9002, :9003
for i in $(seq 1 6); do curl -s http://localhost:8080/users/echo | grep -o '"addr":"[^"]*"'; done

# Mark :9002 unhealthy; after interval * unhealthy_threshold + timeout it leaves rotation
curl -X POST "http://localhost:9002/admin/health?status=down"

# Bring :9002 back; after interval * healthy_threshold it rejoins rotation
curl -X POST "http://localhost:9002/admin/health?status=up"
```

### Test & Verify

```sh
make test   # go test -count=1 ./...
make race   # go test -race -count=1 ./...
make vet    # go vet ./...
make fmt    # fails if any Go file needs gofmt
```

## Routes File Schema

The routes file is decoded strictly (`DisallowUnknownFields`, no trailing JSON/data) and validated as a whole before startup or reload swap:

```json
{
  "pools": [
    {
      "name": "users",
      "instances": [
        { "url": "http://localhost:9001" },
        { "url": "http://localhost:9002" },
        { "url": "http://localhost:9003" }
      ],
      "health_check": {
        "enabled": true,
        "path": "/healthz",
        "interval": "5s",
        "timeout": "2s",
        "unhealthy_threshold": 3,
        "healthy_threshold": 2
      }
    },
    {
      "name": "orders",
      "instances": [
        { "url": "http://localhost:9002" }
      ]
    }
  ],
  "routes": [
    {
      "id": "users-api-host",
      "host": "api.example.com",
      "path_prefix": "/users",
      "pool": "users"
    },
    {
      "id": "users-default",
      "path_prefix": "/users",
      "pool": "users"
    },
    {
      "id": "orders-default",
      "path_prefix": "/orders",
      "pool": "orders"
    }
  ]
}
```

### Health Check Defaults & Rules

| Field | Default | Validation Rule |
| --- | --- | --- |
| `enabled` | `true` | Boolean; `false` disables probes and keeps all instances healthy. |
| `path` | `"/healthz"` | Must start with `"/"`. |
| `interval` | `"5s"` | Go duration `> 0`. |
| `timeout` | `"2s"` | Go duration `> 0` and strictly `< interval`. |
| `unhealthy_threshold` | `3` | Integer `>= 1`. |
| `healthy_threshold` | `2` | Integer `>= 1`. |

## Environment Configuration

All process-level settings are configured via environment variables with the `GATEWAY_` prefix. Invalid values are validated eagerly at startup and all errors are aggregated via `errors.Join`.

| Environment Variable | Default | Validation / Allowed Values | Description |
| --- | --- | --- | --- |
| `GATEWAY_ROUTES_FILE` | *(required)* | Non-empty file path | Path to the JSON pools and routes config file. |
| `GATEWAY_LISTEN_ADDR` | `:8080` | `host:port` (numeric port `0`–`65535`) | HTTP server bind address. |
| `GATEWAY_SHUTDOWN_TIMEOUT` | `15s` | Go duration `> 0` | Graceful drain deadline before forcing `Close()`. |
| `GATEWAY_READ_HEADER_TIMEOUT` | `5s` | Go duration `> 0` | Max time to read client request headers. |
| `GATEWAY_READ_TIMEOUT` | `30s` | Go duration `> 0` | Max time to read the entire client request (headers + body). |
| `GATEWAY_WRITE_TIMEOUT` | `60s` | Go duration `> 0` and `> GATEWAY_REQUEST_TIMEOUT` | Max time before timing out writes of the response. |
| `GATEWAY_IDLE_TIMEOUT` | `120s` | Go duration `> 0` | Max idle keep-alive time between client requests. |
| `GATEWAY_REQUEST_TIMEOUT` | `30s` | Go duration `> 0` | End-to-end proxy request deadline per request. |
| `GATEWAY_UPSTREAM_DIAL_TIMEOUT` | `2s` | Go duration `> 0` | TCP connect timeout to upstream instances. |
| `GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT` | `5s` | Go duration `> 0` | TLS handshake timeout with upstream instances. |
| `GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT` | `10s` | Go duration `> 0` | Max wait for upstream response headers after writing request. |
| `GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT` | `90s` | Go duration `> 0` | Max time an idle upstream connection stays in the pool. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS` | `512` | Integer `> 0` | Total pooled idle upstream connections across all pools. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST` | `128` | Integer `> 0` | Pooled idle connections kept per upstream host (Go default is `2`). |
| `GATEWAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` | Minimum structured log level. |
| `GATEWAY_LOG_FORMAT` | `json` | `json`, `text` | Structured log output format (`log/slog`). |

## Project Layout (Module 04)

```text
.
├── cmd/
│   ├── gateway/         Thin CLI entrypoint, OS signal/SIGHUP wiring, smoke & startup tests
│   └── mockbackend/     Controllable HTTP backend (/echo, /status, /slow, /stream, /healthz, POST /admin/health)
├── configs/
│   └── gateway.example.json
├── internal/
│   ├── app/             Composition root, snapshot reload, checker lifecycle
│   ├── config/          Env config + strict JSON routes loader and Validator
│   ├── logging/         Structured slog logger factory
│   ├── middleware/      Recover, RequestID, and AccessLog middleware
│   ├── proxy/           ReverseProxy (Rewrite from selected instance), shared Transport, 502/503/504 JSON
│   ├── router/          Path cleaning, deterministic matcher, atomic.Pointer[Snapshot], context
│   ├── server/          http.Server, /healthz mux, graceful shutdown
│   └── upstream/        Instance health state, lock-free round-robin Balancer, active Checker
├── docs/PROGRESS.md     Module-by-module implementation tracker
├── ARCHITECTURE.md      System architecture and design rationale
├── DEVELOPMENT.md       Contributor workflow & coding standards
└── Makefile             Build, test, race, vet, fmt, run, run-backend, tidy targets
```
