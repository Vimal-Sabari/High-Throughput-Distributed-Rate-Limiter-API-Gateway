# High-Throughput Distributed Rate Limiter & API Gateway

A Go-based distributed API gateway and rate limiter designed to enforce consistent per-client traffic policies across multiple gateway replicas backed by Redis, with explicit failure-handling semantics, circuit breaking, load shedding, and observability.

> **Current status (Module 03):** Dynamic JSON-driven routing and upstream pool management with deterministic matching, `path.Clean` path normalization, `atomic.Pointer` route snapshots, and `SIGHUP` hot reload (on POSIX systems). Pools always route to their **first** configured instance; load balancing, active health checks, rate limiting, Redis, circuit breakers, and metrics remain planned.

## Prerequisites

- Go 1.25+ (minimum directive 1.22; standard library only in Modules 01–03)
- `make` (optional, for convenience targets)

## Quick Start

### Build

```sh
make build
# builds bin/gateway and bin/mockbackend
```

### Run Two Mock Backends + Gateway

Start two mock backends in separate terminals:

```sh
go run ./cmd/mockbackend -addr :9001
go run ./cmd/mockbackend -addr :9002
```

Start the gateway using the example routes file [configs/gateway.example.json](configs/gateway.example.json):

```sh
GATEWAY_ROUTES_FILE=configs/gateway.example.json go run ./cmd/gateway
```

Test routing:

```sh
curl -i http://localhost:8080/healthz
curl -i http://localhost:8080/users/echo
curl -i http://localhost:8080/orders/echo
curl -i http://localhost:8080/unknown   # 404 {"error":"no_route","request_id":"..."}
```

On POSIX systems, edit the routes file and send `SIGHUP` to reload routes atomically without dropping connections:

```sh
kill -HUP <gateway-pid>
```

*(Note: Windows does not support `SIGHUP`; reload is a documented no-op on Windows.)*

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
        { "url": "http://localhost:9003" }
      ]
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

- **Pools**: Unique non-empty `name`, at least 1 instance, no duplicate instance URLs within a pool. Each instance `url` must be an absolute `http`/`https` URL with a host and no userinfo, path, query, or fragment.
- **Routes**: Unique non-empty `id`, `path_prefix` starting with `/` without `..`, `//`, `?`, or `#`, optional lowercase-normalized `host` (no scheme or port), existing `pool`, and no duplicate `(host, path_prefix)` pairs.

## Environment Configuration

All settings are configured via environment variables with the `GATEWAY_` prefix. Invalid values are validated eagerly at startup and all errors are aggregated via `errors.Join`.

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

## Project Layout (Module 03)

```text
.
├── cmd/
│   ├── gateway/         Thin CLI entrypoint, OS signal/SIGHUP wiring, smoke & startup tests
│   └── mockbackend/     Controllable HTTP backend (/echo, /status, /slow, /stream, /healthz)
├── configs/
│   └── gateway.example.json
├── internal/
│   ├── app/             Composition root, snapshot reload, and lifecycle
│   ├── config/          Env config + strict JSON routes loader and Validator
│   ├── logging/         Structured slog logger factory
│   ├── middleware/      Recover, RequestID, and AccessLog middleware
│   ├── proxy/           ReverseProxy (per-request Rewrite), shared Transport, JSON error handler
│   ├── router/          Path cleaning, deterministic matcher, atomic.Pointer[Snapshot], context
│   ├── server/          http.Server, /healthz mux, graceful shutdown
│   └── upstream/        Pool, Instance, and instance URL validation (first-instance selection)
├── docs/PROGRESS.md     Module-by-module implementation tracker
├── ARCHITECTURE.md      System architecture and design rationale
├── DEVELOPMENT.md       Contributor workflow & coding standards
└── Makefile             Build, test, race, vet, fmt, run, run-backend, tidy targets
```
