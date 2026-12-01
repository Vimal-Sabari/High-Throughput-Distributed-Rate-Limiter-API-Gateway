# High-Throughput Distributed Rate Limiter & API Gateway

A Go-based distributed API gateway and rate limiter designed to enforce consistent per-client traffic policies across multiple gateway replicas backed by Redis, with explicit failure-handling semantics, circuit breaking, load shedding, and observability.

> **Current status (Module 02):** Single-upstream HTTP reverse proxy with explicit server/upstream timeouts, a tuned connection pool, recovery/request-ID/access-log middleware, local `/healthz`, graceful shutdown, and a controllable `mockbackend` for testing. Routing tables, multiple upstreams, rate limiting, Redis, circuit breakers, and metrics remain planned.

## Prerequisites

- Go 1.25+ (minimum directive 1.22; standard library only in Modules 01–02)
- `make` (optional, for convenience targets)

## Quick Start

### Build

```sh
make build
# builds bin/gateway and bin/mockbackend
```

### Run Mock Backend + Gateway

In terminal 1, start the mock backend on `:9000`:

```sh
go run ./cmd/mockbackend -addr :9000
# or: make run-backend
```

In terminal 2, start the gateway pointing at the mock backend:

```sh
GATEWAY_UPSTREAM_URL=http://localhost:9000 go run ./cmd/gateway
```

Test endpoints:

```sh
curl -i http://localhost:8080/healthz
curl -i http://localhost:8080/echo
curl -i "http://localhost:8080/status?code=503"
curl -i http://localhost:8080/stream
```

### Test & Verify

```sh
make test   # go test -count=1 ./...
make race   # go test -race -count=1 ./...
make vet    # go vet ./...
make fmt    # fails if any Go file needs gofmt
```

## Configuration

All settings are configured via environment variables with the `GATEWAY_` prefix. Invalid values are validated eagerly at startup and all errors are aggregated via `errors.Join`.

| Environment Variable | Default | Validation / Allowed Values | Description |
| --- | --- | --- | --- |
| `GATEWAY_UPSTREAM_URL` | *(required)* | Absolute `http` or `https` URL with host | Single upstream target URL. |
| `GATEWAY_LISTEN_ADDR` | `:8080` | `host:port` (numeric port `0`–`65535`) | HTTP server bind address. |
| `GATEWAY_SHUTDOWN_TIMEOUT` | `15s` | Go duration `> 0` | Graceful drain deadline before forcing `Close()`. |
| `GATEWAY_READ_HEADER_TIMEOUT` | `5s` | Go duration `> 0` | Max time to read client request headers. |
| `GATEWAY_READ_TIMEOUT` | `30s` | Go duration `> 0` | Max time to read the entire client request (headers + body). |
| `GATEWAY_WRITE_TIMEOUT` | `60s` | Go duration `> 0` and `> GATEWAY_REQUEST_TIMEOUT` | Max time before timing out writes of the response. |
| `GATEWAY_IDLE_TIMEOUT` | `120s` | Go duration `> 0` | Max idle keep-alive time between client requests. |
| `GATEWAY_REQUEST_TIMEOUT` | `30s` | Go duration `> 0` | End-to-end proxy request deadline per request. |
| `GATEWAY_UPSTREAM_DIAL_TIMEOUT` | `2s` | Go duration `> 0` | TCP connect timeout to the upstream. |
| `GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT` | `5s` | Go duration `> 0` | TLS handshake timeout with the upstream. |
| `GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT` | `10s` | Go duration `> 0` | Max wait for upstream response headers after writing request. |
| `GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT` | `90s` | Go duration `> 0` | Max time an idle upstream connection stays in the pool. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS` | `512` | Integer `> 0` | Total pooled idle upstream connections across hosts. |
| `GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST` | `128` | Integer `> 0` | Pooled idle connections kept per upstream host (Go default is `2`). |
| `GATEWAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` | Minimum structured log level. |
| `GATEWAY_LOG_FORMAT` | `json` | `json`, `text` | Structured log output format (`log/slog`). |

## Project Layout (Module 02)

```text
.
├── cmd/
│   ├── gateway/         Thin CLI entry point and signal smoke test
│   └── mockbackend/     Controllable HTTP backend (/echo, /status, /slow, /stream, /healthz)
├── internal/
│   ├── app/             Composition root & lifecycle
│   ├── config/          Environment config loading & multi-error validation
│   ├── logging/         Structured slog logger factory
│   ├── middleware/      Recover, RequestID, and AccessLog middleware
│   ├── proxy/           ReverseProxy (Rewrite), tuned Transport, JSON error handler
│   └── server/          http.Server, /healthz mux, graceful shutdown
├── docs/PROGRESS.md     Module-by-module implementation tracker
├── ARCHITECTURE.md      System architecture and design rationale
├── DEVELOPMENT.md       Contributor workflow & coding standards
└── Makefile             Build, test, race, vet, fmt, run, run-backend, tidy targets
```
