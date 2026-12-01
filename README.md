# High-Throughput Distributed Rate Limiter & API Gateway

A Go-based distributed API gateway and rate limiter designed to enforce consistent per-client traffic policies across multiple gateway replicas backed by Redis, with explicit failure-handling semantics, circuit breaking, load shedding, and observability.

> **Current status (Module 01):** Project skeleton implemented with validated environment-based configuration, structured logging, and OS-signal-driven application lifecycle. No HTTP server, proxy, routing, or rate-limiting components are active yet.

## Prerequisites

- Go 1.25+ (minimum directive 1.22; standard library only in Module 01)
- `make` (optional, for convenience targets)

## Quick Start

### Build

```sh
make build
# or: go build -o bin/gateway ./cmd/gateway
```

### Run

```sh
make run
# or: go run ./cmd/gateway
```

Press `Ctrl-C` (or send `SIGTERM` on POSIX systems) to trigger graceful shutdown.

### Test & Verify

```sh
make test   # go test -count=1 ./...
make race   # go test -race -count=1 ./...
make vet    # go vet ./...
make fmt    # fails if any Go file needs gofmt
```

## Configuration

All Module 01 settings are configured via environment variables with the `GATEWAY_` prefix. Invalid values are validated eagerly at startup and all configuration errors are reported together.

| Environment Variable | Default | Allowed Values / Format | Description |
| --- | --- | --- | --- |
| `GATEWAY_LISTEN_ADDR` | `:8080` | `host:port` (numeric port `0`–`65535`) | Address the HTTP server will bind to (validated now; server added in a later module). |
| `GATEWAY_SHUTDOWN_TIMEOUT` | `15s` | Go duration `> 0` (e.g., `5s`, `1m`) | Graceful shutdown deadline duration. |
| `GATEWAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` | Minimum structured log level. |
| `GATEWAY_LOG_FORMAT` | `json` | `json`, `text` | Structured log output format (`log/slog`). |

## Project Layout (Module 01)

```text
.
├── cmd/gateway/         Thin CLI entry point and smoke test
├── internal/
│   ├── app/             Application lifecycle wiring
│   ├── config/          Environment config loading & validation
│   └── logging/         Structured slog logger factory
├── docs/PROGRESS.md     Module-by-module implementation tracker
├── ARCHITECTURE.md      System architecture (Module 01 skeleton)
├── DEVELOPMENT.md       Contributor workflow & coding standards
└── Makefile             Build, test, race, vet, fmt, run, tidy targets
```
