# Architecture

This document tracks the architecture of the High-Throughput Distributed Rate Limiter & API Gateway. In **Module 01**, only the foundational application skeleton exists; all traffic-path components remain **planned**.

## System Overview (Target Request Flow)

```text
Client
  │
  ▼
[HTTP Server] (planned)
  │
  ▼
[Base Middleware: recover, request ID, access log] (planned)
  │
  ▼
[Load Shedder: bounded concurrency] (planned)
  │
  ▼
[Routing Engine: route -> upstream pool + policy] (planned)
  │
  ▼
[Rate-Limit Middleware + Redis Lua / Fallback Policy] (planned)
  │
  ▼
[Load Balancer + Per-Instance Circuit Breaker] (planned)
  │
  ▼
[Reverse Proxy -> Backend Instances] (planned)
```

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/config` | **Implemented (Module 01)** | Environment-based configuration loading via injected `getenv`, defaults, and multi-error validation. |
| `internal/logging` | **Implemented (Module 01)** | Constructs `slog.Logger` (`json` or `text`) without mutating global logger state. |
| `internal/app` | **Implemented (Module 01)** | Application lifecycle (`Run(ctx)`) driven by OS signal cancellation. |
| `cmd/gateway` | **Implemented (Module 01)** | Thin process entrypoint wiring config, logging, signals, and `app.Run`. |
| HTTP Server (`internal/server`) | **Planned** | Accept HTTP connections, enforce timeouts, and handle graceful drain. |
| Base Middleware (`internal/middleware`) | **Planned** | Panic recovery, request ID injection, structured access logging. |
| Load Shedder (`internal/overload`) | **Planned** | Bounded in-flight request admission with `503` shedding. |
| Routing Engine (`internal/router`) | **Planned** | Host/path matching and atomic hot-reloadable route table. |
| Policy & File Config | **Planned** | Hot-reloadable route, upstream, policy, and SHA-256 API key config. |
| Local Rate Limiters (`tokenbucket`, `slidingwindow`) | **Planned** | In-process token bucket and sliding window algorithms. |
| Redis Store & Lua Scripts (`internal/ratelimit/redisstore`) | **Planned** | Single-round-trip atomic `EVALSHA` execution using Redis `TIME`. |
| Redis Health Detector & Fallback (`internal/ratelimit/fallback`) | **Planned** | Failure-mode policies (`fail_open`, `fail_closed`, `bounded_local`, optional `lease`). |
| Upstream Pool, Health Checker & Load Balancer (`internal/upstream`) | **Planned** | Active health probing and healthy-instance selection. |
| Circuit Breaker & Retry Budgets (`internal/breaker`) | **Planned** | Per-instance failure isolation and recovery probing. |
| Reverse Proxy (`internal/proxy`) | **Planned** | `httputil.ReverseProxy` transport pooling, streaming, and `502`/`504` mapping. |
| Metrics & Observability (`internal/metrics`, Prometheus, Grafana) | **Planned** | Prometheus exposition, dashboards, `pprof`, and k6 load/chaos testing. |
