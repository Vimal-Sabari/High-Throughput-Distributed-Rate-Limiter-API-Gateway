# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 02**. The single-upstream HTTP reverse proxy, timeout hierarchy, connection pool, middleware chain, and graceful shutdown are implemented; routing, rate limiting, Redis, circuit breakers, load shedding, and metrics remain **planned**.

## Implemented Request Lifecycle (Module 02)

```text
Client
  │
  ▼
[HTTP Server]  (ReadHeaderTimeout, ReadTimeout, WriteTimeout, IdleTimeout)
  │
  ▼
[Recover]      (catches panics -> 500 JSON if unwritten; re-panics http.ErrAbortHandler)
  │
  ▼
[RequestID]    (validates [A-Za-z0-9._-]+ len<=128 or generates 16-byte hex; sets response/outbound/ctx)
  │
  ▼
[AccessLog]    (logs method, path without query, status, bytes, duration, request_id, remote_addr)
  │
  ▼
[ServeMux]
  ├─ GET/HEAD /healthz ──► 200 {"status":"ok"} (local)
  └─ everything else   ──► [Proxy] (context.WithTimeout = RequestTimeout)
                              │
                              ├─ Rewrite: drop inbound X-Forwarded-*, SetURL, SetXForwarded, Host=upstream
                              ├─ Shared Transport (Dial/TLS/ResponseHeader/Idle timeouts, MaxIdleConnsPerHost=128)
                              └─ ErrorHandler: DeadlineExceeded->504, Canceled->silent+debug, other->502
```

## Target Request Flow (Full Roadmap)

```text
Client
  │
  ▼
[HTTP Server] (implemented)
  │
  ▼
[Base Middleware: Recover -> RequestID -> AccessLog] (implemented)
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
[Reverse Proxy -> Backend Instances] (single-upstream core implemented; multi-upstream planned)
```

## Key Design Decisions (Module 02)

### 1. Timeout Hierarchy
Every network boundary has an explicit deadline so slow clients or stalled backends cannot exhaust file descriptors or goroutines:
1. **`ReadHeaderTimeout` (5s)** bounds slowloris header attacks before routing or proxying begins.
2. **`ReadTimeout` (30s)** bounds reading the full inbound request (headers + body).
3. **`DialTimeout` (2s)** and **`TLSHandshakeTimeout` (5s)** fail fast on unreachable or stalled upstream sockets.
4. **`ResponseHeaderTimeout` (10s)** bounds waiting for the upstream to start responding after receiving the request.
5. **`RequestTimeout` (30s)** wraps `r.Context()` via `context.WithTimeout` for the entire proxy attempt (including streaming response body).
6. **`WriteTimeout` (60s)** is enforced to be strictly greater than `RequestTimeout` (`WriteTimeout > RequestTimeout`) so that when `RequestTimeout` expires, `http.Server` has not yet closed the client socket and can still deliver the `504 Gateway Timeout` JSON response.
7. **`IdleTimeout` (120s)** and **`IdleConnTimeout` (90s)** reclaim idle keep-alive sockets on the client and upstream sides respectively.

### 2. Why `MaxIdleConnsPerHost` Is Raised (128 vs. Go Default 2)
Go's `http.DefaultTransport` sets `MaxIdleConnsPerHost` to `2` (`http.DefaultMaxIdleConnsPerHost`). Because an API gateway funnels many concurrent client requests toward a single upstream host, keeping only 2 idle connections causes constant TCP/TLS handshakes, higher tail latency, and ephemeral port exhaustion (`TIME_WAIT`). Cloning `http.DefaultTransport` and raising `MaxIdleConns` (`512`) and `MaxIdleConnsPerHost` (`128`) sustains connection reuse under concurrency.

### 3. Why `Rewrite` Over `Director`
`httputil.ReverseProxy.Rewrite` is preferred over the legacy `Director` hook:
- `Rewrite` receives `ProxyRequest` with separate `In` and `Out` requests and **does not** implicitly preserve client-supplied `X-Forwarded-*` headers unless `SetXForwarded` is called.
- Before calling `pr.SetXForwarded()`, the proxy explicitly deletes `X-Forwarded-For`, `X-Forwarded-Host`, `X-Forwarded-Proto`, and `Forwarded` from `pr.Out.Header`. This is a **deliberate secure default** so untrusted clients cannot spoof their IP or protocol; trusted-proxy allowlisting will be added in a later module.

### 4. Outbound `Host` Header Choice
`pr.SetURL(target)` sets `pr.Out.Host` to the upstream target's host (rather than preserving the client's `Host` header). This ensures TLS SNI and virtual-hosted upstreams work correctly out of the box without configuration. Preserving the original `Host` header per route can be added as an explicit route option in the routing module.

## Known Limitations (Module 02)
- **Single upstream only:** Only one `GATEWAY_UPSTREAM_URL` is supported; routing tables, multiple upstream pools, active health checking, and load balancing are not implemented yet.
- **No retries or circuit breaking:** Transient upstream failures immediately return `502`/`504`.
- **Timeout after headers are sent:** If `RequestTimeout` expires *after* the upstream has already sent response status/headers, the gateway cannot retroactively send a `504` status. Instead, `ReverseProxy` aborts the stream (`http.ErrAbortHandler`, which `Recover` re-panics unchanged) and truncates the client response body.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/config` | **Implemented (Module 01–02)** | Env loading (`getenv`), defaults, multi-error validation (`errors.Join`), cross-field timeout check. |
| `internal/logging` | **Implemented (Module 01)** | Constructs `slog.Logger` (`json` or `text`) without mutating global logger state. |
| `internal/middleware` | **Implemented (Module 02)** | `Recover`, `RequestID`, and `AccessLog` (with `http.Flusher` + `Unwrap()`). |
| `internal/proxy` | **Implemented (Module 02)** | Single-upstream `ReverseProxy` (`Rewrite`), shared tuned transport, `502`/`504` JSON `ErrorHandler`. |
| `internal/server` | **Implemented (Module 02)** | `http.Server` timeouts, local `GET /healthz`, bounded graceful shutdown + `CloseIdleConnections`. |
| `internal/app` | **Implemented (Module 01–02)** | Composition root wiring config, proxy, server, and lifecycle. |
| `cmd/gateway` | **Implemented (Module 01–02)** | Thin process entrypoint wiring config, logging, signals, and `app.Run`. |
| `cmd/mockbackend` | **Implemented (Module 02)** | Controllable upstream (`/echo`, `/status`, `/slow`, `/stream`, `/healthz`). |
| Load Shedder (`internal/overload`) | **Planned** | Bounded in-flight request admission with `503` shedding. |
| Routing Engine (`internal/router`) | **Planned** | Host/path matching and atomic hot-reloadable route table. |
| Policy & File Config | **Planned** | Hot-reloadable route, upstream, policy, and SHA-256 API key config. |
| Rate Limiters (`internal/ratelimit/...`) | **Planned** | Local + Redis/Lua token bucket & sliding window + fallback policies. |
| Upstream Pool, Health Checker & Balancer (`internal/upstream`) | **Planned** | Active health probing and healthy-instance selection. |
| Circuit Breaker & Retry Budgets (`internal/breaker`) | **Planned** | Per-instance failure isolation and recovery probing. |
| Metrics & Observability (`internal/metrics`, Prometheus, Grafana) | **Planned** | Prometheus exposition, dashboards, `pprof`, and k6 load/chaos testing. |
