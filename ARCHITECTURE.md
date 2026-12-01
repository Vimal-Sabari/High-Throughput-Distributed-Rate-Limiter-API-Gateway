# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 04**. Lock-free round-robin load balancing, active hysteresis-based health checking, dynamic routing, atomic snapshot hot reload, base middleware, and the reverse proxy core are implemented; circuit breakers, retries, passive failure detection, rate limiting, Redis, load shedding, and metrics remain **planned**.

## Implemented Request Lifecycle (Module 04)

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
  ├─ GET/HEAD /healthz ──► 200 {"status":"ok"} (local; never shadowed by "/" route)
  └─ everything else   ──► [Router Layer]
                              │  loads atomic.Pointer[Snapshot] once per request
                              │  normalizes host & path (path.Clean)
                              ├─ no match ──► 404 {"error":"no_route","request_id":"..."}
                              └─ matched  ──► stores router.Match in context, sets cleaned path
                                                │
                                                ▼
                                            [Proxy Layer]
                                              │  Balancer.Pick() (lock-free atomic round-robin over healthy instances)
                                              ├─ none healthy ──► 503 {"error":"no_healthy_upstream","request_id":"..."} + Retry-After: 1
                                              └─ selected     ──► stores Instance in context, context.WithTimeout(RequestTimeout)
                                                                  Rewrite reads Instance -> SetURL(inst.URL), SetXForwarded
                                                                  ErrorHandler: DeadlineExceeded->504, Canceled->debug, other->502
```

## Key Design Decisions (Modules 02–04)

### 1. Lock-Free Round-Robin Balancer & `503` Behavior
- Each `upstream.Pool` owns a `Balancer` with a single `atomic.Uint64` counter (`Pick()`).
- Starting at `(counter.Add(1) - 1) % n`, `Pick()` scans at most `n` instances and returns the first `Instance` whose `atomic.Bool` health flag is `true`. It performs **zero heap allocations** and takes **no mutex** on the request path.
- If no instance is healthy, the proxy handler returns `503 Service Unavailable` (`{"error":"no_healthy_upstream","request_id":"..."}`) with `Retry-After: 1`.
- **No panic mode:** We deliberately do *not* fall back to routing traffic to unhealthy instances when all instances fail health checks ("panic mode" / fail-open routing is an alternative used in some meshes to survive false-positive health-check outages, at the risk of hammering an already-overloaded backend).

### 2. Active Health Checks, Hysteresis, & Worst-Case Detection Time
- **Goroutine model:** When a `Snapshot` starts, `upstream.Checker` spawns one goroutine per instance for every pool with `health_check.enabled == true` (bounded by configured instances, stopped cleanly via context cancellation + `sync.WaitGroup` + `CloseIdleConnections()`). Small random startup jitter prevents thundering-herd synchronized probes across instances.
- **Probe semantics:** Each probe sends an HTTP `GET` to `<instanceURL><health_check.path>` using a dedicated `http.Client` with `Timeout`, redirects disabled (`http.ErrUseLastResponse`), and a bounded 4 KiB body drain (`io.CopyN`) before closing so TCP connections are reused. Only `2xx` status codes count as success; redirects, `4xx`, `5xx`, network errors, and timeouts count as failure.
- **Lock-free state tracking:** Consecutive failure and success counters live as local variables inside each instance's single checker goroutine. Only the resulting boolean health state is published via `Instance.healthy` (`atomic.Bool`).
- **Hysteresis rationale:** Requiring `unhealthy_threshold` (default `3`) consecutive failures before removing an instance avoids flapping on single transient packet/GC blips, while requiring `healthy_threshold` (default `2`) consecutive successes before re-admitting an instance prevents routing traffic to a flapping process that passes only one startup check.
- **Worst-case detection time formula:**
  $$\text{Worst-case removal time} = \text{interval} \times \text{unhealthy\_threshold} + \text{timeout}$$
  For the defaults (`interval = 5s`, `unhealthy_threshold = 3`, `timeout = 2s`), an instance that dies immediately after a passing probe takes at most `5s * 3 + 2s = 17s` to be removed from rotation.
- **Optimistic startup:** Instances start `healthy = true` and fire their first probe immediately after startup jitter. *Trade-off:* avoids returning `503` for the entire pool during gateway startup warmup, at the cost of a brief window where a dead instance may receive traffic before failing `unhealthy_threshold` probes.

### 3. Snapshot Reload & Health Carryover
- During `App.Reload(ctx)`, the new `Snapshot` carries over `Instance.IsHealthy()` state for any `(pool name, canonical instance URL)` present in the previous `Snapshot` (whenever health checks remain enabled for that pool). This prevents `SIGHUP` reloads from resetting known-dead backends back to optimistic-healthy.
- Lifecycle order on reload: validate -> build & carry over health -> start new checkers -> atomic `Router.Swap` -> stop old checkers. If validation fails, nothing starts or stops.

### 4. Routing, Path Cleaning, & Proxy Core
- Host-specific routes beat host-less routes; within a tier, longest `path_prefix` on a segment boundary wins.
- `path.Clean` normalizes the inbound path before matching and forwards the cleaned path upstream.
- `http.Server.WriteTimeout` (`60s`) > `RequestTimeout` (`30s`), `MaxIdleConnsPerHost = 128`, and `ReverseProxy.Rewrite` drops inbound `X-Forwarded-*` headers before `SetXForwarded()`.

## Known Limitations (Module 04)
- **Active checks only:** There is no passive health detection from live request `5xx`/timeouts yet (planned for Module 12). Until active checks trip `unhealthy_threshold`, live requests may still hit a recently crashed backend.
- **Unweighted round-robin only:** No weighted or least-connections balancing.
- **No retries or circuit breaking:** Failed requests to a dying instance before removal immediately return `502`/`504`.
- **No per-route proxy overrides & `SIGHUP`-only reload (no-op on Windows).**
- **Timeout after headers sent:** Truncates body (`http.ErrAbortHandler`) rather than returning `504`.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/config` | **Implemented (Modules 01–04)** | Env loading, strict JSON routes/health-check decoding, and pure `Validate(RoutesConfig)`. |
| `internal/logging` | **Implemented (Module 01)** | Constructs `slog.Logger` (`json` or `text`) without mutating global logger state. |
| `internal/upstream` | **Implemented (Modules 03–04)** | Instance health state, lock-free round-robin `Balancer`, bounded hysteresis `Checker`, URL validation. |
| `internal/router` | **Implemented (Modules 03–04)** | Path cleaning, deterministic matcher, `atomic.Pointer[Snapshot]`, health-state carryover. |
| `internal/middleware` | **Implemented (Module 02)** | `Recover`, `RequestID`, and `AccessLog` (with `http.Flusher` + `Unwrap()`). |
| `internal/proxy` | **Implemented (Modules 02–04)** | Per-request balancing, `503` on empty healthy set, `Rewrite` from selected instance, shared Transport. |
| `internal/server` | **Implemented (Modules 02–03)** | `http.Server` timeouts, non-shadowable local `/healthz`, bounded graceful shutdown. |
| `internal/app` | **Implemented (Modules 01–04)** | Composition root, startup validation, `Reload(ctx)`, checker lifecycle cleanup. |
| `cmd/gateway` | **Implemented (Modules 01–03)** | Thin entrypoint wiring config, OS signals, and build-tagged `SIGHUP` reload listener. |
| `cmd/mockbackend` | **Implemented (Modules 02–04)** | Controllable upstream (`/echo`, `/status`, `/slow`, `/stream`, `/healthz`, `POST /admin/health`). |
| Load Shedder (`internal/overload`) | **Planned** | Bounded in-flight request admission with `503` shedding. |
| Rate Limiters (`internal/ratelimit/...`) | **Planned** | Local + Redis/Lua token bucket & sliding window + fallback policies. |
| Circuit Breaker & Retry Budgets (`internal/breaker`) | **Planned** | Per-instance passive failure isolation, retries, and recovery probing. |
| Metrics & Observability (`internal/metrics`, Prometheus, Grafana) | **Planned** | Prometheus exposition, dashboards, `pprof`, and k6 load/chaos testing. |
