# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 03**. Dynamic JSON-based routing, upstream pool management, atomic snapshot hot reload, base middleware, and the reverse proxy core are implemented; load balancing, health checks, rate limiting, Redis, circuit breakers, load shedding, and metrics remain **planned**.

## Implemented Request Lifecycle (Module 03)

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
                              │  normalizes host (lowercase, strip port) & path (path.Clean)
                              ├─ no match ──► 404 {"error":"no_route","request_id":"..."}
                              └─ matched  ──► stores router.Match in context, sets cleaned path
                                                │
                                                ▼
                                            [Proxy Layer] (context.WithTimeout = RequestTimeout)
                                              │  Rewrite reads Match from context -> Pool.First()
                                              │  drops inbound X-Forwarded-*, SetURL(target), SetXForwarded
                                              │  shared Transport across all pools (MaxIdleConnsPerHost=128)
                                              └─ ErrorHandler: DeadlineExceeded->504, Canceled->debug, other->502
```

Notice that `[Router Layer]` and `[Proxy Layer]` are separate `http.Handler` layers connected via `router.FromContext(ctx)` so upcoming rate-limiting and load-shedding middleware can sit directly between route resolution and upstream forwarding.

## Key Design Decisions (Modules 02–03)

### 1. Deterministic Route Matching & Path Normalization
- **Host normalization:** Inbound `Host` headers are trimmed, stripped of any `:port` suffix, and lowercased before lookup.
- **Precedence:**
  1. Host-specific routes (`host != ""`) always beat host-less routes (`host == ""`).
  2. Within a tier, the **longest** matching `path_prefix` wins.
- **Segment-boundary matching:** Prefix `/api` matches `/api` and `/api/x`, but **not** `/apix`. Root `/` matches all paths.
- **Path cleaning (`path.Clean`)**: Inbound request paths are cleaned before matching (empty path becomes `/`), and the cleaned path is forwarded upstream. This prevents path-traversal mismatches between the path the gateway matches/polices and the path the backend interprets (e.g., `/public/../admin` routes as `/admin` and arrives upstream as `/admin`).
- **Gateway `/healthz` precedence:** `/healthz` is registered directly on `http.ServeMux` before `"/"`, so it can never be shadowed by a `"/"` catch-all route.
- **Data structure:** Routes are grouped in a per-host map plus a host-less slice, each sorted by `len(path_prefix)` descending. This gives an O(1) host lookup and a zero-allocation linear scan where the first match wins, keeping matching fast without the complexity of a radix trie.

### 2. Atomic Snapshot & Hot Reload (`SIGHUP`)
- A compiled routing table (`Pools` + `Matcher`) is an immutable `router.Snapshot` stored in `atomic.Pointer[router.Snapshot]`.
- Each request loads the snapshot pointer **once** at entry and holds its `Match` (and `Pool` pointer) in context; in-flight requests continue using their original snapshot even if a reload occurs mid-request.
- `App.Reload(ctx)` serializes concurrent reloads with a mutex, reads and decodes the JSON file strictly (`DisallowUnknownFields`, no trailing data), runs `config.Validate(RoutesConfig)` (aggregating all errors via `errors.Join`), builds the new snapshot, and swaps the pointer atomically. On **any** error, the previous snapshot remains active, the error is logged at `error` level, and traffic continues uninterrupted.

### 3. Upstream Pools ("First Instance Only" Temporary Behavior)
- `upstream.Pool` stores multiple validated `Instance` URLs (absolute `http`/`https`, host required, no userinfo/path/query/fragment, no duplicates per pool).
- In Module 03, `Pool.First()` always returns `Instances[0].URL`. Load balancing (round-robin) and active health checking will replace this in a later module.
- A single long-lived `*http.Transport` (with `MaxIdleConnsPerHost=128` instead of Go's default `2`) is shared across all pools.

### 4. Timeout Hierarchy, `Rewrite`, and Outbound `Host`
- `WriteTimeout` (`60s`) > `RequestTimeout` (`30s`) ensures `http.Server` stays open long enough to send a `504` JSON response when `RequestTimeout` expires.
- `ReverseProxy.Rewrite` drops client-supplied `X-Forwarded-*` and `Forwarded` headers before calling `pr.SetXForwarded()` (a deliberate secure default until trusted-proxy configuration is added).
- `pr.SetURL(target)` sets the outbound `Host` header to the target instance's host so virtual-hosted backends and TLS SNI match the selected upstream.

## Known Limitations (Module 03)
- **First instance only:** Pools may list multiple instances, but traffic always routes to the first instance; no load balancing or active health checking exists yet.
- **No per-route proxy overrides:** All routes share global `RequestTimeout` and transport pool settings.
- **Reload trigger:** Only `SIGHUP` on POSIX systems triggers hot reload; there is no file-watcher or admin API, and reload listening is a no-op on Windows.
- **No retries or circuit breaking:** Transient upstream failures immediately return `502`/`504`.
- **Timeout after headers sent:** If `RequestTimeout` expires after response headers were already flushed to the client, the response body is truncated (`http.ErrAbortHandler`) rather than returning `504`.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/config` | **Implemented (Modules 01–03)** | Env loading, strict JSON routes decoding (`DisallowUnknownFields`), and pure `Validate(RoutesConfig)`. |
| `internal/logging` | **Implemented (Module 01)** | Constructs `slog.Logger` (`json` or `text`) without mutating global logger state. |
| `internal/upstream` | **Implemented (Module 03)** | Pool and instance URL validation; temporary `First()` instance selection. |
| `internal/router` | **Implemented (Module 03)** | Path cleaning, host normalization, segment-boundary matcher, `atomic.Pointer[Snapshot]`, `FromContext`. |
| `internal/middleware` | **Implemented (Module 02)** | `Recover`, `RequestID`, and `AccessLog` (with `http.Flusher` + `Unwrap()`). |
| `internal/proxy` | **Implemented (Modules 02–03)** | Per-request `Rewrite` target selection from context, shared tuned transport, `502`/`504` JSON `ErrorHandler`. |
| `internal/server` | **Implemented (Modules 02–03)** | `http.Server` timeouts, non-shadowable local `/healthz`, bounded graceful shutdown. |
| `internal/app` | **Implemented (Modules 01–03)** | Composition root, startup route validation, mutex-serialized `Reload(ctx)`. |
| `cmd/gateway` | **Implemented (Modules 01–03)** | Thin entrypoint wiring config, OS signals, and build-tagged `SIGHUP` reload listener. |
| `cmd/mockbackend` | **Implemented (Module 02)** | Controllable upstream (`/echo`, `/status`, `/slow`, `/stream`, `/healthz`). |
| Upstream Health Checker & Balancer | **Planned** | Active health probing and healthy-instance load balancing across pool instances. |
| Load Shedder (`internal/overload`) | **Planned** | Bounded in-flight request admission with `503` shedding. |
| Rate Limiters (`internal/ratelimit/...`) | **Planned** | Local + Redis/Lua token bucket & sliding window + fallback policies. |
| Circuit Breaker & Retry Budgets (`internal/breaker`) | **Planned** | Per-instance failure isolation and recovery probing. |
| Metrics & Observability (`internal/metrics`, Prometheus, Grafana) | **Planned** | Prometheus exposition, dashboards, `pprof`, and k6 load/chaos testing. |
