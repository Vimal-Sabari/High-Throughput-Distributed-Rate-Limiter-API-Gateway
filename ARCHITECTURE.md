# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 09**. Atomic Redis + Lua limiters (`TokenBucketLimiter`, `SlidingWindowLimiter`) are implemented as a library in `internal/ratelimit/redisstore`, while HTTP request-path traffic still uses the local Modules 05–06 limiters until Module 10 wiring; failure policies, circuit breakers, load shedding, and metrics remain **planned**.

## Implemented Request Lifecycle (Module 07)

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
  └─ everything else   ──► [Router]
                              │  loads atomic.Pointer[Snapshot] once per request
                              │  normalizes host & path (path.Clean)
                              ├─ no match ──► 404 {"error":"no_route","request_id":"..."}
                              └─ matched  ──► attaches Match + Registry to ctx, cleans path
                                                │
                                                ▼
                                            [RateLimit]
                                              │  X-API-Key -> SHA-256 map lookup (401 if invalid, no IP fallback)
                                              │  else clientip.Extract -> route default policy (skip if none)
                                              │  ClientID.Hash() (128-bit truncated SHA-256)
                                              ├─ error -> 503 {"error":"rate_limiter_unavailable"} (placeholder)
                                              ├─ denied -> 429 + RateLimit-* + Retry-After + Cache-Control: no-store
                                              └─ allowed -> sets RateLimit-* headers
                                                              │
                                                              ▼
                                                          [Balancer / Proxy]
                                                            │  Balancer.Pick() -> healthy instance (503 if none)
                                                            └─ ReverseProxy.Rewrite -> upstream backend
```

## Key Design Decisions (Module 07)

### 1. Client IP Extraction & `X-Forwarded-For` Spoofing Protection (`internal/clientip`)
- Untrusted clients can prepend arbitrary fake IPs on the left of `X-Forwarded-For`. Trusted proxies only append the immediate peer IP on the right.
- When `GATEWAY_TRUSTED_PROXIES` is empty (default) or `r.RemoteAddr` is outside all configured CIDRs, `X-Forwarded-For` is **ignored completely** and `r.RemoteAddr`'s IP is used.
- When `r.RemoteAddr` is inside a trusted CIDR, `X-Forwarded-For` is scanned **right to left**, selecting the first valid IP outside trusted CIDRs. Unparseable tokens, missing headers, or all-trusted chains fall back safely to `r.RemoteAddr` rather than trusting earlier leftmost entries. IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are unmapped to IPv4.

### 2. API Key Hashing & Limiter Key Privacy (`internal/ratelimit/policy`)
- Config files store `sha256(key)` (never raw keys). At runtime, inbound `X-API-Key` values (`1..256` bytes) are hashed with SHA-256 and looked up in a `map[[32]byte]APIKeyEntry`.
- **Why hash-keyed map lookup instead of `subtle.ConstantTimeCompare`:** Raw secrets are never stored or compared directly; hashing maps inputs to uniform 256-bit digests before map probing, revealing no raw key prefix information.
- Limiter state keys use `ClientID.Hash()`: 128-bit truncated hex SHA-256 of `"key:<label>"` or `"ip:<ip>"`. Raw API keys and full key hashes are never written into limiter keys, error responses, or logs (only the human-readable `label` is logged).

### 3. Policy Registry & Reload Semantics
- Each `Snapshot` owns an immutable `policy.Registry` mapping policy IDs to either `tokenbucket.Limiter` or `slidingwindow.Limiter`.
- During `App.Reload`, policies whose comparable `Policy` struct is **unchanged** reuse the existing `Limiter` instance so active client counters survive reloads without interruption. Changed policies allocate a fresh `Limiter` (resetting counters), and unused old limiters have their janitors stopped via `CloseUnused` *after* the atomic swap.

### 4. IETF `RateLimit-*` Headers & Temporary Error Handling
- Emits IETF draft-style `RateLimit-Limit`, `RateLimit-Remaining`, and `RateLimit-Reset` headers (and `Retry-After` + `Cache-Control: no-store` on `429`) instead of legacy `X-RateLimit-*` headers.
- Limiter errors (such as `ErrTooManyKeys`) currently fail closed with `503 {"error":"rate_limiter_unavailable"}`; configurable failure policies (`fail_open`, `fail_closed`, `bounded_local`, `lease`) are implemented in Module 11.

## Known Limitations (Module 09)
- **Redis limiters not on the request path yet:** `TokenBucketLimiter` and `SlidingWindowLimiter` are implemented and verified as library components, while HTTP request handling still uses local per-replica limiters until Module 10 wiring.
- **Fixed cost (`1` per request):** No per-endpoint or weighted token costs yet.
- **Redis failover & persistence caveats:** Async replication can lose the most recent allowed decisions on primary crash, and promoted replica clocks may differ slightly (`ts > now` clamps safely); no strict global accuracy is claimed across failover.
- **Sliding window memory is $O(\text{limit})$ per active key:** Bounded by `SlidingWindowConfig.MaxLimit` (default `100,000`).
- **Placeholder limiter error handling:** Request-path limiter errors always return `503` fail-closed (Module 11 adds `fail_open`, `fail_closed`, `bounded_local`, and leasing).
- **State resets on policy change:** Modifying a policy's parameters creates a new local limiter and discards prior counters for that policy.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/clientip` | **Implemented (Module 07)** | Trusted-proxy CIDR parsing and right-to-left `X-Forwarded-For` extraction. |
| `internal/ratelimit/policy` | **Implemented (Module 07)** | Policy parsing, API-key SHA-256 lookup, `ClientID.Hash()`, reload-reusable `Registry`. |
| `internal/middleware/ratelimit.go` | **Implemented (Module 07)** | Rate-limit enforcement between `Router` and `Proxy`, `401`/`429`/`503`, `RateLimit-*` headers. |
| `cmd/hashkey` | **Implemented (Module 07)** | Reads API key from stdin and prints 64-char SHA-256 hex digest. |
| `internal/config`, `router`, `app` | **Implemented (Modules 01–08)** | Policy/API-key schema, snapshot registry integration, Redis startup ping/close. |
| `internal/ratelimit/{tokenbucket,slidingwindow}` | **Implemented (Modules 05–06)** | Sharded local token-bucket and sliding-window-log limiters. |
| `internal/upstream`, `proxy`, `server` | **Implemented (Modules 02–04)** | Round-robin balancing, active health checks, reverse proxy, graceful shutdown. |
| Redis Store (`internal/ratelimit/redisstore`, `internal/testutil/redistest`) | **Implemented (Modules 08–09)** | Bounded `go-redis/v9` pool, Cluster keys, lossless TTLs, error classification, atomic Lua `TokenBucketLimiter` & `SlidingWindowLimiter` (library only). |
| Gateway Redis Limiter Wiring (`policy`, `middleware`) | **Planned (Module 10)** | Route HTTP traffic through distributed Redis limiters. |
| Fallback Policies (`internal/ratelimit/fallback`) | **Planned (Module 11)** | Redis health detector, `fail_open`/`fail_closed`/`bounded_local`/leasing. |
| Circuit Breaker, Load Shedding, Metrics | **Planned (Modules 12–15)** | Passive failure isolation, bounded concurrency, Prometheus + Grafana. |
