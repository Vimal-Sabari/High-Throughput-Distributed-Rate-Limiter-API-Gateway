# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 08**. Redis connectivity, collision-safe key construction, lossless TTL math, error classification, in-process rate-limit enforcement, dynamic routing, lock-free round-robin balancing, and active health checks are implemented; Lua-backed distributed rate limiting, failure policies, circuit breakers, load shedding, and metrics remain **planned**.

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

## Known Limitations (Module 07)
- **Local per-replica state only:** Counters live in process memory. Across `N` gateway replicas, clients hitting different replicas can consume roughly `N × limit` until distributed Redis + Lua limiting is added in Modules 08–10.
- **Placeholder limiter error handling:** Limiter errors always return `503` fail-closed (Module 11 makes this configurable).
- **State resets on policy change:** Modifying a policy's parameters creates a new limiter and discards prior counters for that policy.
- **Fixed cost (`1` per request):** No per-endpoint or weighted token costs yet.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/clientip` | **Implemented (Module 07)** | Trusted-proxy CIDR parsing and right-to-left `X-Forwarded-For` extraction. |
| `internal/ratelimit/policy` | **Implemented (Module 07)** | Policy parsing, API-key SHA-256 lookup, `ClientID.Hash()`, reload-reusable `Registry`. |
| `internal/middleware/ratelimit.go` | **Implemented (Module 07)** | Rate-limit enforcement between `Router` and `Proxy`, `401`/`429`/`503`, `RateLimit-*` headers. |
| `cmd/hashkey` | **Implemented (Module 07)** | Reads API key from stdin and prints 64-char SHA-256 hex digest. |
| `internal/config`, `router`, `app` | **Implemented (Modules 01–07)** | Policy/API-key schema, snapshot registry integration, `GATEWAY_TRUSTED_PROXIES`, `GATEWAY_LIMITER_MAX_KEYS`. |
| `internal/ratelimit/{tokenbucket,slidingwindow}` | **Implemented (Modules 05–06)** | Sharded local token-bucket and sliding-window-log limiters. |
| `internal/upstream`, `proxy`, `server` | **Implemented (Modules 02–04)** | Round-robin balancing, active health checks, reverse proxy, graceful shutdown. |
| Redis Client, Keys & TTLs (`internal/ratelimit/redisstore`, `internal/testutil/redistest`) | **Implemented (Module 08)** | Bounded `go-redis/v9` pool, Cluster hash-tagged keys, lossless TTLs, error classification, startup ping, integration harness. |
| Redis Lua Limiters (`internal/ratelimit/redisstore`) | **Planned (Modules 09–10)** | Atomic Lua token-bucket and sliding-window distributed `Limiter` implementations. |
| Fallback Policies (`internal/ratelimit/fallback`) | **Planned (Module 11)** | Redis health detector, `fail_open`/`fail_closed`/`bounded_local`/leasing. |
| Circuit Breaker, Load Shedding, Metrics | **Planned (Modules 12–15)** | Passive failure isolation, bounded concurrency, Prometheus + Grafana. |
