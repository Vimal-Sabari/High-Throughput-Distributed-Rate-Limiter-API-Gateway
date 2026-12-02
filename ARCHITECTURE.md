# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 10**. Gateway replicas select between local in-process limiters (`GATEWAY_LIMITER_BACKEND=local`) and distributed Redis + Lua limiters (`GATEWAY_LIMITER_BACKEND=redis`) via `policy.BuildRegistryWithOptions`; failure policies (Module 11), circuit breakers, load shedding, and metrics remain **planned**.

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

## Known Limitations (Module 10)
- **Redis outage still yields `503` (placeholder):** Limiter errors always return `503 {"error":"rate_limiter_unavailable"}`; Module 11 adds configurable `fail_open`, `fail_closed`, bounded local fallback, and leasing.
- **Single-node Redis:** No Sentinel/Cluster discovery or multi-shard distribution yet; one hot key serializes on one Redis instance.
- **Closed-loop load generator & sound upper-bound checks:** `quotacheck` uses closed-loop workers (cannot detect coordinated omission) and verifies sound global upper bounds over the full span rather than every sliding micro-window (stricter sub-window detectors are deferred to Module 19).
- **Early dev Compose stack only:** `deployments/compose/docker-compose.yml` is a development/test topology without production hardening or a front-end load balancer (Module 18).
- **Fixed cost (`1` per request):** No per-endpoint or weighted token costs yet.
- **Redis failover & persistence caveats:** Async replication can lose the most recent allowed decisions on primary crash, and promoted replica clocks may differ slightly (`ts > now` clamps safely); no strict global accuracy is claimed across failover.
- **Sliding window memory is $O(\text{limit})$ per active key:** Bounded by `SlidingWindowConfig.MaxLimit` (default `100,000`).
- **Backend-specific reload state semantics:** `local` resets counters on parameter changes under the same policy ID, whereas `redis` preserves existing Redis keys unless the policy algorithm changes (`:tb` ↔ `:swl`).

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/clientip` | **Implemented (Module 07)** | Trusted-proxy CIDR parsing and right-to-left `X-Forwarded-For` extraction. |
| `internal/ratelimit/policy` | **Implemented (Modules 07, 10)** | Policy parsing, API-key lookup, `ClientID.Hash()`, `local` or `redis` backend registry, best-effort `Preload`. |
| `internal/middleware/ratelimit.go` | **Implemented (Module 07)** | Rate-limit enforcement between `Router` and `Proxy`, `401`/`429`/`503`, `RateLimit-*` headers. |
| `cmd/hashkey` | **Implemented (Module 07)** | Reads API key from stdin and prints 64-char SHA-256 hex digest. |
| `internal/quotacheck`, `cmd/quotacheck` | **Implemented (Module 10)** | Closed-loop multi-replica load generator and analytic upper-bound/liveness verifier. |
| `internal/config`, `router`, `app` | **Implemented (Modules 01–10)** | `GATEWAY_LIMITER_BACKEND`, `GATEWAY_INSTANCE_ID` logging, snapshot registry backend wiring, Redis lifecycle. |
| `internal/ratelimit/{tokenbucket,slidingwindow}` | **Implemented (Modules 05–06)** | Sharded local token-bucket and sliding-window-log limiters. |
| `internal/upstream`, `proxy`, `server` | **Implemented (Modules 02–04)** | Round-robin balancing, active health checks, reverse proxy, graceful shutdown. |
| Redis Store (`internal/ratelimit/redisstore`, `internal/testutil/redistest`) | **Implemented (Modules 08–09)** | Bounded `go-redis/v9` pool, Cluster keys, lossless TTLs, error classification, atomic Lua limiters. |
| Multi-Process Suite & Early Compose (`test/integration`, `deployments/compose/docker-compose.yml`) | **Implemented (Module 10)** | Multi-process quota/reload/crash tests and 3-replica dev Compose topology. |
| Fallback Policies (`internal/ratelimit/fallback`) | **Planned (Module 11)** | Redis health detector, `fail_open`/`fail_closed`/`bounded_local`/leasing. |
| Circuit Breaker, Load Shedding, Metrics | **Planned (Modules 12–15)** | Passive failure isolation, bounded concurrency, Prometheus + Grafana. |
