# Architecture

This document describes the architecture of the High-Throughput Distributed Rate Limiter & API Gateway as of **Module 13**. Gateway replicas enforce TCP connection caps, body/header bounds, global & per-pool overload concurrency shedding, local or Redis distributed rate limiting with outage fallback modes (`fail_closed`, `fail_open`, `bounded_local`, `lease`), per-instance circuit breakers, budgeted retries, and route/header timeouts; Prometheus metrics and adaptive load calibration remain **planned**.

## Implemented Request Lifecycle (Module 13)

```mermaid
flowchart TD
    Client["Client TCP/HTTP"] --> ConnCap["ConnLimiter (MAX_CONNECTIONS) -> Serve(MaxHeaderBytes -> 431)"]
    ConnCap --> Recover["Recover -> RequestID -> AccessLog -> ServeMux"]
    Recover -- "GET/HEAD /healthz" --> Healthz["200 OK (Never Shed)"]
    Recover -- "All Other Paths" --> BodyLimit["BodyLimit (MaxRequestBodyBytes -> 413)"]
    BodyLimit --> GlobalShed["GlobalShed (MAX_IN_FLIGHT / QUEUE -> 503 overloaded/queue_timeout)"]
    GlobalShed --> Router["Router (atomic Snapshot Match -> 404 or Route.Timeout)"]
    Router --> RateLimit["RateLimit (local or Redis + Detector -> 401/429/503)"]
    RateLimit --> PoolBulkhead["PoolBulkhead (pool max_concurrent -> 503 pool_overloaded/queue_timeout)"]
    PoolBulkhead --> Balancer["Pool.PickWithExclude -> Active Health + Breaker.Allow (503 no_healthy_upstream/circuit_open)"]
    Balancer --> Transports["RetryTransport -> BreakerTransport -> AttemptTimeoutTransport (header_timeout) -> Transport -> Upstream"]
```

**Pipeline Ordering Rationale:**
- `/healthz` sits outside `BodyLimit` and `GlobalShed` so readiness/liveness probes keep answering `200 OK` under full saturation.
- `BodyLimit` and `GlobalShed` sit **before** `Router` and `RateLimit` so oversized or shed requests fail fast without matching routes, calling Redis, or dialing backends.
- `PoolBulkhead` sits **after** `RateLimit` so rejected `401`/`429` requests do not consume backend pool slots, while isolating slow pools from starving healthy pools.
- One request holds at most one global slot and one pool slot across all retries and breaker attempts; all slots release via `defer` even on cancel, panic, or `http.ErrAbortHandler`.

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

### 4. Redis Failure Detection & Fallback Flow (`internal/ratelimit/fallback`)
```mermaid
flowchart TD
    Req["Inbound Request (Policy Matched)"] --> Canceled{"ctx Canceled?"}
    Canceled -- "Yes" --> Abort["Return context.Canceled (write nothing, debug log)"]
    Canceled -- "No" --> LeaseMode{"failure_mode == lease?"}
    LeaseMode -- "Yes + Live Lease > 0" --> SpendLocal["Spend 1 Local Token (Source=lease)"]
    LeaseMode -- "No or Empty/Expired" --> Admit["Detector.Admit(now)"]
    Admit -- "Healthy (UseRedis) / Degraded (Probe CAS)" --> Primary["Call Redis Primary / LeaseAcquirer"]
    Primary -- "Success" --> Rec["Detector.Report(nil) -> Healthy; Return Decision"]
    Primary -- "Redis Failure / Timeout / Server" --> FailRep["Detector.Report(err) -> Check Threshold / Backoff"]
    Admit -- "Degraded (Skip)" --> Mode["Apply Configured Failure Mode"]
    FailRep --> Mode
    Mode -- "fail_open" --> AllowOpen["Admit (Source=fail_open, no headers)"]
    Mode -- "fail_closed / lease" --> Err503["ErrLimiterUnavailable -> 503 + Retry-After: 1"]
    Mode -- "bounded_local" --> LocalLim["Per-Replica Local Limiter (Source=local)"]
```

## Known Limitations (Module 11)
- **Single-node Redis:** No Sentinel/Cluster discovery or multi-shard distribution yet; one hot key serializes on one Redis instance.
- **Process-local health detector:** Each replica detects Redis health independently (`Detector`), so replicas may momentarily disagree during partial outages or startup.
- **No metrics exporter beyond `Detector.Stats()`:** In-memory atomic counters are ready for Module 14 Prometheus exposition.
- **No local-to-Redis counter reconciliation:** After `Degraded -> Healthy` recovery under `bounded_local`, local outage counts are not merged into Redis, causing up to one window of mixed accounting.
- **`fail_open` overshoot is unbounded by definition:** Intended only for endpoints prioritizing availability over strict quotas.
- **Static, per-process overload limits:** Concurrency limits (`MAX_IN_FLIGHT`, `MAX_CONNECTIONS`, pool `max_concurrent`) apply per gateway replica without adaptive latency feedback and await load-test calibration in Module 17.
- **Streaming truncation on total deadline:** While per-attempt `header_timeout` stops once response headers arrive, reaching `route.timeout` / `GATEWAY_REQUEST_TIMEOUT` during an active streamed body truncates the upstream stream mid-transfer.
- **64-instance per-pool cap:** `Balancer.PickWithExclude` uses a `uint64` exclusion mask, bounding configured instances per pool to 64.
- **Approximate breaker & budget windows:** Both `breaker` and `RetryBudget` use 10-slot rolling windows (`window/10` and `1s` granularity) rather than exact event rings, and HTTP `500` responses are not treated as breaker failures by default unless added to `failure_statuses`.
- **Closed-loop load generator & early dev Compose stack:** `quotacheck` uses closed-loop workers and [docker-compose.yml](file:///d:/PROJECTS/High-Throughput%20Distributed%20Rate%20Limiter%20&%20API%20Gateway/deployments/compose/docker-compose.yml) awaits Module 18 production hardening.

## Component Inventory

| Component | Status | Responsibility |
| --- | --- | --- |
| `internal/overload` | **Implemented (Module 13)** | Zero-alloc concurrency `Limiter`, bounded best-effort FIFO wait queue, `ConnLimiter` listener wrapper, `Stats()`. |
| `internal/middleware/{bodylimit,shed}.go` | **Implemented (Module 13)** | Request body limit (`413`), global shedding (`overloaded`), per-pool bulkheads (`pool_overloaded`), `defer` slot cleanup. |
| `internal/proxy/attempt_timeout.go` | **Implemented (Module 13)** | Per-attempt `time.AfterFunc` response header timeout stopped on headers, plus distinct cancel/timeout classification. |
| `internal/clientip` | **Implemented (Module 07)** | Trusted-proxy CIDR parsing and right-to-left `X-Forwarded-For` extraction. |
| `internal/ratelimit/policy` | **Implemented (Modules 07, 10–11)** | Policy parsing, API-key lookup, `ClientID.Hash()`, `local` or `redis`+`Guard` registry, local fallback preservation, best-effort `Preload`. |
| `internal/middleware/ratelimit.go` | **Implemented (Modules 07, 11)** | `RateLimit-*` source rules, `401`/`429`/`503` (`Retry-After: 1`), zero-write `context.Canceled`. |
| `cmd/hashkey` | **Implemented (Module 07)** | Reads API key from stdin and prints 64-char SHA-256 hex digest. |
| `internal/quotacheck`, `cmd/quotacheck` | **Implemented (Modules 10–11)** | Closed-loop multi-replica load generator, global & fallback/lease upper bounds, `StatusCounts`. |
| `internal/config`, `router`, `app` | **Implemented (Modules 01–13)** | Env/route validation (`WRITE_TIMEOUT` & ceiling cross-checks), breaker/bulkhead carry-over on reload, pipeline wiring. |
| `internal/ratelimit/{tokenbucket,slidingwindow}` | **Implemented (Modules 05–06)** | Sharded local token-bucket and sliding-window-log limiters (also reused by `bounded_local`). |
| `internal/breaker` | **Implemented (Module 12)** | Lock-free Closed/Open/HalfOpen circuit breaker, 10-bucket atomic ratio window, epoch-guarded `Permit`. |
| `internal/upstream`, `proxy`, `server` | **Implemented (Modules 02–04, 12–13)** | Active health checks, `ConnLimiter` + `MaxHeaderBytes`, retry/breaker/attempt transports, graceful shutdown. |
| Redis Store (`internal/ratelimit/redisstore`, `internal/testutil/redistest`) | **Implemented (Modules 08–11)** | Bounded `go-redis/v9` pool, Cluster keys, lossless TTLs, errors, Lua limiters + `LeaseAcquirer`. |
| Fallback & Leasing (`internal/ratelimit/fallback`) | **Implemented (Module 11)** | Lock-free `Detector`, `Guard`, local fallback sizing, bounded Stage B `LeaseLimiter`. |
| Fault Injection & Integration Suite (`faultproxy`, `test/integration`) | **Implemented (Modules 10–13)** | TCP `Blackhole`/`Refuse`/`Latency` proxy and multi-process / backpressure integration suites. |
| Metrics, Dashboards, Benchmarks | **Planned (Modules 14–20)** | Prometheus exposition, Grafana dashboards, k6/pprof tuning, production Compose hardening. |
