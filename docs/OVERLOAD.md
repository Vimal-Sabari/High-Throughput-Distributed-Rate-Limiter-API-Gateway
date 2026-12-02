# Backpressure, Timeouts, and Load Shedding

This document describes the overload protection, concurrency limiting, request body/header bounds, and deadline hierarchy added in **Module 13**.

## 1. Three Bounding Layers & What Each Protects

| Layer | Control (`GATEWAY_*` / Schema) | Protects Against | Client-Visible Behavior Under Saturation |
| --- | --- | --- | --- |
| **L1: TCP Connections** | `GATEWAY_MAX_CONNECTIONS` (`overload.WrapListener`, default `10000`, `0` = unlimited) | File descriptor exhaustion, kernel socket buffers, and per-connection goroutine/TLS state growth. | Acquires a stdlib semaphore slot **before** `net.Listener.Accept()`. Excess SYNs remain in the kernel listen backlog; clients queue or hit TCP connect timeouts. `Close()` releases the slot once via `sync.Once`. Listener `Close()` immediately unblocks `Accept`. |
| **L2: Global In-Flight** | `GATEWAY_MAX_IN_FLIGHT` (default `5000`), `GATEWAY_QUEUE_SIZE` (`0`), `GATEWAY_QUEUE_TIMEOUT` (`100ms`) | Gateway CPU/heap exhaustion, Redis overload, and total downstream fan-out across all pools. | Rejects early **before** routing, Redis rate checks, or backend dials with `503 {"error":"overloaded"}` (or `503 {"error":"queue_timeout"}`) + `Retry-After: 1` + `Cache-Control: no-store`. |
| **L3: Per-Pool Bulkhead** | Pool `max_concurrent` (default `0` = none), `queue_size`, `queue_timeout` | One slow/failing backend pool monopolizing the global in-flight budget and starving unrelated healthy pools. | Runs **after** routing and rate limiting (so `404`/`429` never consume pool capacity). Excess requests receive `503 {"error":"pool_overloaded"}` (or `queue_timeout`) while other pools stay responsive. |

## 2. Pipeline Order & Rationale

```text
Recover -> RequestID -> AccessLog -> ServeMux:
  ├── GET/HEAD /healthz  ──► 200 {"status":"ok"} (NEVER shed; liveness probes work under total overload)
  └── everything else    ──► BodyLimit -> GlobalShed -> Router -> RateLimit -> PoolBulkhead -> Proxy
```

1. **`/healthz` outside shedding**: Container/orchestrator liveness probes continue receiving `200 OK` even when proxy traffic is 100% saturated, preventing false restarts that worsen capacity.
2. **`BodyLimit` first**: Rejects requests whose `Content-Length > GATEWAY_MAX_REQUEST_BODY_BYTES` immediately with `413 {"error":"request_too_large"}` without reading a byte or acquiring concurrency slots.
3. **`GlobalShed` before `Router` and `RateLimit`**: When the gateway itself is overloaded, shed requests exit immediately (~`0 allocs`, no Redis round-trips, no route matching).
4. **`PoolBulkhead` after `RateLimit`**: Requests rejected with `401` or `429` do not burn downstream pool slots; a sluggish Pool A isolates inside Pool A's bulkhead so fast Pool B remains unaffected.
5. **Strict resource cleanup**: Every permit (`overload.Permit`) is released via `defer` across normal returns, `4xx`/`5xx`, upstream failures, client disconnects, panics, and `http.ErrAbortHandler`. Retries and breaker permits do **not** re-acquire global or pool slots; one request holds at most one global permit and one pool permit for its entire duration.
6. **Reload carry-over**: During `App.Reload`, a pool's bulkhead is reused if `(max_concurrent, queue_size, queue_timeout)` are unchanged by value (`Equal()`). If changed, a fresh bulkhead is created while in-flight requests on the old snapshot continue finishing against their old limiter—meaning effective total concurrency on that pool can briefly approach `old_cap + new_cap` during drain.

## 3. Little's Law & Capacity Sizing

All default limits (`MAX_CONNECTIONS=10000`, `MAX_IN_FLIGHT=5000`, `QUEUE_SIZE=0`) are **initial values** to tune from measured Module 17 load-test latency distributions via Little's Law:

$$\text{in\_flight} \approx \lambda \times W$$

where $\lambda$ is sustained request throughput (req/s) and $W$ is average service time (seconds).

> **Worked Sizing Example (Arithmetic, Not a Measurement):**  
> Suppose an upstream pool serves $\lambda = 2000\text{ req/s}$ at mean response latency $W = 100\text{ ms} = 0.1\text{ s}$:
> - Expected average concurrency: $2000 \times 0.1 = 200\text{ in-flight}$ requests.
> - A per-pool `max_concurrent` slightly above steady-state need (e.g. `250`–`300`) absorbs healthy variation while bounding blast radius if latency suddenly climbs to `2s` (where $2000 \times 2 = 4000$ would otherwise exhaust all gateway/upstream workers).
> - Measure $p_{95}$/$p_{99}$ latency under baseline and overload in **Module 17** before tightening production caps.

## 4. Queue vs. Shed Trade-offs

- **Best-effort FIFO**: Queued callers wait on a mutex-ordered channel wakeup (`QUEUE_SIZE`, pool `queue_size`). Wakeup order is best-effort FIFO because Go's scheduler and select semantics do not provide strict hardware FIFO guarantees; strict FIFO is not required for backpressure protection.
- **Why queues trade overload for latency**: A short bounded queue smooths brief micro-bursts when slots free quickly. Under sustained overload where arrival rate exceeds service capacity ($\lambda > \mu$), **every** queued request simply absorbs an extra `queue_timeout` penalty before failing with `503 queue_timeout`—inflating tail latency for everyone instead of failing fast.
- **Zero default queue (`QUEUE_SIZE=0`)**: Immediate shedding keeps tail latency low and memory bounded.
- **Why unbounded queues are rejected by design**: Unbounded queues allocate unbounded goroutines/buffers under sustained overload until the gateway hits OOM or downstream clients disconnect past their own timeouts anyway.

## 5. Deadline Hierarchy & Error Mapping

```mermaid
flowchart TD
    TCP["TCP Conn Accepted (MaxConnections, IdleTimeout)"] --> Hdr["Read Headers (ReadHeaderTimeout, MaxHeaderBytes -> 431)"]
    Hdr --> BodyRead["Read Body (ReadTimeout, MaxRequestBodyBytes -> 413)"]
    BodyRead --> Total["Proxy Total Deadline: route.timeout else GATEWAY_REQUEST_TIMEOUT"]
    Total --> Att["Upstream Attempt Timer: pool.header_timeout else GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT"]
    Att -- "Headers arrive first" --> StopTimer["timer.Stop() -> Stream Body Until EOF"]
    Att -- "Attempt timer fires first" --> ErrAtt["ErrAttemptTimeout -> Breaker Failure -> Retry (if deadline allows) else 504"]
    Total -- "Total deadline fires first" --> Err504["context.DeadlineExceeded -> Breaker Failure -> 504 (truncates active stream)"]
    Client["Client Disconnects"] -.->|"ctx.Canceled"| Silent["Abort Upstream & Wait Queues -> Breaker Ignore -> Write Nothing"]
```

- **Per-attempt timer vs `context.WithTimeout`**: `AttemptTimeoutTransport` uses `context.WithCancelCause` + `time.AfterFunc` guarded by `atomic.Bool`, calling `timer.Stop()` the instant response headers arrive. The returned `resp.Body` cancels the attempt context only when `Body.Close()` runs, so **multi-second streamed downloads complete cleanly even with short `header_timeout` values**.
- **Streaming truncation limitation**: Once response headers have been flushed downstream (`200 OK`), hitting the overall **`route.timeout`** / **`GATEWAY_REQUEST_TIMEOUT`** cancels the upstream body context mid-stream, so the HTTP client receives a truncated stream / unexpected EOF rather than a retroactive `504` JSON body. Note also `route.timeout` is cross-checked to stay strictly less than `GATEWAY_WRITE_TIMEOUT` at startup and on every reload so `504` responses can always be written before the server closes the write socket.
- **Error mapping summary**:
  - Client exceeds `MAX_HEADER_BYTES` (+ Go `net/http` `4096`-byte slop): **`431 Request Header Fields Too Large`** (`net/http`).
  - Client exceeds `MAX_REQUEST_BODY_BYTES`: **`413 {"error":"request_too_large"}`** immediately on `Content-Length`, or mid-stream abort via `*http.MaxBytesError` (mapped to `OutcomeIgnore` so client 413s never trip breakers; retries use their own smaller `max_retry_body_bytes` cap).
  - Global/pool shed or queue expiry: **`503`** (`overloaded` / `pool_overloaded` / `queue_timeout`) with `Retry-After: 1` and `Cache-Control: no-store`.

## 6. Retry & Circuit Breaker Interaction

- Global and pool permits are held **outside** `Proxy.ServeHTTP`, so retries (`RetryTransport`) and breaker probes consume zero extra concurrency slots.
- When `AttemptTimeoutTransport` raises `ErrAttemptTimeout` and the route's total deadline still has more than `backoff` remaining, `BreakerTransport` records `OutcomeFailure` for that stalled instance and `RetryTransport` transparently retries on another healthy instance.
- If the global total deadline is exhausted (`req.Context().Err() == context.DeadlineExceeded`) or remaining deadline `<= backoffDelay`, no further retry is attempted and the client receives `504`.

## 7. Shed Response Semantics & `Retry-After`

Shed responses carry:
- Status **`503 Service Unavailable`**
- **`Retry-After: 1`** (advisory minimum 1-second backoff asking well-behaved callers/SDKs to pace retries rather than spin-looping immediately under overload)
- **`Cache-Control: no-store`** (prevents CDNs/proxies from caching transient load-shedding errors)
- JSON body `{"error":"overloaded" | "pool_overloaded" | "queue_timeout", "request_id":"<id>"}`

## 8. Explicit Non-Goals & Known Limitations

- **Why adaptive shedding (CoDel, AIMD, gradient) is not implemented**: Adaptive controllers dynamically shrink/expand concurrency caps from inferred queuing delay or min-RTT tracking, eliminating manual `max_in_flight` tuning across shifting backend latency, but introduce oscillation/tuning state before metrics and k6 baselines exist. Module 13 keeps static, deterministic caps; observability (Module 14) and load calibration (Module 17) come next.
- **Per-process caps**: $N$ independent gateway replicas each enforce their own `MAX_IN_FLIGHT` and `max_concurrent`, giving a cluster-wide ceiling of $N \times \text{cap}$.
- **TCP listener blocking vs immediate refuse**: `WrapListener` blocks `Accept()` once `MAX_CONNECTIONS` sockets are open rather than actively RST-closing new TCP handshakes, delegating overflow buffering to the OS kernel listen backlog.
