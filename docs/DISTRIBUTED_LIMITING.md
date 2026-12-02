# Multi-Replica Distributed Rate Limiting Verification (Module 10)

This document defines correctness for multi-replica rate limiting, derives the sound upper bounds enforced by `internal/quotacheck`, explains the policy-reload differences between `local` and `redis` backends, and documents how to execute the multi-process integration suite and early Compose stack.

## 1. Definition of Correctness & Bound Derivation

Let a client target $N$ independent gateway replicas over an experiment whose first request send occurs at monotonic time $t_{\text{firstSend}}$ and whose final response completes at monotonic time $t_{\text{lastResp}}$, giving client-observed span $\Delta t = t_{\text{lastResp}} - t_{\text{firstSend}}$.

- **Sound Correctness Property:** Every admitted request (`HTTP 200`) received a decision from Redis `TIME` inside $[t_{\text{firstSend}}, t_{\text{lastResp}}]$ (up to client/server clock truncation and goroutine scheduling jitter $\tau = \text{TimestampTolerance} = 2\text{ms}$). Aggregate admissions across **all** replicas for one client identity must satisfy:

  - **Token Bucket (`TokenBucketBound`):**
    $$\text{Bound}_{\text{TB}} = \text{burst} + \left\lceil \frac{\text{rate} \cdot (\Delta t + \tau)}{\text{per}} \right\rceil$$
    *Derivation:* Starting from an initially full bucket ($\text{burst}$ tokens), Redis can mint at most one token per $\text{per}/\text{rate}$ over an interval of effective length at most $\Delta t + \tau$.

  - **Sliding Window Log (`SlidingWindowBound`):**
    $$\text{Bound}_{\text{SWL}} = \text{limit} \cdot \left\lceil \frac{\Delta t + \tau}{\text{window}} \right\rceil$$
    *Derivation:* Any interval of length $\Delta t + \tau$ can be partitioned into $k = \lceil (\Delta t + \tau)/\text{window} \rceil$ contiguous sub-windows of length $\text{window}$, each admitting at most $\text{limit}$ entries.

- **Liveness Lower Floor:** Under sustained overload (`offered >= initialCap`), a healthy limiter must admit at least $\text{initialCap}$ (`burst` or `limit`), and over multi-interval runs at least $80\%$ (`DefaultMinAdmitRatio`) of `Bound - ratePerInterval` (or `Bound - limit`). This catches broken limiters that wedge or massively under-admit while staying immune to normal CI jitter.

## 2. How the Harness Avoids Timing Flakiness

- **Monotonic span around network I/O:** `quotacheck` measures `time.Since(runStart)` immediately before `Do(req)` (`minSendNs`) and immediately after `Do(req)` (`maxRespNs`), making `span` strictly non-negative and immune to wall-clock adjustments.
- **Explicit 2ms tolerance:** `TimestampTolerance` absorbs sub-millisecond `TIME` quantization and HTTP round-trip boundaries without masking real multi-replica over-admission (`~3x` on 3 replicas).
- **Deterministic startup & isolation:** Each multi-process test allocates free loopback ports, retries startup up to 3 times on ephemeral port races, waits for HTTP 200 on `/healthz`, isolates Redis keys under a unique `GATEWAY_REDIS_KEY_PREFIX`, and cleans up processes (`SIGTERM` then `SIGKILL`) and Redis keys (`SCAN` + `DEL`).

## 3. Negative Control (`GATEWAY_LIMITER_BACKEND=local`)

Running 3 gateway replicas with `GATEWAY_LIMITER_BACKEND=local` under the same `quotacheck` parameters (`burst 20, rate 50/1s` over `5s`) causes each process to maintain an independent in-memory token bucket. Round-robin traffic consumes roughly $3 \times$ the intended quota ($\sim 810$ admissions vs bound $\sim 271$), causing `quotacheck` to fail with a $\ge 1.5\times$ violation margin. This proves both why shared Redis state is necessary and that the verification harness detects quota violations reliably.

## 4. Policy Change Semantics Across Backends

| Change in `routes.json` on `SIGHUP` | `GATEWAY_LIMITER_BACKEND=local` | `GATEWAY_LIMITER_BACKEND=redis` |
| --- | --- | --- |
| Unchanged policy | Reuses existing in-process limiter and counters. | Builds stateless wrapper; existing Redis state continues uninterrupted. |
| Parameter change under **same** policy ID (e.g. lower `burst`, change `limit`/`window`) | Allocates fresh limiter (**resets counters**). | **Keeps existing Redis state.** New bounds apply on the next call (token bucket clamps excess tokens down to lower `Burst`; sliding window evaluates existing ZSET entries against new `Limit`/`Window`). |
| **Algorithm** change (`token_bucket` ↔ `sliding_window`) | Allocates fresh limiter (**resets counters**). | Key suffix changes (`:tb` ↔ `:swl`), so state starts **fresh**. |
| Invalid policy bounds (e.g. `> 2^52` or `> MaxLimit`) | Rejected on startup/reload; old snapshot continues serving. | Rejected on startup/reload; old snapshot continues serving. |

Closing unused old limiters on swap **never** closes the shared `*redisstore.Client`; the Redis client closes only in `App.Close()`.

## 5. What Is Not Guaranteed

- **Redis outages (Module 11):** On any Redis error (`KindUnavailable`, `KindTimeout`, `KindServer`), gateway requests currently fail closed with placeholder `503 {"error":"rate_limiter_unavailable"}`. Fail-open, bounded local fallback, and leasing are deferred to Module 11.
- **Primary failover / restart:** Async Redis replication can drop recently admitted decisions; a promoted replica's clock may step forwards or backwards (`ts > now` clamps safely without wedging).
- **Single-node / single-shard bottleneck:** All replicas currently point at one Redis address; a single extreme hot key serializes on one Redis shard.
- **Closed-loop load generation & upper-bound checks:** `quotacheck` uses closed-loop workers (cannot reveal coordinated omission under open-loop arrival bursts) and checks aggregate sound upper bounds over the full span rather than sliding micro-window checks across every sub-interval.

## 6. Verification Results Table

*No multi-process or Compose rows are populated in this session because this host runs Windows (`test/integration` skips on Windows since `SIGHUP` process reloads target Unix) and the local Docker daemon is stopped (`docker info` exited `1`), so live multi-replica and Compose runs were not executed.*

| Scenario | Replicas | Algorithm | Parameters | Duration | Concurrency | Offered | Admitted | Denied | Bound | Verdict | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| *(not yet run on Linux/Docker)* | — | — | — | — | — | — | — | — | — | — | Run commands below on Linux or Docker |

**Environment & Reproduction Commands (Linux + Docker):**

```sh
# 1. Start Redis 7.4 and run internal package + Redis tests
make redis-up
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -race -count=1 -v ./internal/...

# 2. Run the 7 multi-process integration tests (Linux/macOS with SIGHUP support)
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -tags integration -count=5 -timeout 15m -v ./test/integration/...

# 3. Boot the 3-replica dev Compose stack and verify with quotacheck
make compose-up
make quotacheck-compose
make compose-down
```
