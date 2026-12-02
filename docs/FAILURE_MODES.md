# Redis Failure Handling & Local Fallback Modes (Module 11)

This document describes the process-local Redis health detector, per-policy failure handling (`fail_closed`, `fail_open`, `bounded_local`, and Stage B `lease`), conservative local sizing bounds, HTTP header semantics, and operational guarantees.

## 1. Failure Mode Overview

| Mode | Availability During Redis Outage | Quota / Overshoot Bound | Best Suited For |
| --- | --- | --- | --- |
| `fail_closed` *(default)* | Rejects traffic with `503` + `Retry-After: 1` | **0 admissions** while degraded | Strict abuse-sensitive/billing/login endpoints where overshoot is unacceptable. |
| `fail_open` | Admits all traffic (`200`) | **Unbounded** overshoot | Low-risk read paths where availability strictly outweighs rate enforcement. |
| `bounded_local` | Enforces per-replica scaled local quota (`200`/`429`) | $\le \text{alive} \times \text{LocalBound}$ (designed $\le P\%$ of global quota when $\text{alive} \le E$) | Core API endpoints wanting degraded protection without total outage. |
| `lease` *(token bucket only)* | Spends cached chunk until exhausted or `LEASE_TTL` expires, then `503` | $\le \text{TokenBucketBound} + \text{alive} \times \text{chunk}$ | High-throughput endpoints wanting fewer Redis RTTs while keeping strict hard caps during outages. |

*Default tuning parameters (`REDIS_FAILURE_THRESHOLD=5`, `REDIS_PROBE_INTERVAL=1s`, `REDIS_PROBE_MAX_INTERVAL=10s`, `FALLBACK_SAFETY_PERCENT=80`, `LEASE_TTL=2s`) are initial values intended for load tuning in Module 17.*

## 2. Health Detector & Latency Outage Prevention

Each gateway process runs one `fallback.Detector` per Redis client:

- **States:** `Healthy` (zero-allocation atomic load, no mutex) and `Degraded`.
- **Tripping (`Healthy -> Degraded`):** Consecutive Redis failures (`Timeout`, `Unavailable`, `Server` errors such as `LOADING`/`READONLY`/`OOM`, and `ErrUnexpectedReply`) increment `consecFailures`. Any success resets it to `0`. Reaching `GATEWAY_REDIS_FAILURE_THRESHOLD` transitions to `Degraded`, logs one `WARN` line (`instance`, `consecutive_failures`, `error_kind`), and schedules `nextProbeAt = now + REDIS_PROBE_INTERVAL`.
- **Single-flight probe:** While `Degraded`, `Admit(now)` returns `Skip` without touching Redis until `now >= nextProbeAt`, at which point **at most one caller** wins an atomic CAS to `math.MaxInt64` and receives `Probe`. All concurrent callers receive `Skip` immediately and execute the local policy in nanoseconds rather than blocking on `REDIS_OP_TIMEOUT` sockets.
- **Exponential backoff:** Failed probes double the wait interval up to `GATEWAY_REDIS_PROBE_MAX_INTERVAL`. A successful probe flips back to `Healthy`, logs `INFO`, and resets backoff to `REDIS_PROBE_INTERVAL`.
- **Seeded degraded startup:** If initial `Ping` fails when `GATEWAY_REDIS_REQUIRE_ON_START=false`, the detector starts in `Degraded` with its first probe due immediately (`nextProbeAt = 0`), preventing the first $N$ client requests from each suffering a cold timeout.
- **Why request-driven probing instead of background `PING`:** Probing via a real request exercises the actual `EVALSHA` Lua path (catching script/memory/`READONLY` failures that `PING` misses), costs at most one `OpTimeout` per probe interval across the whole replica, and avoids background timer goroutines when idle. Trade-off: while no requests arrive, recovery is deferred until the first inbound request after the probe interval.
- **`KindCanceled` is never an outage:** Client disconnects (`context.Canceled`) abort cleanly without writing a response, incrementing failure counters, or applying fallback policies. If a probe caller disconnects mid-flight, its `Probe` slot is released immediately so the next request can probe without waiting another interval.

## 3. Bounded Local Sizing, Persistence & Recovery Caveats

Let $E = \text{GATEWAY\_EXPECTED\_REPLICAS}$ ($\ge 1$) and $P = \text{GATEWAY\_FALLBACK\_SAFETY\_PERCENT}$ (`1..100`, default `80`):

- **Token Bucket:**
  $$\text{burst}_l = \max\left(1,\ \left\lfloor \frac{\text{burst} \cdot P}{100 \cdot E} \right\rfloor\right), \qquad \text{Per}_l = \left\lceil \frac{\text{Per} \cdot E \cdot 100}{P} \right\rceil \quad (\text{Rate unchanged})$$
- **Sliding Window Log:**
  $$\text{limit}_l = \max\left(1,\ \left\lfloor \frac{\text{limit} \cdot P}{100 \cdot E} \right\rfloor\right), \qquad \text{Window}_l = \text{Window}$$
- **Aggregate Fallback Bound (`quotacheck.Fallback*Bound`):**
  $$\text{FallbackBound}(\text{alive}) = \text{alive} \times \text{SingleReplicaBound}(\text{localParams}, \text{span})$$
- **Operator Caveats:**
  - If $\text{alive} > E$ (underestimated replica count), outage overshoot scales proportionally by $\text{alive} / E$.
  - Uneven load balancing can let one replica reject a sticky client early (`burst_l`) while idle replicas go unused.
  - Local fallback limiters persist in memory across outage flaps and unchanged `SIGHUP` reloads so brief flapping cannot mint fresh bursts.
  - Because local fallback enforces `MaxKeys` (`GATEWAY_LIMITER_MAX_KEYS`), shard key exhaustion fails closed (`503` `ErrLimiterUnavailable`).
  - **No local-to-Redis reconciliation on recovery:** Counters accumulated locally are not merged back into Redis, so mixed accounting can allow up to one extra window/refill interval across the recovery boundary.

## 4. Quota Leasing Trade-Offs (Stage B)

For `token_bucket` policies configured with `"failure_mode": "lease"`:

- Replicas call `scripts/lease.lua` (on the existing `:tb` hash key) to deduct chunks of `want = burst_l` whole tokens atomically from Redis and spend them in memory (`fallback.LeaseLimiter`) until spent or `GATEWAY_LEASE_TTL` expires.
- **Guaranteed Upper Bound:** $\text{Admitted}(\text{span}) \le \text{TokenBucketBound}(\text{burst}, \text{rate}, \text{per}, \text{span}) + \text{alive} \times \text{chunk}$ (accounting for chunks checked out immediately before `firstSend` and spent inside the span).
- **Trade-Offs:** Cuts Redis round trips by up to $\text{chunk}\times$ during healthy operation, at the cost of approximate `Decision.Remaining`, potential stranded tokens if a client switches replicas, small conservative under-grants when leases expire unspent (expired tokens are dropped, never returned), and `503` once local leases expire during a prolonged Redis outage.

## 5. HTTP Status & Header Rules (`middleware/ratelimit.go`)

| `Decision.Source` / Outcome | Status | Headers Emitted |
| --- | --- | --- |
| `SourceRedis` (or standalone `local` backend) | `200` | `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset` |
| `SourceRedis` (or standalone `local` backend) | `429` | `RateLimit-*`, `Retry-After`, `Cache-Control: no-store` |
| `SourceLocal` / `SourceLease` | `200` | *(none — avoids exposing replica-local budgets as global headers)* |
| `SourceLocal` / `SourceLease` | `429` | `Retry-After`, `Cache-Control: no-store` *(no `RateLimit-*`)* |
| `SourceFailOpen` | `200` | *(none)* |
| `ErrLimiterUnavailable` | `503` | `Retry-After: 1`, `Cache-Control: no-store`, JSON `{"error":"rate_limiter_unavailable"}` |
| `context.Canceled` | *(aborted)* | *(writes nothing; debug-logged)* |

## 6. What We Do Not Guarantee

- **Process-local health state:** Each replica runs its own `Detector`; transient asymmetry across replicas can happen during localized packet loss or startup.
- **Redis restart / failover without persistence:** Lost keys reset buckets back to full capacity (`burst`), admitting a fresh burst by construction (verified by `TestFailureMode_RedisStateLossAcceptedLimitation`).
- **Single-node Redis & metrics:** Sentinel/Cluster failover is outside scope, and telemetry stays in-memory behind `Detector.Stats()` until Prometheus exposition in Module 14.
- **`fail_open` overshoot:** Unbounded by design whenever Redis is unreachable.

## 7. Fault-Injection Verification Results

*Results table is empty in this session because local Docker is stopped (`docker info` exited `1`) and this workstation runs Windows (`test/integration` requires Unix `SIGHUP`/`SIGTERM`). All detector, guard, sizing, middleware, and `faultproxy` unit suites ran under `-race` cleanly.*

| Test Case | Replicas | Mode | Parameters | Span | Offered | Admitted | Denied | 503 (`Other`) | Bound | Verdict | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| *(pending Linux + Docker execution)* | — | — | — | — | — | — | — | — | — | — | Run commands below |

**Commands to run on Linux + Docker:**

```sh
make redis-up
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -race -count=1 -v ./internal/ratelimit/...
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -tags integration -count=3 -timeout 20m -v ./test/integration/...
```
