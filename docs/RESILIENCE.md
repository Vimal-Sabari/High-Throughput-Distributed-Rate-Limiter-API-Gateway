# Upstream Resilience: Circuit Breakers & Budgeted Retries

This document describes the per-instance circuit breaker and per-pool retry subsystem introduced in **Module 12**.

## 1. Circuit Breaker State Machine

Each pool instance owns an independent `breaker.Breaker` instance carried across hot reloads when pool name, canonical instance URL, and circuit breaker configuration match (`BreakerCfg.Equal`).

```mermaid
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: "window requests >= min_requests\nAND failure_ratio exceeded"
    Open --> HalfOpen: "now >= openUntil\n(first caller CAS Open -> HalfOpen)"
    HalfOpen --> Closed: "consecutive successes >= half_open_successes"
    HalfOpen --> Open: "any probe fails\n(open_timeout doubles up to max_open_timeout)"
```

- **State + generation packing**: State (`Closed=0`, `Open=1`, `HalfOpen=2`) and a 62-bit monotonic generation counter live in one `atomic.Uint64` (`(uint64(state) << 62) | (gen & genMask)`). Callers compare the generation captured at `Allow()` time inside `Permit.Done(outcome)` so stale slow requests from an earlier epoch never corrupt a newer state.
- **Zero-allocation fast path**: In the steady `Closed` state, `Allow()` + `Done(OutcomeSuccess)` executes with `0 B/op`, `0 allocs/op`, and zero mutex locks when no bucket rotation occurs.

## 2. Rolling Failure-Ratio Window & Trade-offs

The `Closed` state tracks outcomes in a **10-bucket atomic rolling window** spanning `config.Window` (bucket width `bucketDur = Window / 10`).

- **Update path**: `add(now, isFailure)` reads the active head index atomically; only when `now` advances past the current bucket boundary does a slow path acquire a lightweight mutex and double-check before zeroing expired buckets and advancing the head. Counters within each bucket pack `(total << 32) | failures` in an `atomic.Uint64`.
- **Precision vs. contention trade-off**: An exact per-event ring buffer requires locking or heavy CAS contention at high RPS and allocates bounded per-event slots. Using 10 fixed atomic buckets sacrifices at most `Window / 10` (10% of the configured window) boundary precision at rotation time in exchange for O(1) wait-free increments, zero allocations, and deterministic O(10) aggregation.
- **Reset on close**: Transitioning `HalfOpen -> Closed` resets all window buckets and consecutive backoff multiplier (`openMultiplier = 1`).

## 3. Attempt Failure Classification (`ClassifyAttempt`)

`BreakerTransport` records the result of every single outbound proxy attempt **before** response headers are committed to the downstream client:

| Condition | Breaker Outcome | Rationale |
| --- | --- | --- |
| Downstream client canceled (`context.Canceled` before upstream headers) | `OutcomeIgnore` | Client aborted; must not penalize backend instance health. |
| Gateway timeout (`context.DeadlineExceeded` before headers) | `OutcomeFailure` | Backend stalled or unreachable past deadline. |
| Pre-header transport/dial/TLS/`io.EOF` error | `OutcomeFailure` | Instance refused connection, dropped socket, or failed TLS. |
| HTTP status in `failure_statuses` (default `[502, 503, 504]`) | `OutcomeFailure` | Explicit upstream infrastructure overload/gateway error. |
| HTTP `500 Internal Server Error` (default config) | `OutcomeSuccess` | Application-level bug should not trip infrastructure breakers unless added to `failure_statuses`. |
| HTTP `2xx` / `3xx` / `4xx` | `OutcomeSuccess` | Upstream responded normally. |
| Stream error *after* `200 OK` headers already received (`AttemptState.HeadersReceived == true`) | `OutcomeSuccess` | Headers committed; instance was reachable when headers returned (not retried either). |

## 4. Half-Open Mechanics & Permit Leak Protection

- **Probe cap & succession**: When `now >= openUntil`, the first caller atomically CASs `(Open, gen) -> (HalfOpen, gen+1)`. At most `half_open_max_requests` in-flight probes can hold permits for that generation. After `half_open_successes` probes report `OutcomeSuccess`, the breaker transitions `HalfOpen -> Closed`. Any `OutcomeFailure` immediately trips `HalfOpen -> Open` and doubles the open duration (`open_timeout * 2^k`, capped at `max_open_timeout`).
- **Generation expiry guard**: If half-open probes stall indefinitely or an unforeseen cancellation occurs, an unclosed half-open epoch auto-expires after `max(open_timeout, 30s)`, allowing a new `HalfOpen` probe rather than deadlocking the instance out of service.
- **Permit leak prevention**:
  - `Balancer.PickWithExclude` calls `Breaker.Allow()` *only* on the candidate it intends to return immediately, never on skipped/unhealthy instances.
  - `Permit` is a value type using `atomic.CompareAndSwapUint32(&p.done, 0, 1)` (safe to return by value without tripping `go vet` `copylocks`, zero heap allocations).
  - If `RetryTransport` picks an alternate instance (`nextInst, nextRes`) and then rejects the retry (budget exhausted or backoff context canceled), it immediately calls `nextRes.Permit.Done(breaker.OutcomeIgnore)` before returning, decrements `inFlight`, and never leaks a `HalfOpen` slot.
  - `BreakerTransport.RoundTrip` guarantees `permit.Done(...)` runs even if `next.RoundTrip` panics (via `OutcomeFailure` fallback).
  - `OnStateChange` callbacks are always dispatched strictly **after** releasing internal mutexes.

## 5. Active Health Check vs. Passive Circuit Breaker

Both signals compose cleanly inside `Balancer.PickWithExclude(excludeMask, now)`:

1. **Active health check (`Instance.Healthy()`)**: Periodically probes `health_check.path` (e.g. `/healthz`) with hysteresis thresholds (`healthy_threshold`, `unhealthy_threshold`).
2. **Passive circuit breaker (`Instance.Breaker.Allow()`)**: Evaluates real request traffic against `failure_statuses` and transport errors.
3. **Pool index bitmask**: `Balancer.PickWithExclude` tracks already-tried instance indices using a `uint64` bitmask, which bounds configured pools to `MaxPoolInstances = 64` (validated at route config load time).

Because active health checks remain independent of live request status codes, an application dependency outage returning `503` on business routes can trip an instance breaker `Open` even while `/healthz` reports `200`, or vice versa; conversely, once all healthy instances have `Open` breakers, the proxy fails fast with **`503 Service Unavailable`** (`{"error":"circuit_open"}`) and a rounded-up `Retry-After` header derived from the earliest `RetryIn(now)` across healthy instances. When zero instances pass active health checks, the gateway returns `503 {"error":"no_healthy_upstream"}`.

## 6. Retry Eligibility & Transport Rules

Retries run inside `RetryTransport` wrapping `BreakerTransport`:

- **Opt-in & safe methods only**: Disabled by default (`retry.enabled: false`). Allowed methods are validated against an allowlist; **`POST` and `PATCH` are rejected at config validation time** because retrying non-idempotent mutations risks duplicate side effects (e.g., double writes or charges). Default retry methods: `["GET", "HEAD", "OPTIONS"]`; `PUT`/`DELETE` may be opted in explicitly.
- **Exclusion of failed instances**: Attempt `k` picks an unexcluded healthy/permitted instance (`PickWithExclude(triedMask)`). Before draining a failed upstream response body or consuming retry budget, `RetryTransport` checks whether a different unexcluded instance actually exists. If not, the original response is returned untouched.
- **Before-headers rule**: Once response headers are returned and committed (not matching `retry.statuses`), streaming body errors mid-transfer are never retried.
- **Connection pool hygiene**: Failed intermediate response bodies selected for retry are drained (`io.CopyN(io.Discard, resp.Body, 1<<20)`) and closed so HTTP keep-alive connections return cleanly to the `http.Transport` pool.
- **Request body handling**:
  - `max_retry_body_bytes = 0` (default): only bodyless requests (or requests already carrying `GetBody`) are retried.
  - `max_retry_body_bytes > 0`: bodies with known `ContentLength <= max_retry_body_bytes` are buffered once so retries replay identical bytes via `GetBody`. Requests exceeding the cap or using unknown chunked transfer encoding (`ContentLength < 0`) are streamed directly without buffering and are never retried.

## 7. Retry Budget Formula & Worked Amplification Calculation

Each pool maintains a lock-free `RetryBudget` over a **10-second sliding ring of 1-second buckets** (`10` atomic slots tracking initial requests and retries separately):

$$\text{allowed\_retries} = \max\left(\lfloor \text{requests}_{10\text{s}} \times \text{budget\_ratio} \rfloor,\; 10 \times \text{budget\_min\_per\_second}\right)$$

Every initial routed request calls `RecordRequest(now)`. Before a retry attempt proceeds, `AllowRetry(now)` CAS-reserves one retry slot only if `retries_in_10s < allowed_retries`.

> **Worked Example (Calculated, Not Measured):**  
> Consider a 3-instance failing pool receiving $N = 1000$ `GET` requests over a 10-second window with `max_attempts: 2`, `budget_ratio: 0.1`, and `budget_min_per_second: 1`:
> - Unbudgeted worst case: every request fails once and retries once $\implies 1000 + 1000 = 2000$ upstream attempts (**2.00x amplification**).
> - With the budget formula: $\text{allowed} = \max(\lfloor 1000 \times 0.1 \rfloor, 10 \times 1) = 100$ retries (plus at most the small floor/ring boundary of 10 in cold-start order), bounding total attempts to $\le 1110$ (**$\le 1.11\text{x}$ amplification**).
>
> *(Measured under `TestRetryStormPreventionBudget`: `N=1000`, `ratio=0.1`, `min_per_sec=1` produced `1110` attempts vs `2000` in the high-budget control.)*

## 8. Full-Jitter Exponential Backoff

Between attempt $a$ ($0$-indexed) and $a+1$, `BackoffDelay` sleeps for a uniform random delay using full jitter:

$$\text{cap} = \min\left(\text{backoff\_max},\; \text{backoff\_base} \times 2^{a}\right), \qquad \text{delay} \sim \text{Uniform}[0, \text{cap}]$$

Overflow in $2^a$ saturates cleanly to `backoff_max`, and `SleepContext` aborts immediately if the request context is canceled or times out.

## 9. Explicit Non-Goals (Module 12)

The following mechanisms are intentionally out of scope for this module:
- Concurrency limits, adaptive load shedding, and queue depth control.
- Per-route timeouts and per-try upstream timeouts (Module 13).
- Prometheus / OpenTelemetry metrics exporters (atomic `Stats()` and `OnStateChange` hooks are provided for Module 14).
- Hedged (speculative parallel) requests.
- Latency-based outlier ejection.
- Honoring upstream `Retry-After` response headers.
- Any changes to Redis rate limiting, Lua scripts, or leasing.
