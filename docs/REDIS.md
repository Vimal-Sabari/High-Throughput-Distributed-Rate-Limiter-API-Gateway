# Redis Integration & Shared State Design (Module 08)

This document covers the Redis client wrapper, key layout, lossless TTL formulas, and error classification implemented in `internal/ratelimit/redisstore` and `internal/testutil/redistest`.

> **Scope as of Module 08:** `redisstore` establishes bounded-latency connectivity, startup verification (`App.New`), graceful shutdown (`App.Close`), key/TTL builders, and test infrastructure. Lua scripts, distributed `Limiter` implementations, and failure/fallback policies are planned for Modules 09–11; live HTTP rate limiting still runs on local in-process limiters.

## 1. Key Schema & Cluster Safety

All rate-limit state keys follow a strict five-segment layout:

```text
<prefix>:v1:{<clientHash>}:<policyID>:<algo>
```

| Segment | Constraint | Purpose |
| --- | --- | --- |
| `<prefix>` | `^[a-z0-9][a-z0-9_-]{0,31}$` (default `rl`) | Environment/cluster namespace isolation and per-test cleanup prefix. |
| `v1` | Fixed literal | Schema version so future Lua key formats can roll out without collisions. |
| `{<clientHash>}` | Non-empty; rejects `:`, `{`, `}`, whitespace, control/non-ASCII | 128-bit truncated SHA-256 client identity wrapped in a Redis Cluster hash tag so all policy keys for a client map to the same hash slot. |
| `<policyID>` | `^[a-z0-9][a-z0-9_-]{0,63}$` | Policy identifier validated both at routes-file load time and in `NewKeyBuilder`. |
| `<algo>` | `tb` (token bucket) or `swl` (sliding window log) | Prevents key-type collisions if a policy changes algorithm between reloads. |

`KeyBuilder` validates `prefix`, `policyID`, and `algo` once at construction and precomputes the constant prefix and suffix so `Key(clientHash)` allocates at most once on the request path.

## 2. Lossless TTL Formulas

Expiring a rate-limit key early leaks quota (`tb` resets to full capacity; `swl` forgets recent timestamps). Both TTL helpers add `DefaultMargin` (`2s`) for clock skew and millisecond rounding and clamp to a `1s` minimum:

- **Token Bucket (`TokenBucketTTL`)**:
  $$\text{TTL} = \max\left(1\text{s},\ \left\lceil \frac{\text{capacity} \times \text{per}}{\text{rate}} \right\rceil + \text{margin}\right)$$
  Computed using 128-bit unsigned multiplication/division (`math/bits.Mul64` + `math/bits.Div64`) to avoid float rounding error and intermediate `uint64` overflow, followed by explicit `time.Duration` (`int64`) overflow checks.
- **Sliding Window Log (`SlidingWindowTTL`)**:
  $$\text{TTL} = \max\left(1\text{s},\ \text{window} + \text{margin}\right)$$
  Any timestamp older than `window` has already exited the sliding window.

## 3. Latency Bounds & Pool Tuning

`redisstore.New` configures `github.com/redis/go-redis/v9` (`v9.24.1`) to fail fast rather than stall gateway worker goroutines:

- **`MaxRetries: -1` & `DialerRetries: 1`**: Disables silent command retries and reduces dial retries from the go-redis default of 5 down to 1 so outages surface immediately.
- **`ContextTimeoutEnabled: true`**: Propagates caller/operation deadlines cleanly into socket timeouts.
- **Bounded timeouts**: `DialTimeout` (`1s`), `ReadTimeout` (`500ms`), `WriteTimeout` (`500ms`), `PoolTimeout` (`250ms`), and per-operation `OpTimeout` (`200ms`) via `Client.OpContext` (which respects any shorter parent deadline).
- **Pool sizing**: `PoolSize` defaults to `10 * runtime.GOMAXPROCS(0)` with `MinIdleConns = 0` by default.

## 4. Error Classification (`redisstore.Classify` / `Wrap`)

| `ErrorKind` | Mapped Conditions | Intended Upper-Layer Meaning |
| --- | --- | --- |
| `KindTimeout` (`timeout`) | `context.DeadlineExceeded`, `redis.ErrPoolTimeout`, `net.Error` with `Timeout() == true` | Slow Redis or exhausted pool; candidate for failover/circuit breaker. |
| `KindUnavailable` (`unavailable`) | `redis.ErrClosed`, `redis.ErrPoolExhausted`, `io.EOF`, `io.ErrUnexpectedEOF`, non-timeout `net.Error` (e.g. `ECONNREFUSED`) | Disconnected or unusable Redis transport/pool. |
| `KindCanceled` (`canceled`) | `context.Canceled` | Downstream HTTP client aborted or server shut down. |
| `KindServer` (`server`) | `redis.Error` protocol errors (e.g. `WRONGPASS`, `READONLY`, `CLUSTERDOWN`), **excluding** `redis.Nil` | Redis rejected command/auth/state. |
| `KindOther` (`other`) | `redis.Nil` (`nil` key miss) and uncategorized errors | Cache miss or unexpected caller error. |

## 5. Local Redis Stack & Integration Tests

Start Redis 7.4 via Docker Compose (`deployments/compose/docker-compose.redis.yml`, ephemeral storage with `--appendonly no --save ""`):

```sh
make redis-up
make test-redis
make redis-down
```

Integration tests in `internal/ratelimit/redisstore` and `internal/testutil/redistest` read `GATEWAY_TEST_REDIS_ADDR` (and optional `GATEWAY_TEST_REDIS_PASSWORD`), skip cleanly when unset, fail loudly when set to an unreachable address, isolate each test under a unique key prefix, and clean up via `SCAN` + `DEL`.

- **Startup behavior (`App.New`)**: When `GATEWAY_REDIS_ADDR` is empty, Redis initialization is skipped. When set, startup pings Redis with `DialTimeout + ReadTimeout`, warns if `redis_version < 7.0`, logs failures when `GATEWAY_REDIS_REQUIRE_ON_START=false`, or aborts startup when `GATEWAY_REDIS_REQUIRE_ON_START=true`. Passwords (`GATEWAY_REDIS_PASSWORD`) are redacted in `String()`, `Format()`, and `slog.LogValuer`.
- **Target Redis Version**: Redis **7.0+** (Redis 6.x triggers a startup warning).
