# Distributed Rate-Limiting Lua Scripts (Module 09)

This document specifies the embedded Redis Lua scripts in `internal/ratelimit/redisstore/scripts/` and the correctness, precision, replication, and operational properties of `TokenBucketLimiter` and `SlidingWindowLimiter`.

## 1. Line-by-Line Annotated Scripts

### 1.1 Token Bucket (`internal/ratelimit/redisstore/scripts/tokenbucket.lua`)

```lua
-- TIME_SOURCE
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
```
Reads Redis's own wall clock in microseconds (`seconds * 1e6 + usec`) **before** any command executes. All variables are strictly `local`.

```lua
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local per = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])
local vals = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
```
Unpacks integer milli-token capacity (`burst * 1000`), milli-token refill rate (`rate * 1000`), period in microseconds, lossless TTL in milliseconds, and reads existing `{tokens, ts}` from `KEYS[1]`.

```lua
local tokens, ts
if not vals[1] or not vals[2] then
  tokens, ts = cap, now
```
Missing key starts full at `cap` with `ts = now`. Because `burst >= 1`, `cap >= 1000` and missing keys are always allowed.

```lua
else
  tokens, ts = tonumber(vals[1]), tonumber(vals[2])
  if tokens > cap then tokens = cap end
```
If a configuration reload reduced `Burst`, stored tokens are clamped down to `cap`.

```lua
  if ts > now then
    ts = now
  elseif tokens >= cap then
    ts = now
```
If Redis's clock stepped backwards (for example after primary failover), `ts` is reset to `now` so the bucket does not wedge waiting for future timestamps (costing at most the clock skew duration of refill). Full buckets advance `ts` to `now`.

```lua
  elseif now > ts then
    local missing = cap - tokens
    local max_el = math.ceil(missing * per / rate)
    local elapsed = math.min(now - ts, max_el)
    local added = math.floor(elapsed * rate / per)
    if added >= missing then
      tokens, ts = cap, now
    elseif added > 0 then
      tokens = tokens + added
      ts = ts + math.min(elapsed, math.ceil(added * per / rate))
    end
  end
end
```
Clamps `elapsed` to `max_el` *before* multiplying by `rate` so huge idle periods never overflow Lua numbers, refills whole milli-tokens via `math.floor`, and advances `ts` only by `math.ceil(added * per / rate)` so sub-milli-token progress (`now - ts`) is preserved without over-granting.

```lua
local accrued = math.max(0, now - ts)
if tokens >= 1000 then
  tokens = tokens - 1000
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', ts)
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
  local reset_us = math.max(0, math.ceil((cap - tokens) * per / rate) - accrued)
  return {1, math.floor(tokens / 1000), 0, reset_us}
end
local retry_us = math.max(0, math.ceil((1000 - tokens) * per / rate) - accrued)
local reset_us = math.max(0, math.ceil((cap - tokens) * per / rate) - accrued)
return {0, 0, retry_us, reset_us}
```
On allow (`tokens >= 1000`): subtracts 1 token (`1000` milli-tokens), persists `{tokens, ts}` via `HSET`, refreshes `PEXPIRE`, and returns `{1, remaining, 0, reset_after_us}`. On denial: **performs zero Redis writes** and returns `{0, 0, retry_after_us, reset_after_us}` accounting for accrued sub-milli-token progress (`now - ts`).

### 1.2 Sliding Window Log (`internal/ratelimit/redisstore/scripts/slidingwindow.lua`)

```lua
-- TIME_SOURCE
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local limit = tonumber(ARGV[1])
local window_us = tonumber(ARGV[2])
local nonce = ARGV[3]
local ttl_ms = tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window_us)
local count = redis.call('ZCARD', KEYS[1])
```
Reads Redis `TIME` before any write command, evicts entries with `score <= now - window_us` (so an entry at **exactly** `now - window_us` has expired, matching Module 06), and counts remaining members in `(now - window_us, now]`.

```lua
if count < limit then
  redis.call('ZADD', KEYS[1], now, nonce)
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
  return {1, limit - count - 1, 0, window_us}
end
```
When below `limit`, records the unique per-request `nonce` (`<16-char random hex>-<atomic seq>`) at score `now`, refreshes `PEXPIRE`, and returns `remaining = limit - count - 1` and `reset_after_us = window_us` (because the newly inserted member is the newest).

```lua
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local newest = oldest
if count > 1 then
  newest = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
end
local retry_us = 0
if oldest[2] then
  retry_us = math.max(0, math.ceil(window_us - (now - tonumber(oldest[2]))))
end
local reset_us = 0
if newest[2] then
  reset_us = math.max(0, math.ceil(window_us - (now - tonumber(newest[2]))))
end
return {0, 0, retry_us, reset_us}
```
When `count >= limit`, skips `ZADD` and `PEXPIRE` so denied requests are never recorded and cannot prolong the caller's block, and fetches only the oldest (`index 0`) and newest (`index -1`) timestamps via `ZRANGE ... WITHSCORES`.

## 2. Atomicity & Rejected Alternatives

- **Atomicity argument:** Redis executes Lua scripts atomically in its single-threaded command loop. Concurrent requests from multiple goroutines and gateway replicas targeting the same `KEYS[1]` are serialized by Redis, so each script invocation observes the exact committed state of the previous invocation with zero lost updates in **one network round trip**.
- **Why alternatives were rejected:**
  - `WATCH` / `MULTI` / `EXEC`: Optimistic transactions abort and require client retry loops under hot-key contention, multiplying tail latency and Redis load.
  - Distributed locks (`SET NX PX` / Redlock): Adds at least two extra round trips (acquire + release) and introduces lock-lease expiry races if a gateway pauses mid-critical-section.
  - Client-side read-modify-write (`GET` + `SET`): Suffers classic lost-update races across concurrent requests and replicas.

## 3. Time Authority, Effects Replication, and Read-Only Denials

- **Redis `TIME` vs gateway clocks:** Gateway replicas can experience NTP skew relative to one another. Using `redis.call('TIME')` gives every replica the primary Redis server's clock without cross-replica clock drift.
- **`TIME` before writes (effects replication):** Both scripts call `redis.call('TIME')` before executing any mutating command (`HSET`, `PEXPIRE`, `ZREMRANGEBYSCORE`, `ZADD`). On Redis 7+, script effects replication propagates concrete write operations to replicas/AOF rather than relying on deterministic verbatim script replay.
- **Read-only denials:** In `tokenbucket.lua`, a denied decision runs zero write commands and does not extend `PEXPIRE`. In `slidingwindow.lua`, a denied decision trims expired timestamps (if any) and issues neither `ZADD` nor `PEXPIRE`. A flood of blocked client traffic cannot extend blocks or amplify replication/AOF write traffic, and existing keys expire cleanly on schedule.

## 4. Numeric Precision, Bounds, and Rounding

- **$2^{52}$ safe integer bound:** Lua 5.1 numbers are IEEE-754 64-bit doubles, which represent integers exactly below $2^{53}$ (`9,007,199,254,740,992`). Both Go constructors (`NewTokenBucket` and `NewSlidingWindow`) reject any configuration whose arguments or worst-case intermediate integers (`capacity_milli`, `rate_milli`, `per_us`, `ttl_ms`, `capacity_milli * per_us`, `max_elapsed * rate_milli`, `limit`, `window_us`) reach $2^{52}$ (`4,503,599,627,370,496`), leaving 1 bit of safety margin. Neither script uses Lua's `%` operator.
- **Epoch microsecond headroom:** Current Unix epoch microseconds (`~1.7e15`–`1.8e15`) stay below $2^{52}$ until the year 2112. `slidingwindow.lua` computes `window_us - (now - score)` instead of `(score + window_us) - now` to avoid adding `window_us` to epoch-scale timestamps.
- **Token-bucket under-grant bound:** Advancing `ts` by `math.ceil(added * per / rate)` discards at most `< 1` microsecond of refill progress per partial refill event on the safe (under-grant) side. For example, at `1,000 req/s` (`1,000 µs/token`), `< 1 µs` is `< 0.1%` per refill; when `per_us / rate_milli` is a whole integer number of microseconds, arithmetic is exact (`0 µs` rounding).

## 5. Script Cache, Cluster Compatibility, Timeouts, and Failover Caveats

- **`NOSCRIPT` & script cache:** `redis.NewScript` computes SHA-1 in Go and `Script.Run` attempts `EVALSHA` first, automatically falling back once to `EVAL` when Redis returns `NOSCRIPT` (e.g. after `SCRIPT FLUSH`, Redis restart, or connecting to an un-primed replica), which re-populates the script cache transparently. Optional `Preload(ctx)` runs `SCRIPT LOAD`.
- **Execution cost & Redis `lua-time-limit`:** `tokenbucket.lua` runs in strictly $O(1)$ time. `slidingwindow.lua` runs in $O(\log N + K)$ where $N \le \text{Limit}$ (capped by `SlidingWindowConfig.MaxLimit`, default `100,000`) and $K$ is the number of entries expired since the last check, keeping execution well below Redis's `5000ms` script limit.
- **Redis Cluster:** Both scripts touch a single key `KEYS[1]` (`<prefix>:v1:{<clientHash>}:<policyID>:<algo>`), avoiding `CROSSSLOT` errors and colocating all policies for a client hash in the same hash slot.
- **Failover caveats:** Async Redis primary->replica replication can lose the most recent allowed decisions if a primary crashes before replication completes, and a promoted replica's wall `TIME` can differ slightly from the failed primary (`ts > now` resets cleanly without wedging). **Strict global accuracy across primary failover is therefore not guaranteed.**

## 6. Benchmarks

Measured benchmarks in `internal/ratelimit/redisstore/bench_test.go` (`BenchmarkRedisTokenBucketHotKeyParallel`, `BenchmarkRedisTokenBucketManyKeysParallel`, `BenchmarkRedisSlidingWindowHotKeyParallel`, `BenchmarkRedisSlidingWindowManyKeysParallel`, `BenchmarkRedisSlidingWindowLimitScaling`) report:

- Client-observed latency & allocations (`ns/op`, `B/op`, `allocs/op`)
- Server-side script time (`cmdstat_evalsha_srv_us/op`, `cmdstat_eval_srv_us/op` deltas from `INFO commandstats`)
- Redis memory footprint (`MEMORY USAGE` in `redis_bytes` for populated sliding-window ZSETs at `Limit = 10, 100, 1000, 10000`)

**Status:** Live Redis benchmarks could not be executed in this workspace because the local Docker daemon is stopped (`docker info` exited `1`) and no Redis instance was reachable. Run the suite locally once Docker is started with:

```sh
make redis-up
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -bench=. -benchmem -run=^$ ./internal/ratelimit/redisstore/
```

*(Note: Benchmarks run against a single local Redis instance over loopback/Docker measure client marshaling and script CPU/serialization cost; they do not represent production network RTT, cross-AZ latency, or multi-node failover behavior.)*
