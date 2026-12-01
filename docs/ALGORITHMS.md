# Rate-Limiting Algorithms

This document details the rate-limiting algorithms implemented in `internal/ratelimit/...`, their mathematical invariants, concurrency/memory design, measured benchmarks, and comparison.

## 1. Token Bucket (`internal/ratelimit/tokenbucket`)

### Semantics: Burst vs. Rate
A token bucket models two independent controls:
- **`Rate` / `Per`** (sustained refill rate): tokens are added continuously over time at `Rate` tokens per `Per` duration.
- **`Burst`** (capacity): the maximum number of tokens a bucket can hold. Buckets start **full** (`Burst` tokens). An idle client can spend up to `Burst` requests immediately; once depleted, sustained throughput is bounded by `Rate / Per`.

### Why Integer Milli-Tokens (`int64`, `1 token = 1000`)
- Floating-point arithmetic (`float64`) accumulates rounding drift across millions of sub-millisecond refills and does not match integer arithmetic in Redis Lua scripts.
- Storing bucket balances in integer **milli-tokens** (`capacity = Burst * 1000`, `cost = 1000`) matches the representation planned for the Redis Lua implementation (Module 09) and keeps math exact.
- Refill calculation uses `math/bits.Mul64` and `math/bits.Div64` (128-bit intermediate) after clamping `elapsed` to the time required to reach `Burst`, preventing `int64`/`uint64` overflow even across multi-year idle periods.
- **No-drift timestamp advancement:** `lastRefill` advances only by the nanoseconds actually converted into whole milli-tokens (`floor(addedMilli * Per / Rate*1000)`). Sub-millitoken remainder time stays uncredited until subsequent calls and is subtracted from `RetryAfter`/`ResetAfter`, preserving sub-millisecond precision without cumulative drift.
- `RetryAfter` on a denied call uses ceiling division (`ceilDuration`) minus uncredited elapsed time so callers are never told to retry too early.

### Why Lazy Refill & Lossless Eviction
- Computing elapsed time on `Allow()` avoids per-bucket timers/goroutines (O(1) CPU per request).
- A freshly created bucket starts full (`Burst`). Any existing bucket idle long enough to refill to `Burst` is **semantically indistinguishable** from a newly created bucket, so evicting it via `Sweep()`, janitor, or full-shard eviction is 100% lossless.

### Sharding Trade-offs
Keys are partitioned across `Shards` (default `64`, power of two) independent `{sync.Mutex, map[string]*bucket}` shards using inline allocation-free FNV-1a 64-bit hashing. This avoids single-mutex contention and suits write-on-every-call workloads better than `sync.Map`, while trading off per-shard `MaxKeys` enforcement and single-hot-key serialization.

### Benchmarks (`tokenbucket`)
Measured on `go1.25.5` (`windows/amd64`), CPU `13th Gen Intel(R) Core(TM) i7-13700HX`, `GOMAXPROCS=24`:

```sh
go test "-bench=." -benchmem "-run=^$" ./internal/ratelimit/tokenbucket
```

```text
goos: windows
goarch: amd64
pkg: github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket
cpu: 13th Gen Intel(R) Core(TM) i7-13700HX
BenchmarkAllowSingleHotKeyParallel-24    	16753130	        78.47 ns/op	       0 B/op	       0 allocs/op
BenchmarkAllowManyKeysParallel-24        	20817105	        61.55 ns/op	       0 B/op	       0 allocs/op
BenchmarkAllowMixedParallel-24           	 9016129	       326.4 ns/op	       0 B/op	       0 allocs/op
```

---

## 2. Sliding Window Log (`internal/ratelimit/slidingwindow`)

### Semantics & Boundary Rule
The sliding-window log enforces the exact invariant that **at most `Limit` admitted requests may exist in any interval of length `Window`**:
- Each active key stores the `int64` `UnixNano` timestamps of its admitted requests in a fixed-capacity **ring buffer** of size `Limit`.
- **Half-open window `(now - Window, now]`:** on `Allow(now)`, entries with `ts <= now - Window` (`now - ts >= Window`) are expired and popped from the ring head. An entry recorded at `t0` expires at exactly `t0 + Window`.
- **Denied requests are NOT recorded**, so retrying clients do not extend their block.
- On denial, `RetryAfter = (oldest + Window) - now` (exact time until the oldest live timestamp leaves the window) and `ResetAfter = (newest + Window) - now` (time until the entire log empties).
- **Clock-backwards safety:** `now` is clamped to `max(now, lastNow)` per key so non-monotonic clock steps never corrupt ring ordering.

### Bounded Memory & Ring Allocation Trade-off
- The ring buffer (`[]int64`) is allocated lazily at its full `Limit` capacity on first access for a key.
- **Trade-off:** Paying `8 * Limit` bytes upfront eliminates slice-growth reallocations and guarantees `0 allocs/op` on all subsequent `Allow()` calls, at the cost of higher memory for one-hit keys compared to a dynamically grown slice.
- `Config` enforces a memory guard rejecting configs where `Limit * MaxKeys * 8` bytes exceeds `MaxMemoryBytes` (default `512 MiB`).
- Janitor and full-shard sweeps evict any key whose **newest** entry has expired (`now - newest >= Window`), because an empty log is identical to a newly created key (lossless eviction).

### Benchmarks (`slidingwindow`)
Measured on `go1.25.5` (`windows/amd64`), CPU `13th Gen Intel(R) Core(TM) i7-13700HX`, `GOMAXPROCS=24`:

```sh
go test "-bench=." -benchmem "-run=^$" ./internal/ratelimit/slidingwindow
```

```text
goos: windows
goarch: amd64
pkg: github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow
cpu: 13th Gen Intel(R) Core(TM) i7-13700HX
BenchmarkAllowSingleHotKeyParallel-24    	15879148	        75.38 ns/op	       0 B/op	       0 allocs/op
BenchmarkAllowManyKeysParallel-24        	17099400	        71.65 ns/op	       0 B/op	       0 allocs/op
BenchmarkAllowMixedParallel-24           	 3607224	       415.6 ns/op	       0 B/op	       0 allocs/op
```

---

## 3. Token Bucket vs. Sliding Window Log Comparison

### Measured Memory Per Active Key (`1,000` keys, `go1.25.5`, non-`-race`)
Measured via `go test -v -run=TestMemoryPerActiveKeyComparison ./internal/ratelimit/slidingwindow`:

| `Limit` / `Burst` | Token Bucket (`B/key`) | Sliding Window Log (`B/key`) |
| --- | --- | --- |
| `10` | `121 B` | `211 B` |
| `100` | `115 B` | `1,027 B` |
| `1,000` | `115 B` | `8,328 B` |
| `10,000` | `120 B` | `82,051 B` |

### Feature & Trade-off Matrix

| Dimension | Token Bucket | Sliding Window Log |
| --- | --- | --- |
| **Accuracy / Burst behavior** | Permits controlled bursts up to `Burst`, then steady `Rate/Per` | Exact: at most `Limit` requests in *any* sliding `Window` (zero boundary-burst) |
| **Memory per active key** | **O(1)** (`~115–121 B/key` regardless of rate/burst) | **O(Limit)** (`8 * Limit` bytes for timestamps + map/struct overhead) |
| **CPU per `Allow`** | **O(1)** (~62–78 ns/op parallel, 0 allocs) | **O(amortized 1)** (~72–75 ns/op parallel, 0 allocs; worst-case pops up to `Limit` expired entries on jump) |
| **`RetryAfter` precision** | Exact ceiling to next whole token (nanoseconds) | Exact `(oldest + Window) - now` (nanoseconds) |
| **Best suited for** | High-limit / high-cardinality APIs where O(1) memory matters and bursts are acceptable | Strict per-window invariants (auth, OTP, billing/expensive endpoints) with moderate `Limit` |

### Mapping to Redis Design (Modules 08–10)
- **Token Bucket** maps to a Redis `HASH` storing `tokens` (integer milli-tokens) and `ts` (last refill timestamp from Redis `TIME`), matching Module 05's exact integer model.
- **Sliding Window Log** maps to a Redis `ZSET` where `score` = request timestamp (from Redis `TIME`) and `member` = unique per-request ID (so multiple requests in the same millisecond/microsecond do not collide), pruning `ZREMRANGEBYSCORE -inf (now - window)` before `ZCARD` and conditional `ZADD`.

---

## 4. Known Limitations (Modules 05–06)
- **Single-process only:** In-memory state is not shared across gateway replicas. Across `N` replicas, an attacker hitting different replicas can achieve up to `N × Limit` (or `N × Burst`). Distributed Redis + Lua enforcement is implemented in Modules 08–10.
- **Sliding window O(Limit) memory:** High `Limit × MaxKeys` configurations require significant RAM (guarded by the 512 MiB default memory ceiling).
- **Fixed cost (`1` per `Allow`):** Weighted/multi-token costs (`cost > 1`) are not supported yet.
- **Not wired into HTTP pipeline:** Middleware, client key extraction, and fallback policies are deferred to later modules.
