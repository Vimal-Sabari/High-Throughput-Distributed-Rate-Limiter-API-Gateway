# Rate-Limiting Algorithms

This document details the rate-limiting algorithms implemented in `internal/ratelimit/...`, their mathematical invariants, concurrency/memory design, measured benchmarks, and limitations.

## 1. Token Bucket (`internal/ratelimit/tokenbucket`)

### Semantics: Burst vs. Rate
A token bucket models two independent controls:
- **`Rate` / `Per`** (sustained refill rate): tokens are added continuously over time at `Rate` tokens per `Per` duration.
- **`Burst`** (capacity): the maximum number of tokens a bucket can hold. Buckets start **full** (`Burst` tokens). An idle client can spend up to `Burst` requests immediately; once depleted, sustained throughput is bounded by `Rate / Per`.

### Why Integer Milli-Tokens (`int64`, `1 token = 1000`)
- Floating-point arithmetic (`float64`) accumulates rounding drift across millions of sub-millisecond refills and does not match integer arithmetic in Redis Lua scripts.
- Storing bucket balances in integer **milli-tokens** (`capacity = Burst * 1000`, `cost = 1000`) matches the representation planned for the Redis Lua implementation (Module 09) and keeps math exact.
- Refill calculation uses `math/bits.Mul64` and `math/bits.Div64` (128-bit intermediate) after clamping `elapsed` to the time required to reach `Burst`, preventing `int64`/`uint64` overflow even across multi-year idle periods.
- **No-drift timestamp advancement:** `lastRefill` advances only by the nanoseconds actually converted into whole milli-tokens (`floor(addedMilli * Per / Rate*1000)`). Sub-milli-token remainder time stays uncredited until subsequent calls and is subtracted from `RetryAfter`/`ResetAfter`, preserving sub-millisecond precision without cumulative drift.
- `RetryAfter` on a denied call uses ceiling division (`ceilDuration`) minus uncredited elapsed time so callers are never told to retry too early.

### Why Lazy Refill
Instead of running background timers or per-bucket goroutines to drip tokens into every client bucket, `Allow` computes elapsed time since `lastRefill` on demand. Memory is O(active keys), CPU cost is O(1) per request, and idle clients consume zero background CPU.

### Why Lossless Eviction & TTL Work
A freshly created bucket starts full (`Burst` tokens). Therefore, any existing bucket that has been idle long enough to refill back to `Burst` is **semantically indistinguishable** from a newly created bucket.
- Evicting idle-full buckets via the background janitor (`JanitorInterval`), deterministic `Sweep()`, or emergency full-shard eviction before returning `ErrTooManyKeys` frees memory with **zero accounting loss**.
- If a shard is genuinely full of active (non-full) keys, `Allow` returns `ratelimit.ErrTooManyKeys` rather than evicting active traffic state or allowing unbounded map growth.

### Sharding Trade-offs
The limiter splits keys across `Shards` (default `64`, power of two) independent `{sync.Mutex, map[string]*bucket}` shards indexed by an inline allocation-free FNV-1a 64-bit hash:
- **vs. Single Mutex:** Reduces contention across distinct keys by ~`Shards`x while preserving 0-allocation hits on existing keys.
- **vs. `sync.Map`:** Every `Allow()` mutates `tokens` and `lastRefill`; `sync.Map` optimizes for read-mostly, disjoint writes and lacks bounded per-shard key-count eviction.
- **Trade-offs:** A single ultra-hot key still serializes on one shard mutex, and `MaxKeys` is enforced per shard (`MaxKeys / Shards`), which assumes keys hash reasonably uniformly.

### Benchmarks
Measured on `go1.25.5` (`windows/amd64`), CPU `13th Gen Intel(R) Core(TM) i7-13700HX`, `GOMAXPROCS=24`:

```sh
go test -bench=. -benchmem -run=^$ ./internal/ratelimit/tokenbucket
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

### Limitations (Module 05)
- **Single-process only:** State lives purely in process memory and is **not** shared across multiple gateway replicas. Across `N` replicas, an attacker hitting different replicas can receive up to `N × Burst` (and `N × Rate`). Distributed coordination via Redis + Lua is implemented in Modules 08–10.
- **Fixed unit cost:** `Allow` consumes exactly 1 token per call in Module 05.
- **Not wired into HTTP pipeline yet:** HTTP middleware, client identification, and failure policies are deferred to later modules.
