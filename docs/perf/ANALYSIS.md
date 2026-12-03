# Baseline Performance & Profile Analysis (Module 16 — Phase C)

This report presents the baseline benchmark measurements, runtime profile excerpts, micro-benchmark results, and ranked optimization candidates captured before making any performance changes (Phase D).

---

## 1. Test Environment & Measurement Caveats

Quoted directly from `docs/perf/baseline/bench.txt` and `docs/perf/baseline/benchstat.txt`:

```text
env_go_version: go1.26.0
env_goos: windows
env_goarch: amd64
env_num_cpu: 24
env_gomaxprocs: 24
env_cpu_model: 13th Gen Intel(R) Core(TM) i7-13700HX
env_power_plan: Power Scheme GUID: 381b4222-f694-41f0-9685-ff5bb260df2e  (Balanced)
```

- **Important Interpretation Rule:** The loopback delta between `GatewayLoopback/Direct` and `GatewayLoopback/Full` measures **per-request CPU and runtime cost in a shared-CPU parallel benchmark** (`GOMAXPROCS=24` shared across test client, gateway, and backend on one laptop). It is **NOT** gateway-added p99 latency under realistic external network traffic; **Module 17** measures end-to-end latency distributions with `k6`.
- **Environment Constraints / Skipped Items:**
  - **Redis (`GATEWAY_TEST_REDIS_ADDR`)**: No local Redis instance or running Docker Desktop daemon was available (`Test-NetConnection 127.0.0.1:6379` returned `False`), so the conditional `Full_Redis` variant did not run and Redis client CPU/allocation share (`go-redis` vs `rueidis`) could not be measured locally.
  - **Graphviz (`dot`)**: Not installed in `PATH`, so SVG flame graphs could not be generated (`go tool pprof` text `-top`, `-top -cum`, and `-list` excerpts are used instead).

---

## 2. Baseline Benchmark Matrix (`-count=10`, `benchstat`)

Command: `GOMAXPROCS=24 go test -run=^$ -bench=. -benchmem -count=10 ./test/bench | tee docs/perf/baseline/bench.txt`  
Tool: `benchstat` (`golang.org/x/perf/cmd/benchstat@v0.0.0-20261117185222-4febdb082b2c`), saved raw in `docs/perf/baseline/bench.txt` and summarized in `docs/perf/baseline/benchstat.txt`:

| Benchmark (`-24`) | Median Time (`sec/op`) | Spread | Allocated Bytes (`B/op`) | Allocations (`allocs/op`) |
| --- | --- | --- | --- | --- |
| `GatewaySynthetic/ProxyOnly` | `10.21µ` | `±12%` | `39.12 KiB` (`40,059` B range) | `84` |
| `GatewaySynthetic/Policy_HotKey` | `10.09µ` | `±3%` | `39.33 KiB` | `96` |
| `GatewaySynthetic/Policy_10kKeys` | `8.145µ` | `±3%` | `39.26 KiB` | `96` |
| `GatewaySynthetic/Metrics` | `13.18µ` | `±11%` | `39.13 KiB` | `84` |
| `GatewaySynthetic/AccessLog` | `12.31µ` | `±7%` | `39.54 KiB` | `86` |
| `GatewaySynthetic/BreakerAndRetry` | `10.45µ` | `±4%` | `39.09 KiB` | `84` |
| `GatewaySynthetic/Full` | `9.009µ` | `±3%` | `39.89 KiB` | `97` |
| `GatewayLoopback/Direct` | `10.78µ` | `±2%` | `6.538 KiB` | `73` |
| `GatewayLoopback/ProxyOnly` | `38.56µ` | `±2%` | `53.03 KiB` | `230` |
| `GatewayLoopback/Policy_HotKey` | `38.95µ` | `±2%` | `53.80 KiB` | `252` |
| `GatewayLoopback/Policy_10kKeys` | `26.13µ` | `±1%` | `51.87 KiB` | `249.5` |
| `GatewayLoopback/Metrics` | `37.90µ` | `±4%` | `52.78 KiB` | `230` |
| `GatewayLoopback/AccessLog` | `40.24µ` | `±4%` | `53.46 KiB` | `234` |
| `GatewayLoopback/BreakerAndRetry` | `38.48µ` | `±3%` | `52.91 KiB` | `230` |
| `GatewayLoopback/Full` | `28.09µ` | `±1%` | `52.57 KiB` | `251.5` |

### Component Micro-Benchmarks (`docs/perf/baseline/microbench.txt`)

- `tokenbucket`: `BenchmarkAllowSingleHotKeyParallel-24`: `81.59 ns/op`, `0 B/op`, `0 allocs/op`; `BenchmarkAllowManyKeysParallel-24`: `58.59 ns/op`, `0 B/op`, `0 allocs/op`
- `slidingwindow`: `BenchmarkAllowSingleHotKeyParallel-24`: `77.67 ns/op`, `0 B/op`, `0 allocs/op`; `BenchmarkAllowManyKeysParallel-24`: `65.63 ns/op`, `0 B/op`, `0 allocs/op`
- `breaker`: `BenchmarkBreakerClosedAllowDone-24`: `25.02 ns/op`, `0 B/op`, `0 allocs/op`
- `overload`: `BenchmarkLimiterFastPath-24`: `67.00 ns/op`, `0 B/op`, `0 allocs/op`; `BenchmarkLimiterShed-24`: `21.03 ns/op`, `0 B/op`, `0 allocs/op`
- `middleware`: `BenchmarkAccessLogAll-24`: `3107 ns/op`, `2569 B/op`, `25 allocs/op`; `BenchmarkAccessLogErrorsAndSlowFastPath-24`: `1191 ns/op`, `1978 B/op`, `23 allocs/op`; `BenchmarkAccessLogOff-24`: `1204 ns/op`, `1978 B/op`, `23 allocs/op`

---

## 3. Profile Evidence Excerpts (`Full` Variant & Live `k6` Capture)

Profiles captured into `profiles/baseline/` (gitignored):
- Synthetic `Full` (`-benchtime=3s`, `510,434` iterations, `8543 ns/op`, `40,866 B/op`, `97 allocs/op`)
- Loopback `Full` (`-benchtime=3s`, `145,519` iterations, `23,309 ns/op`, `54,237 B/op`, `252 allocs/op`)
- Live `gateway.exe` + `mockbackend.exe` under `k6` (`400 RPS`, `loadtest/k6/profile_load.js`) via `./scripts/capture_profiles.sh` (`profiles/live/20261203-124159/`)

### Allocation Space (`synth_mem.pb.gz` — `20,333.92 MB` total)
```text
      flat  flat%   sum%        cum   cum%
16202.44MB 79.68% 79.68% 16202.44MB 79.68%  net/http/httputil.(*ReverseProxy).copyBuffer
 1122.34MB  5.52% 85.20%  1122.34MB  5.52%  net/http.(*Request).WithContext (partial-inline)
  439.13MB  2.16% 87.36%   439.13MB  2.16%  net/http.Header.Clone (partial-inline)
  285.56MB  1.40% 88.77%   352.06MB  1.73%  net/textproto.MIMEHeader.Set (inline)
  278.15MB  1.37% 90.13%   278.15MB  1.37%  slices.Grow[[]slog.Attr] (inline)
  205.01MB  1.01% 91.14%   205.01MB  1.01%  context.WithValue
  150.55MB  0.74% 91.88%   440.12MB  2.16%  net/http.(*Request).Clone
  136.03MB  0.67% 92.55% 19469.26MB 95.75%  internal/middleware.AccessLogWithOptions.func1.1
  135.02MB  0.66% 93.21%   135.02MB  0.66%  context.(*cancelCtx).propagateCancel
  114.51MB  0.56% 93.78%   114.51MB  0.56%  time.newTimer
```
*(In `loop_mem.pb.gz`, `copyBuffer` similarly accounts for **4.69 GB / 59.49%** of `7.89 GB`; in `live/allocs.pb.gz`, **178.98 MB / 67.40%** of `265.56 MB`.)*

### Allocation Object Counts (`synth_mem.pb.gz` — `51,805,404` objects total)
```text
      flat  flat%   sum%        cum   cum%
   7638205 14.74% 14.74%   11777959 22.74%  net/textproto.MIMEHeader.Set (inline)
   5188346 10.02% 24.76%    5188346 10.02%  net/textproto.canonicalMIMEHeaderKey
   4478495  8.64% 33.40%    4478495  8.64%  context.WithValue
   3677689  7.10% 40.50%    3677689  7.10%  net/http.(*Request).WithContext (partial-inline)
   3283195  6.34% 46.84%    3283195  6.34%  net/http.Header.Clone (partial-inline)
   1902007  3.67% 50.51%   22101547 42.66%  net/http/httputil.(*ReverseProxy).ServeHTTP
   1551872  3.00% 53.51%    2057489  3.97%  context.WithDeadlineCause
   1540124  2.97% 56.48%    8331581 16.08%  internal/proxy.(*AttemptTimeoutTransport).RoundTrip
   1332604  2.57% 59.05%   49570441 95.69%  internal/server...RequestIDWithLogger.func3.func4
   1261606  2.44% 61.49%    1261606  2.44%  encoding/hex.EncodeToString (inline)
   1083999  2.09% 67.94%    1083999  2.09%  context.(*cancelCtx).propagateCancel
   1072095  2.07% 70.01%    1072095  2.07%  time.newTimer
    518478  1.00% 85.33%     518478  1.00%  net/http/httputil.(*ReverseProxy).copyBuffer
```

### CPU (`synth_cpu.pb.gz` `49.84s` / `loop_cpu.pb.gz` `54.93s`) & Mutex (`synth_mutex.pb.gz` `69.33s`)
- **`synth_cpu.pb.gz`:** `runtime.lock2` cum = **26.48s (53.13%)**, `runtime.semasleep` flat = **25.16s (50.48%)**, `runtime.mallocgc` cum = **12.15s (24.38%)**. Excluding runtime/testing: `RequestIDWithLogger` cum `17.53s (35.17%)`, `AccessLogWithOptions` cum `14.03s (28.15%)`, `ReverseProxy.copyBuffer` flat `3.37s` / cum `3.53s (7.08%)`, `net/textproto.MIMEHeader.Set` cum `2.63s (5.28%)`, `slog.(*Logger).logAttrs` cum `2.47s (4.96%)`, `net/textproto.CanonicalMIMEHeaderKey` cum `1.94s (3.89%)`.
- **`synth_mutex.pb.gz`:** **`60.83s (87.74%)`** in `runtime.unlock` caused primarily by:
  1. `runtime.(*mheap).allocSpan -> runtime.mallocgcLarge -> ReverseProxy.copyBuffer`: **24.64s (35.54%)** of all mutex delay!
  2. `runtime.gcstopm` / `sweep` runtime locks triggered by the 32 KiB/req churn: **~19.7s**.
  3. `crypto/rand.Read` lock inside `generateRequestID`: **0.83s (1.20%)**.
  *(Zero application `sync.Mutex` contention appeared in `Policy_10kKeys` across 64 tokenbucket shards or in `AccessLog`/`Router`/`Breaker`.)*
- **`loop_block.pb.gz` & `live/goroutine.pb.gz`:** Blocking is dominated by `selectgo` (`89.10%` in loopback client/server I/O loops). `live/goroutine.pb.gz` reported **51 goroutines total**: 37 idle HTTP keep-alive connection reader/writer goroutines (`bufio.(*Reader).Peek`), listener accept loops, `pprof.Index`/`goroutine` capture, `signal`, and 1 token-bucket janitor — **0 goroutine leaks**.

---

## 4. Ranked Bottleneck List & Proposed Optimizations

### Rank 1: `httputil.ReverseProxy` Unpooled 32 KiB `copyBuffer` Allocation
- **Evidence:** `79.68%` (`16,202.44 MB` / `32 KiB` per request) of all bytes allocated in `synth_mem`, `59.49%` (`4.69 GB`) in `loop_mem`, `67.40%` in live `allocs.pb.gz`, `35.54%` (`24.64s`) of `mheap` runtime mutex contention in `synth_mutex`, and `6.76%` flat CPU (`3.37s`) in `synth_cpu`.
- **Hypothesis:** `httputil.ReverseProxy` allocates a fresh `make([]byte, 32*1024)` large heap object on every response when `BufferPool` is nil, forcing `mallocgcLarge -> mheap.allocSpan` locking across cores and rapid GC cycles.
- **Proposed Change:** Wire a `sync.Pool`-backed `httputil.BufferPool` (`internal/proxy/proxy.go`) returning `*[]byte` of capacity/length `32*1024` (pointer stored in `sync.Pool` so `Put` allocates 0 interface box bytes; `Get` resets length `b = b[:cap(b)]`).
- **Expected Effect:** Eliminates ~`32,768 B/op` (`~80%` Synthetic allocation drop, `~60%` Loopback allocation drop), sharply reducing `mheap` lock contention and GC CPU share.
- **Risk / Complexity:** Very low (~15 lines). `io.CopyBuffer` strictly overwrites bytes read before writing, and a dedicated test can verify reused slices never bleed across responses.

### Rank 2: Eager `slog.Logger.With` Allocation & Extra Context/Request Copies in `RequestIDWithLogger`
- **Evidence:** `RequestIDWithLogger` (`internal/middleware/requestid.go`) accounts for `17.53s` cum CPU (`35.17%`), of which **~`3.50s` (`7.0%` of Synthetic CPU)** is outside `AccessLog`, plus **`4,013,467` objects (`7.75%` of all objects) and `~420 MB`** inside `baseLogger.With(slog.String("request_id", id))` -> `slog.(*JSONHandler).WithAttrs` -> `slices.Grow`! Only ~`0.1%` of `200 OK` requests ever call `logging.FromContext` for error/debug logs.
- **Hypothesis:** Pre-formatting a cloned `slog.Logger` + `JSONHandler` per request eagerly pays `WithAttrs` + `slices.Grow` + an extra `context.WithValue` on every healthy request even when no component log ever fires.
- **Proposed Change:** Store a lightweight value (or resolve lazily inside `logging.FromContext` using the request context's existing base logger + `request_id`, or one shared carrier struct with `request_id` and `baseLogger`) so **`baseLogger.With("request_id", id)` is called ONLY lazily on an error/debug log path**, never on fast 200 OK requests!
- **Expected Effect:** Removes `~7%` of objects (~`7` allocs/op in `Full`) and `slog.WithAttrs` CPU/alloc churn on every request.
- **Risk / Complexity:** Low. Preserves 100% identical JSON log fields when `logging.FromContext` runs.

### Rank 3: Fast, Non-Contended Request ID Generation & Stack Hex Formatting (`requestid.go`)
- **Evidence:** `generateRequestID()` calls `crypto/rand.Read` (holding internal FIPS DRBG mutex: `0.83s` / `1.20%` in `synth_mutex`) and `hex.EncodeToString` (`1,261,606` heap string allocs = `2.44%` of all objects).
- **Hypothesis:** Per-request OS/DRBG lock + heap slice-to-string hex allocation can be avoided without sacrificing uniqueness or non-predictability. *(Note: `X-Request-ID` is a correlation identifier, not an authentication secret.)*
- **Proposed Change:** Derive a 16-byte process-random prefix/seed via `crypto/rand` at startup and use a lock-free atomic sequence mixed with SplitMix64 (or per-caller stack `[32]byte` encoding into `string`), preserving 32-char lowercase hex format cleanly.
- **Expected Effect:** Eliminates `crypto/rand` lock contention and 1 allocation/op cleanly.
- **Risk / Complexity:** Low (~20 lines); verify zero collisions across 64 concurrent goroutines + unique process prefixes across instances.

### Rank 4: Pre-Computed Policy Client Hash & Pre-Canonicalized `RateLimit-*` Headers
- **Evidence:** `policy.Identify` (`1,064,986` objects = `2.06%`) calls `ClientID.Hash()` (`sha256` + `hex.EncodeToString` on static `entry.Label`, `671,764` objects = `1.30%`) and `r.Header.Values(APIKeyHeader)` (`393,222` slice allocs = `0.76%`). Meanwhile, `net/textproto.MIMEHeader.Set` + `canonicalMIMEHeaderKey` (`7.64M` + `5.19M` objects = `24.76%` across Go `http` + our middleware) + `strconv.Itoa`/`FormatInt` (`1.11M` objects) allocate on every request writing `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, and `X-Request-ID`.
- **Proposed Change:**
  1. Precompute `APIKeyEntry.ClientHash` once during `policy.NewRegistry` / `Snapshot` compilation (zero SHA-256 + hex per API-key request), and look up `r.Header[canonicalAPIKeyHeader]` directly.
  2. Pre-canonicalize our fixed response header keys (`hdrRateLimitLimit`, `hdrRateLimitRemaining`, `hdrRateLimitReset`, `hdrRequestID`) at init and write directly to `h[key] = ...` (or small `Header` pool/slice reuse) with `strconv.AppendInt` / pre-cached small ints to bypass `CanonicalMIMEHeaderKey` string allocation.
- **Expected Effect:** Cuts ~`4–6` heap objects/op and removes SHA-256 per API-key request.
- **Risk / Complexity:** Low (`textproto.CanonicalMIMEHeaderKey` applied once at init preserves exact wire header casing invariants).

### Rank 5: Redundant Context / `http.Request` Shallow Copies & `AttemptTimeoutTransport` Closures
- **Evidence:** `net/http.(*Request).WithContext` = **`3,677,689` objects / `1,122.34 MB` (`5.52%` bytes)** and `context.WithValue` = **`4,478,495` objects (`8.64%`)**. `AttemptTimeoutTransport.RoundTrip` = **`8,331,581` objects (`16.08%` of all objects, `754.15 MB`)** from `context.WithCancelCause`, `time.AfterFunc` + timer, `cancelOnCloseBody` + closure `func() { cancelAttempt(nil) }`, and `req.WithContext(attemptCtx)`. Additionally:
  - `Proxy.ServeHTTP` calls BOTH `upstream.WithInstance` AND `WithAttempt` (2 `context.WithValue`s), and `RetryTransport.RoundTrip` immediately allocates another `AttemptState` and calls `WithAttempt` + `attemptReq.WithContext(attCtx)` even on attempt 1 when no retry happens.
  - `Router.ServeHTTP` always performs `urlCopy := *r.URL` + `r.WithContext(...)` even when `m.CleanedPath == r.URL.Path`.
- **Proposed Change:**
  1. Avoid `WithAttempt` + `WithContext` allocation on `RetryTransport` attempt 1 when `firstAtt` already carries the target state (update in place since `RetryTransport` runs synchronously on the request goroutine!), and derive `Attempt` / `Instance` cleanly from one context value (`upstream.FromContext` reading `Attempt` or unified lookup).
  2. Skip `urlCopy` in `Router.ServeHTTP` when `m.CleanedPath == r.URL.Path`.
  3. Embed context/body fields directly inside `cancelOnCloseBody` (using a method pointer / concrete type without closure wrapper) to eliminate closure alloc on every `RoundTrip`.
- **Expected Effect:** Cuts ~`4–6` objects and `~700+ bytes/op`.
- **Risk / Complexity:** Medium; must preserve synchronous concurrency guarantees and retry attempt isolation (`attempt >= 2` clones `req` cleanly).

---

## 5. Checked & Rejected Hypotheses

The following hypotheses from initial checklist inspection are **dropped** because profile evidence shows negligible impact on the `Full` fast path:
- **Circuit Breaker & Overload Mutex Contention (`breaker`, `overload`):** Microbenchmarks measured `25.02 ns/op (0 allocs)` and `67.00 ns/op (0 allocs)`; < `0.5%` in `synth_cpu` and absent from `synth_mutex` lock contention (sharded token bucket only contended artificially in `Policy_HotKey`, still `81.59 ns/op`).
- **Prometheus Label Resolution (`internal/metrics`):** Accounted for only `2,731` objects (`0.0053%` of total objects in `synth_mem`).
- **Route Prefix Matching (`matcher.go`):** Negligible CPU compared to context/request cloning.
- **JSON Error Body Encoding:** Not invoked on healthy requests.
- **GC (`GOGC` / `GOMEMLIMIT`) First:** Deferring runtime GC tuning to Phase E until after eliminating `copyBuffer` 32 KiB churn gives valid post-optimization heap sizing.
