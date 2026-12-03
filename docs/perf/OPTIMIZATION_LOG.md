# Module 16 Optimization Log

All optimization steps follow a strict **one-change-at-a-time** discipline tested against `go test -race` and compared with `benchstat` across `-count=10` runs.

> **Benchmarking Methodology Note (Balanced Windows Laptop):** Because the development host (`13th Gen Intel(R) Core(TM) i7-13700HX`, 24 logical CPUs) runs under Windows `Balanced` power management with hybrid P/E cores, sustained non-interleaved runs experience frequency scaling and OS scheduler jitter (`GatewayLoopback/Direct-24`—which executes zero gateway code—drifted from `10.78µs` in [baseline/bench.txt](baseline/bench.txt) to `89.58µs ± 88%` in [after.txt](after.txt), `+731.31%`). Therefore, **each Phase D step (`D1`–`D5`) and the final end-to-end summary ([benchstat_interleaved.txt](benchstat_interleaved.txt)) were evaluated with 10-round interleaved A/B runs** alternating baseline and candidate binaries inside the same thermal window, alongside full non-interleaved matrix capture ([after.txt](after.txt), [benchstat_final.txt](benchstat_final.txt)).

---

## Judgement Rule

A candidate change is **KEPT** only if it passes `go test -race ./...` and yields a statistically supported (`p < 0.05` on target benchmarks) and material improvement (`>= ~2%` gain vs noise and complexity) without relaxing any timeout, limit, validation, or security invariant. Otherwise it is **REVERTED** and recorded here.

---

## Step-by-Step Ledger

### D1a — `httputil.BufferPool` with `clear(b)` on `Get` and `Put` — **REJECTED**

- **Target (Rank 1, ~79% baseline `B/op`):** `io.CopyBuffer` in `net/http/httputil.(*ReverseProxy).copyBuffer` allocated a fresh 32 KiB buffer per proxied response because `ReverseProxy.BufferPool` was nil.
- **Change tried:** Implemented `proxyBufferPool` (`sync.Pool` of `[]byte` length `32 KiB`) calling `clear(b)` on both `Get()` and `Put()`.
- **Measured result ([rejected_d1_clear.txt](rejected_d1_clear.txt) vs [baseline/bench.txt](baseline/bench.txt)):**
  - `B/op` dropped `-79.8%` on `Synthetic/Full` (`~40 KiB -> ~8.2 KiB`).
  - However, zeroing 64 KiB of heap memory per request (`clear` on `Get` + `Put`) inflated `sec/op` to `24–28µs` on `Synthetic/Full` and `190–241µs` on `Loopback/Full` (3–9× slower than baseline when not offset by buffer reuse).
- **Decision:** **REVERTED `clear(b)`**, since `io.CopyBuffer` only reads the exact `nr` bytes filled by `src.Read(buf)` and writes `buf[:nr]`, making unconditional zeroing of the entire 32 KiB buffer redundant for correctness while still enforcing length/capacity restoration (`b[:proxyCopyBufferSize]`) in `Get()`/`Put()`. Added end-to-end non-leakage regression test `TestProxyBufferPoolResetAndNoHTTPResponseLeakage` in `internal/proxy/bufferpool_test.go`.

### D1b — `httputil.BufferPool` without `clear(b)` (`internal/proxy/proxy.go`) — **KEPT**

- **Hypothesis:** Restoring exact slice length (`b[:proxyCopyBufferSize]`) and ignoring foreign undersized slices on `Put` removes 32 KiB response copy allocations per request without paying 64 KiB memset latency.
- **Verification:** `go test -race ./internal/proxy/...` PASS.
- **Interleaved A/B (`benchstat d1_ab_base.txt d1_ab_cand.txt`, n=10):**
  - `GatewaySynthetic/ProxyOnly-24`: `10.591µ -> 2.340µ (-77.90%, p=0.000)`, `39.184KiB -> 7.497KiB (-80.87%, p=0.000)`
  - `GatewaySynthetic/Full-24`: `8.628µ -> 2.665µ (-69.12%, p=0.000)`, `40.031KiB -> 7.954KiB (-80.13%, p=0.000)`, `98 -> 97 allocs/op (-1.02%)`
  - `GatewayLoopback/ProxyOnly-24`: `37.03µ -> 21.90µ (-40.84%, p=0.002)`, `54.61KiB -> 22.68KiB (-58.47%, p=0.000)`, `233 -> 229 allocs/op`
  - `GatewayLoopback/Full-24`: `265.7µ -> 178.6µ (-32.76%, p=0.029)`, `53.86KiB -> 22.62KiB (-58.01%, p=0.000)`
  - Geomean across tested variants: **`-59.41% sec/op`**, **`-71.47% B/op`**.
- **Decision:** **KEPT.**

---

### D2a — `logging.NewLazyContext` *before* deferring `ratelimit.go` lookup — **REJECTED (superseded)**

- **Target (Rank 2):** Eager `baseLogger.With(slog.String("request_id", id))` inside `RequestIDWithLogger` (`internal/middleware/requestid.go`) cloned `slog.Handler` and formatted attrs on every request even on clean happy paths where no component logger is invoked.
- **Problem found:** An initial attempt that added `lazyCtxKey{}` without moving `reqLogger := logging.FromContext(r.Context(), logger)` out of the unconditional top of `RateLimitWithObserver` (`internal/middleware/ratelimit.go`) caused `FromContext` to resolve immediately on every request, net increasing `allocs/op` (`97 -> 98` on `Full`).
- **Decision:** Reverted and redesigned cleanly in D2b.

### D2b — Lazy Request-ID Logger + Deferred Error-Path Resolution — **KEPT**

- **Hypothesis:** Attaching `lazyLogger{base, requestID}` once via `logging.NewLazyContext` (`internal/logging/context.go`) and resolving `logging.FromContext` only inside error/shed/retry paths (including moving `ratelimit.go` resolution into its error branches) eliminates `slog.Handler` cloning on normal requests while keeping `HasContext` and `"request_id"` fidelity intact (`sync.Once` memoized for repeated `FromContext` calls).
- **Verification:** `go test -race ./internal/logging/... ./internal/middleware/...` PASS (extended `TestContextHelpers` in `internal/logging/accesslog_test.go`).
- **Interleaved A/B (`benchstat d2_ab_base.txt d2_ab_cand.txt`, n=10):**
  - `GatewaySynthetic/ProxyOnly-24`: `2.360µ -> 2.042µ (-13.48%, p=0.000)`, `7.517KiB -> 7.052KiB (-6.19%)`, **`84 -> 78 allocs/op (-7.14%, p=0.000)`**
  - `GatewaySynthetic/Full-24`: `2.637µ -> 2.337µ (-11.40%, p=0.000)`, `7.931KiB -> 7.533KiB (-5.02%)`, **`97 -> 91 allocs/op (-6.19%, p=0.000)`**
  - `GatewayLoopback/ProxyOnly-24`: `228 -> 222 allocs/op (-2.63%, p=0.000)`, `22.05KiB -> 20.56KiB (-6.76%, p=0.001)`
  - `GatewayLoopback/Full-24`: `258 -> 252 allocs/op (-2.33%, p=0.000)`
- **Decision:** **KEPT.**

---

### D3 — Lock-Free Request ID Generation (`internal/middleware/requestid.go`) — **KEPT**

- **Target (Rank 3):** Per-request `crypto/rand.Read` acquired the global FIPS DRBG mutex under 24-goroutine contention (showing `5.77s` mutex delay post-D1).
- **Hypothesis:** Initialize a 64-bit random process prefix (`reqIDPrefix`, 16 hex chars) + 64-bit random salt (`reqIDSalt`) once at startup from `crypto/rand.Read`, then generate unique per-request IDs lock-free using `reqIDSeq.Add(1) ^ reqIDSalt` passed through the bijective SplitMix64 finalizer into a stack `[32]byte` hex buffer. Format remains a unique 32-char lowercase hex string matching `[0-9a-f]{32}`.
- **Verification:** `go test -race ./internal/middleware/...` PASS, including new 64-goroutine × 1,000-ID `TestRequestIDConcurrentUniqueness` in `internal/middleware/middleware_test.go`.
- **Interleaved A/B (`benchstat d3_ab_base.txt d3_ab_cand.txt`, n=10):**
  - `GatewaySynthetic/ProxyOnly-24`: `2.077µ -> 1.846µ (-11.12%, p=0.000)`
  - `GatewaySynthetic/Full-24`: `2.482µ -> 2.114µ (-14.81%, p=0.000)`
  - Geomean across tested variants: **`-18.57% sec/op`**.
- **Decision:** **KEPT.**

---

### D4 — Precomputed `APIKeyEntry.ClientHash` & Canonical Header Keys — **KEPT**

- **Target (Rank 4):** On every API-key request, `policy.Identify` called `r.Header.Values("X-API-Key")` (canonicalizing key + cloning string slice) and recomputed `sha256(key:<label>)` + hex encoding via `ClientID.Hash()`, while `middleware` (`requestid.go`, `ratelimit.go`) called `CanonicalMIMEHeaderKey` repeatedly for `X-Request-Id` and `Ratelimit-*`.
- **Hypothesis:** Precompute `APIKeyEntry.ClientHash` once during `ParseAPIKey`, look up `r.Header[canonicalAPIKeyHeader]` into a stack `[256]byte` SHA-256 buffer, and read/write canonicalized header map keys directly (`"X-Request-Id"`, `"Ratelimit-Limit"`, `"Ratelimit-Remaining"`, `"Ratelimit-Reset"`).
- **Verification:** `go test -race ./internal/ratelimit/... ./internal/middleware/...` PASS (tightened `TestIdentify` in `internal/ratelimit/policy/policy_test.go` to verify `entry.ClientHash`).
- **Interleaved A/B (`benchstat d4_ab_base.txt d4_ab_cand.txt`, n=10):**
  - `GatewaySynthetic/Policy_HotKey-24`: `1.923µ -> 1.747µ (-9.20%, p=0.011)`, `7.210KiB -> 6.967KiB (-3.38%)`, **`90 -> 82 allocs/op (-8.89%, p=0.000)`**
  - `GatewaySynthetic/Policy_10kKeys-24`: `7.087KiB -> 6.886KiB (-2.84%)`, **`90 -> 82 allocs/op (-8.89%, p=0.000)`**
  - `GatewaySynthetic/ProxyOnly-24`: **`78 -> 74 allocs/op (-5.13%, p=0.000)`**
  - `GatewaySynthetic/Full-24`: **`91 -> 84 allocs/op (-7.69%, p=0.000)`**, `7.738KiB -> 7.610KiB (-1.65%)`
  - `GatewayLoopback/Policy_HotKey-24`: `275.4µ -> 244.6µ (-11.18%, p=0.019)`, `249 -> 241 allocs/op (-3.21%)`
  - `GatewayLoopback/Full-24`: `253 -> 244 allocs/op (-3.56%, p=0.000)`, `23.86KiB -> 23.03KiB (-3.46%, p=0.015)`
- **Decision:** **KEPT.**

---

### D5 — Clean-Path URL Copy Skip, Attempt-1 Context Reuse, & Direct Cancel Func — **KEPT**

- **Target (Rank 5):** Three low-risk allocation sites seen in `alloc_objects`:
  1. `Router.ServeHTTP` (`internal/router/snapshot.go`) cloned `*r.URL` unconditionally even when `m.CleanedPath == r.URL.Path && r.URL.RawPath == ""`.
  2. `RetryTransport.RoundTrip` (`internal/proxy/retry.go`) wrapped `attemptReq` with a duplicate `WithAttempt(&AttemptState{...})` on attempt `1` even when `Proxy.ServeHTTP` already populated it.
  3. `AttemptTimeoutTransport.RoundTrip` (`internal/proxy/attempt_timeout.go`) wrapped `cancelAttempt` in a closure `func() { cancelAttempt(nil) }` inside `cancelOnCloseBody`.
- **Verification:** `go test -race ./internal/router/... ./internal/proxy/...` PASS.
- **Interleaved A/B (`benchstat d5_ab_base.txt d5_ab_cand.txt`, n=10):**
  - `GatewaySynthetic/ProxyOnly-24`: `7.103KiB -> 6.449KiB (-9.20%, p=0.000)`, `74 -> 69 allocs/op (-6.76%, p=0.000)`
  - `GatewaySynthetic/BreakerAndRetry-24`: `6.960KiB -> 6.290KiB (-9.64%, p=0.000)`, `74 -> 69 allocs/op (-6.76%, p=0.000)`
  - `GatewaySynthetic/Full-24`: `7.542KiB -> 6.927KiB (-8.15%, p=0.000)`, `83 -> 78 allocs/op (-6.02%, p=0.000)`
  - `GatewayLoopback/Full-24`: `21.10KiB -> 20.50KiB (-2.81%, p=0.009)`, `238 -> 233 allocs/op (-2.10%, p=0.002)`
  - Geomean across tested variants: **`-6.33% B/op`**, **`-4.35% allocs/op`**, `-7.12% sec/op`.
- **Decision:** **KEPT.**

---

## Cumulative Before/After Summary (`81e8957` -> Final)

Interleaved 10-round full matrix comparison ([benchstat_interleaved.txt](benchstat_interleaved.txt)):
- **Synthetic `Full`:** `39.74µ -> 19.78µ` (**`-50.23%`** latency, `p=0.000`), `40.031 KiB -> 7.044 KiB` (**`-82.40%` `B/op`**), `98.5 -> 78.5 allocs/op` (**`-20.30%`**)
- **Synthetic `Policy_HotKey`:** `18.106µ -> 2.329µ` (**`-87.14%`**), `39.361 KiB -> 6.650 KiB` (**`-83.10%`**), `96 -> 77 allocs/op` (**`-19.79%`**)
- **Synthetic `ProxyOnly`:** `16.230µ -> 4.420µ` (**`-72.77%`**), `39.114 KiB -> 6.417 KiB` (**`-83.59%`**), `84 -> 69 allocs/op` (**`-17.86%`**)
- **Loopback `Full`:** `346.7µ -> 254.3µ` (**`-26.67%`**, `p=0.007`), `55.79 KiB -> 23.18 KiB` (**`-58.46%`**), `263.0 -> 239.0 allocs/op` (**`-9.13%`**)
- **Overall geomean (15 benchmarks):** **`-46.99% sec/op`**, **`-71.29% B/op`**, **`-12.84% allocs/op`**.

Deterministic single-goroutine allocation regression guard ([allocs_test.go](../../test/bench/allocs_test.go)):
- `TestGatewayFullAllocsPerRun`: **`76.0 allocs/op`** non-race (ceiling `80`), **`82.0 allocs/op`** under `-race` (ceiling `88`).

Stopped Phase D after D5 because remaining `alloc_objects` in synthetic `Full` (`net/textproto.MIMEHeader.Set` in response recorder/headers, `context.WithValue` / `Request.WithContext`, `net/http/httputil.(*ReverseProxy).ServeHTTP` internals, `context.WithDeadlineCause`, and benchmark synthetic transport) reside primarily inside Go stdlib HTTP plumbing rather than gateway allocations.
