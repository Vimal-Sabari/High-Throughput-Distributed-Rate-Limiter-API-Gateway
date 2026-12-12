# Benchmarks & Performance Optimization Report

This document summarizes the Module 16 benchmark methodology, baseline-to-post-optimization measurements (`benchstat`), top remaining allocation sites, and hardware/environment caveats. Module 17 will extend this document with full k6 stress and chaos test results.

---

## 1. Benchmark Architecture (`test/bench`)

`app.BuildHandler(cfg, HandlerDeps)` (`internal/app/app.go`) isolates request-path wiring cleanly from TCP listener bind/shutdown so `test/bench` measures both:

1. **`BenchmarkGatewaySynthetic`** (`test/bench/harness_test.go`): Sends requests directly into the full gateway `http.Handler` chain with an in-memory `syntheticTransport` (zero-alloc `200 OK` response) and a stack-resettable `discardResponseWriter`. Removes kernel TCP loopback noise to expose exact gateway CPU and allocation overhead across 7 progressive feature toggles:
   - `ProxyOnly` (router + reverse proxy only)
   - `Policy_HotKey` (`+` single hot API key rate limit)
   - `Policy_10kKeys` (`+` rotating across `10,000` SHA-256 keys)
   - `Metrics` (`+` Prometheus request/attempt observers)
   - `AccessLog` (`+` structured JSON access log to `io.Discard`)
   - `BreakerAndRetry` (`+` circuit breaker + retry transport enabled)
   - `Full` (all middlewares + bulkhead + overload caps enabled)
2. **`BenchmarkGatewayLoopback`**: Exercises an end-to-end HTTP client against the gateway proxying over local TCP loopback to an `httptest.Server` (`Direct` baseline + the same 7 variants).

### Reproducing Locally

```sh
make bench-tools     # Install pinned benchstat once
make bench           # go test -run=^$ -bench=. -benchmem -count=10 ./test/bench/...
make bench-compare   # benchstat docs/perf/baseline/bench.txt docs/perf/after.txt
go test -v ./test/bench   # Runs TestGatewayFullAllocsPerRun allocation regression guard
```

---

## 2. Measurement Environment & Thermal Caveat

- **Host CPU:** `13th Gen Intel(R) Core(TM) i7-13700HX` (`24` logical CPUs, `GOMAXPROCS=24`, Go `1.26.0`, `windows/amd64`)
- **Power Plan:** Windows `Balanced` (`Power Scheme GUID: 381b4222-f694-41f0-9685-ff5bb260df2e`)
- **Critical Variance Finding:** On hybrid P/E-core laptops under `Balanced` power management, long non-interleaved `-count=10` sweeps experience thermal frequency throttling and scheduler migration (`runtime.semasleep` + `osyield`): in the standalone [docs/perf/after.txt](perf/after.txt) sweep vs [docs/perf/baseline/bench.txt](perf/baseline/bench.txt) ([benchstat_final.txt](perf/benchstat_final.txt)), even `GatewayLoopback/Direct-24` (pure `httptest.Server` client with **zero gateway code**) jumped from `10.78µs` to `89.58µs ± 88%` (`+731.31%`).
  - Allocation bytes (`B/op`) and allocation counts (`allocs/op`) remain deterministic regardless of clock scaling (`Full` Synthetic: `39.885 KiB -> 6.872 KiB`, `-82.77%`; `97 -> 78 allocs/op`, `-19.59%`).
  - To measure true wall-clock `sec/op` without thermal bias, we also ran a **10-round interleaved A/B comparison** ([docs/perf/benchstat_interleaved.txt](perf/benchstat_interleaved.txt)) alternating the exact baseline commit `81e8957` binary and the final optimized binary inside the same thermal window.

---

## 3. Baseline vs. Optimized (`benchstat` Interleaved A/B, n=10)

Raw files: [docs/perf/final_ab_base.txt](perf/final_ab_base.txt), [docs/perf/final_ab_cand.txt](perf/final_ab_cand.txt), and [docs/perf/benchstat_interleaved.txt](perf/benchstat_interleaved.txt). Full optimization journal: [docs/perf/OPTIMIZATION_LOG.md](perf/OPTIMIZATION_LOG.md).

| Benchmark (`GOMAXPROCS=24`) | `sec/op` Base | `sec/op` Final | `sec/op` Delta | `B/op` Base | `B/op` Final | `B/op` Delta | `allocs` Base | `allocs` Final | `allocs` Delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `Synthetic/ProxyOnly` | `16.230µ` | `4.420µ` | **`-72.77%`** (`p=0.000`) | `39.114 KiB` | `6.417 KiB` | **`-83.59%`** | `84.0` | `69.0` | **`-17.86%`** |
| `Synthetic/Policy_HotKey` | `18.106µ` | `2.329µ` | **`-87.14%`** (`p=0.000`) | `39.361 KiB` | `6.650 KiB` | **`-83.10%`** | `96.0` | `77.0` | **`-19.79%`** |
| `Synthetic/Policy_10kKeys` | `10.100µ` | `2.503µ` | **`-75.22%`** (`p=0.003`) | `39.369 KiB` | `6.383 KiB` | **`-83.79%`** | `96.0` | `77.0` | **`-19.79%`** |
| `Synthetic/Metrics` | `27.72µ` | `13.26µ` | **`-52.16%`** (`p=0.035`) | `39.111 KiB` | `6.366 KiB` | **`-83.72%`** | `84.0` | `69.0` | **`-17.86%`** |
| `Synthetic/AccessLog` | `33.99µ` | `17.47µ` | **`-48.59%`** (`p=0.000`) | `39.526 KiB` | `6.733 KiB` | **`-82.97%`** | `86.0` | `70.0` | **`-18.60%`** |
| `Synthetic/BreakerAndRetry` | `34.08µ` | `16.10µ` | **`-52.77%`** (`p=0.000`) | `39.105 KiB` | `6.370 KiB` | **`-83.71%`** | `84.0` | `69.0` | **`-17.86%`** |
| `Synthetic/Full` | `39.74µ` | `19.78µ` | **`-50.23%`** (`p=0.000`) | `40.031 KiB` | `7.044 KiB` | **`-82.40%`** | `98.5` | `78.5` | **`-20.30%`** |
| `Loopback/Direct` *(control)* | `86.69µ` | `78.75µ` | `~` (`p=0.315`) | `6.715 KiB` | `6.731 KiB` | `~` (`p=0.617`) | `73.5` | `74.0` | `~` (`p=1.000`) |
| `Loopback/ProxyOnly` | `353.6µ` | `318.4µ` | `~` (`p=0.247`) | `54.56 KiB` | `22.55 KiB` | **`-58.67%`** | `237.0` | `216.5` | **`-8.65%`** |
| `Loopback/Policy_10kKeys` | `360.5µ` | `233.9µ` | **`-35.12%`** (`p=0.015`) | `54.21 KiB` | `21.88 KiB` | **`-59.65%`** | `256.0` | `235.5` | **`-8.01%`** |
| `Loopback/BreakerAndRetry` | `411.7µ` | `267.1µ` | **`-35.13%`** (`p=0.019`) | `54.07 KiB` | `22.08 KiB` | **`-59.16%`** | `235.5` | `217.0` | **`-7.86%`** |
| `Loopback/Full` | `346.7µ` | `254.3µ` | **`-26.67%`** (`p=0.007`) | `55.79 KiB` | `23.18 KiB` | **`-58.46%`** | `263.0` | `239.0` | **`-9.13%`** |
| **Geomean (all 15)** | **`90.87µ`** | **`48.17µ`** | **`-46.99%`** | **`40.81 KiB`** | **`11.71 KiB`** | **`-71.29%`** | **`141.8`** | **`123.6`** | **`-12.84%`** |

### Package Microbenchmarks (Module 16 Baseline, [microbench.txt](perf/baseline/microbench.txt))
- Token bucket (`internal/ratelimit/tokenbucket`): `58.59–81.59 ns/op`, `0 B/op`, `0 allocs/op`
- Sliding window log (`internal/ratelimit/slidingwindow`): `65.63–77.67 ns/op`, `0 B/op`, `0 allocs/op`
- Circuit breaker closed fast-path (`internal/breaker`): `25.02 ns/op`, `0 B/op`, `0 allocs/op`
- Overload limiter fast-path / shed (`internal/overload`): `67.00 ns/op` / `21.03 ns/op`, `0 B/op`, `0 allocs/op`

---

## 4. Post-Optimization Allocation Profile (`Synthetic/Full`)

Top `alloc_objects` (`profiles/after/synth_full_mem.pb.gz`, `-benchtime=3s`, `787,992` ops, `62,826,300` allocated objects):
1. `net/textproto.MIMEHeader.Set` (`12.66%` flat, `15.27%` cum) — response/header map mutations inside stdlib HTTP & proxy header copying
2. `context.WithValue` (`8.80%`) & `net/http.(*Request).WithContext` (`7.79%`) — per-middleware `context.WithValue` chain (request ID, logger, `reqinfo`, route match, upstream instance, attempt state)
3. `net/http.Header.Clone` (`7.12%`) — header isolation copies in `RequestID` and `ReverseProxy`
4. `net/http/httputil.(*ReverseProxy).ServeHTTP` (`4.72%` flat, `47.75%` cum) — stdlib reverse-proxy request cloning and `RoundTrip` framing (the baseline `32 KiB` `copyBuffer` allocation is completely gone)
5. `context.WithDeadlineCause` / `time.newTimer` (`~6.34%` combined) — per-request `Route.Timeout` and per-attempt `AttemptTimeoutTransport` timers

Deterministic guard in [test/bench/allocs_test.go](../test/bench/allocs_test.go): **`76.0 allocs/op`** non-race (ceiling `80`) and **`82.0 allocs/op`** under `-race` (ceiling `88`).

---

## 5. Known Limitations & Measurement Boundaries

- **Laptop hardware vs. production servers:** Numbers measured on a Windows 11 laptop (`Balanced` power plan) with hybrid P/E cores reflect relative before/after software efficiency (`-71.3%` `B/op`, `-12.8%` `allocs/op`, `-47%` interleaved geomean latency) and must not be extrapolated to Linux bare-metal / VM server capacity targets.
- **Synthetic vs. real network & Redis:** `BenchmarkGatewaySynthetic` omits TCP sockets, TLS handshakes, and backend think time; local host lacked a running Redis server (`GATEWAY_TEST_REDIS_ADDR` unset -> `Full_Redis` skipped), Docker Desktop (`quotacheck` live stack skipped), and Graphviz `dot` (SVG `pprof` graphs unavailable locally).
- **Single-node scope:** Multi-host network jitter, tail queueing under external open-loop load, and Redis client replacement (`go-redis/v9` vs pipelined/RESP3 `rueidis`) remain outside Module 16's implementation scope and will be benchmarked under Module 17+.

---

## 6. Load & Stress Testing Results (Module 17 — Generated)

See [docs/LOADTEST.md](LOADTEST.md) for methodology, validity rules, error-rate definitions, and threats to validity. Tables below are generated deterministically by `cmd/benchreport`.

### Run Summary Matrix

<!-- benchreport:begin id=runs -->
*Pending Stage 3 execution (run `make loadtest-report` after Stage 2 calibration & Stage 3 matrix runs).*
<!-- benchreport:end -->

### Gateway-Added Latency (`DIRECT` vs. `GATEWAY` Percentile Shifts)

<!-- benchreport:begin id=shifts -->
*Pending Stage 3 interleaved S1 runs (run `make loadtest-report` after Stage 3 completion).*
<!-- benchreport:end -->

### Scenario Deep-Dives (S2–S7)

<!-- benchreport:begin id=scenarios -->
*Pending Stage 3 S2–S7 runs (run `make loadtest-report` after Stage 3 completion).*
<!-- benchreport:end -->

### Experimental targets from the project brief: 25,000 RPS and p99 gateway overhead under 1.8 ms

*Pending Stage 2/3 measurements under the documented single-host Compose constraints.*

