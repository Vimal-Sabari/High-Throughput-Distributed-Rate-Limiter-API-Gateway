# Go Profiling, Runtime Analysis, and Production Capture Workflow

This guide documents how to enable `pprof` safely on the isolated admin listener, capture reproducible CPU/memory/trace profiles, interpret `GODEBUG=gctrace=1` and `GOGC`/`GOMEMLIMIT` behavior on Go `1.26.0`, and reproduce benchmark comparisons.

---

## 1. Opt-In `pprof` Configuration & Safety Controls

Profiling handlers are **never registered on `http.DefaultServeMux`** or on the public gateway listener (requests to `/debug/pprof/...` on the public port return `404 no_route`). They mount onto the dedicated admin `http.ServeMux` (`internal/admin/server.go`) only when explicitly enabled.

| Env Variable | Default | Validation / Constraint | Effect |
| --- | --- | --- | --- |
| `GATEWAY_PPROF_ENABLED` | `false` | Boolean; requires non-empty `GATEWAY_ADMIN_ADDR` | Mounts `/debug/pprof/` endpoints on admin listener and logs a startup `WARN`. Raises admin `WriteTimeout` from `15s` to `75s`. |
| `GATEWAY_PPROF_MUTEX_FRACTION` | `0` | Integer `>= 0` | Calls `runtime.SetMutexProfileFraction(n)` at startup (`0` = disabled; e.g., `5` samples 1/5 contention events). |
| `GATEWAY_PPROF_BLOCK_RATE` | `0` | Integer `>= 0` | Calls `runtime.SetBlockProfileRate(n)` in nanoseconds at startup (`0` = disabled; e.g., `1000000` = 1 ms). |

### Admin Endpoints & Guardrails (`internal/admin/server.go`)
- Registered routes when enabled: `/debug/pprof/`, `/debug/pprof/cmdline`, `/debug/pprof/symbol`, `/debug/pprof/profile`, `/debug/pprof/trace`, `/debug/pprof/heap`, `/debug/pprof/allocs`, `/debug/pprof/goroutine`, `/debug/pprof/mutex`, `/debug/pprof/block`, `/debug/pprof/threadcreate`.
- **Duration cap:** Requests to `/debug/pprof/profile`, `/debug/pprof/trace`, or handlers passing `?seconds=...` validate `seconds` is in `(0, 60]` (`MaxPprofSeconds = 60`), returning `400 Bad Request` otherwise.
- **Single-flight capture guard:** At most one concurrent heavy capture runs at a time; overlapping capture requests return `429 Too Many Requests` (`capture already in progress`).

---

## 2. Capturing Live Profiles Under Controlled Load

### One-Command Capture (`scripts/capture_profiles.sh`)

```sh
# 1. Start mock backend and gateway with pprof enabled (isolated admin listener):
GATEWAY_PPROF_ENABLED=true GATEWAY_ADMIN_ADDR=127.0.0.1:9102 \
  GATEWAY_PPROF_MUTEX_FRACTION=5 GATEWAY_PPROF_BLOCK_RATE=1000000 \
  ./bin/gateway

# 2. Drive constant arrival rate for profile capture ONLY (not a stress benchmark):
PROFILE_RPS=500 PROFILE_DURATION=35s TARGET_URL=http://127.0.0.1:8080/api/items \
  k6 run loadtest/k6/profile_load.js

# 3. Capture environment metadata + CPU/trace/heap/allocs/goroutine/mutex/block/metrics:
./scripts/capture_profiles.sh http://127.0.0.1:9102 30 profiles
```

Raw profiles write under `profiles/<timestamp>/` (gitignored via `.gitignore`). Do not commit raw `.pb.gz` / `trace.out` artifacts larger than 1 MiB.

### Benchmark Profiling Commands

```sh
# Install pinned benchstat tool (not added to go.mod):
make bench-tools   # golang.org/x/perf/cmd/benchstat@v0.0.0-20261117185222-4febdb082b2c

# Capture CPU + heap/alloc profiles for Synthetic or Loopback Full variant:
go test -run='^$' -bench='^BenchmarkGatewaySynthetic/Full$' -benchmem -benchtime=3s \
  -cpuprofile=profiles/after/synth_full_cpu.pb.gz \
  -memprofile=profiles/after/synth_full_mem.pb.gz ./test/bench/...

# Analyze interactively or via top tables (Windows host lacks Graphviz dot for SVG callgraphs):
go tool pprof -top -nodecount=15 profiles/after/synth_full_cpu.pb.gz
go tool pprof -top -alloc_objects -nodecount=15 profiles/after/synth_full_mem.pb.gz
go tool pprof -http=:0 profiles/after/synth_full_cpu.pb.gz
```

---

## 3. Reading `GODEBUG=gctrace=1` Output

Sample trace captured during `BenchmarkGatewayLoopback/Full` (`GOMAXPROCS=24`, default `GOGC=100`, `GOMEMLIMIT` unset; raw log: [docs/perf/gctrace_loopback_full.txt](perf/gctrace_loopback_full.txt)):

```text
gc 385 @27.682s 5%: 4.2+13+0 ms clock, 102+5.1/53/1.4+0 ms cpu, 18->19->9 MB, 19 MB goal, 0 MB stacks, 0 MB globals, 24 P
```

Field-by-field interpretation:
- `gc 385 @27.682s 5%`: GC cycle `#385`, `27.682s` since process start, using `5%` of total CPU time since startup.
- `4.2+13+0 ms clock`: Wall-clock phases — `4.2 ms` stop-the-world (STW) sweep termination, `13 ms` concurrent mark/scan, `0 ms` STW mark termination.
- `102+5.1/53/1.4+0 ms cpu`: Total CPU time across all `24 P` — `102 ms` first STW, concurrent mark split into `5.1 ms` mutator mark assists / `53 ms` dedicated background GC workers / `1.4 ms` idle mark workers, `0 ms` final STW.
- `18->19->9 MB, 19 MB goal`: Heap was `18 MB` before GC, reached `19 MB` when GC completed, left **`9 MB` live heap** after sweep, with next GC trigger target at `19 MB` (`~2x` live heap under `GOGC=100`).
- `0 MB stacks, 0 MB globals, 24 P`: Stack and global root scan sizes plus `GOMAXPROCS=24`.

---

## 4. Measured `GOGC` & `GOMEMLIMIT` Tradeoffs (`GatewayLoopback/Full`)

Measured on `BenchmarkGatewayLoopback/Full` (`-benchtime=2s -count=3`, `GOMAXPROCS=24`, Windows `Balanced` plan; Peak RSS sampled every `50 ms` via `WorkingSet64`, GC count and max STW clock sum extracted from `GODEBUG=gctrace=1`; raw outputs in [docs/perf/phase_e_gc_tuning.txt](perf/phase_e_gc_tuning.txt)):

> **Caveat on tail proxy:** `mean_ns`/`max_ns` across `3` benchmark sub-runs and `max_stw_ms` inside an in-process `httptest` benchmark are **weak proxies** for production p99 client latency because Windows scheduler jitter, thermal throttling, and in-process transport noise dominate sub-millisecond tail behavior. True end-to-end tail latency requires external k6 load runs (Module 17).

| Setting (`GOGC`, `GOMEMLIMIT`) | Throughput (`req/s`) | Mean `ns/op` | Max `ns/op` (3 runs) | Peak RSS (`MiB`) | Avg Live Heap (`MB`) | GC Count | GC Rate (`cycles/s`) | Max GC STW (`ms`) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `GOGC=100`, `unset` *(default)* | `6,617` | `151,117` | `272,739` | `74.5` | `10.8` | `528` | `23.63` | `106.51` |
| `GOGC=200`, `unset` | `5,601` | `178,539` | `263,367` | `80.2` | `9.6` | `312` | `12.43` | `11.00` |
| `GOGC=400`, `unset` | `7,576` | `131,994` | `179,539` | `182.6` | `10.7` | `72` | `5.27` | `154.00` |
| `GOGC=100`, `16MiB` *(near live heap)* | `222` | `4,509,755` | `5,594,888` | `36.6` | `8.0` | `1,778` | `86.22` | `2.40` |
| `GOGC=400`, `32MiB` *(below GOGC growth)* | `605` | `1,651,770` | `1,707,273` | `41.5` | `7.9` | `4,355` | `143.85` | `113.00` |
| `GOGC=100`, `128MiB` *(safe headroom)* | `4,243` | `235,686` | `394,663` | `59.0` | `9.0` | `559` | `42.95` | `9.40` |
| `GOGC=400`, `128MiB` *(relaxed + cap)* | `4,061` | `246,233` | `290,984` | `133.4` | `10.2` | `87` | `2.78` | `111.00` |

### Key Takeaways for Deployment
1. **Never size `GOMEMLIMIT` close to live heap alone:** `GOMEMLIMIT` governs **total Go runtime memory** (heap + goroutine stacks + runtime spans/metadata), not just live heap. Setting `GOMEMLIMIT=16MiB` near the ~`8–11 MB` live heap triggered **86.22 GC cycles/s** and crushed throughput **30× (`6,617 -> 222 req/s`)**; pairing `GOGC=400` with `GOMEMLIMIT=32MiB` drove **143.85 GC cycles/s** (**`605 req/s`**).
2. **Container sizing recommendation:** Keep Go defaults (`GOGC=100`) unless measured headroom warrants `GOGC=200`–`400`, and when setting `GOMEMLIMIT`, leave generous headroom above active total Go footprint (~`75–85%` of container memory limit, e.g., `128 MiB+` minimum here rather than `16–32 MiB`). No code default overrides `GOGC` or `GOMEMLIMIT`.

---

## 5. `GOMAXPROCS` Behavior on Go 1.26.0

Verified directly via `go doc runtime.GOMAXPROCS` (`go1.26.0`):
- Beginning with Go 1.25 (enabled by default in `go 1.26.0` modules unless `GODEBUG=containermaxprocs=0` is set), the Go runtime **natively determines `GOMAXPROCS` from the minimum of logical CPUs, process CPU affinity mask, and Linux cgroup v1/v2 CPU quota (`cpu.max` / `cfs_quota_us`)**, rounded up and floored at `2` (unless host/affinity `< 2`), and refreshes automatically up to once per second (`updatemaxprocs=1`).
- Therefore, **no third-party `automaxprocs` dependency is needed** or added to `go.mod`. Operators overriding concurrency explicitly via the `GOMAXPROCS` environment variable disable automatic runtime updates.
