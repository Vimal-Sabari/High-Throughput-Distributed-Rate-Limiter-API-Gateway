# Development Guide

## Workflow

Work proceeds strictly module-by-module:

1. Implement only the current module's scope (no speculative abstractions or empty placeholder packages).
2. Write unit tests (and integration/smoke tests where applicable) for all new behavior.
3. Run the full verification suite (`fmt`, `vet`, `build`, `race`) before marking the module complete in `docs/PROGRESS.md`.
4. Commit and push the verified module.

## Commands

| Command | Purpose |
| --- | --- |
| `make build` | Build `bin/gateway` and `bin/mockbackend`. |
| `make test` | Run all tests with `-count=1` (no test cache). |
| `make race` | Run all tests under the Go race detector (`go test -race -count=1 ./...`). |
| `make vet` | Run `go vet ./...`. |
| `make fmt` | Verify all Go files are `gofmt`-clean (exits non-zero if formatting is needed). |
| `make run` | Run `./cmd/gateway` locally with `go run`. |
| `make run-backend` | Run `./cmd/mockbackend` locally on `:9000`. |
| `make tidy` | Synchronize `go.mod` and `go.sum`. |
| `make redis-up` | Start local Redis 7.4 test container (`deployments/compose/docker-compose.redis.yml`). |
| `make redis-down` | Stop local Redis test container. |
| `make test-redis` | Run Redis integration tests against `GATEWAY_TEST_REDIS_ADDR` (defaults to `127.0.0.1:6379`). |

### Running Redis Tests & Benchmarks

```sh
# 1. Start local Redis 7.4 test container
make redis-up

# 2. Run all unit + Redis integration tests under -race (add -count=20 for concurrency stress)
GATEWAY_TEST_REDIS_ADDR=127.0.0.1:6379 go test -race -count=1 ./internal/ratelimit/redisstore/...
GATEWAY_TEST_REDIS_ADDR=127.0.0.1:6379 go test -race -count=20 -run=TestConcurrency ./internal/ratelimit/redisstore/...

# 3. Run optional SCRIPT FLUSH recovery test (only against a dedicated test Redis)
GATEWAY_TEST_REDIS_ADDR=127.0.0.1:6379 GATEWAY_TEST_REDIS_ALLOW_SCRIPT_FLUSH=1 go test -race -run=TestRedisNoScriptRecoveryOnScriptFlush ./internal/ratelimit/redisstore/...

# 4. Run Redis Lua script benchmarks (with client + server commandstats + ZSET memory)
GATEWAY_TEST_REDIS_ADDR=localhost:6379 go test -bench=. -benchmem -run=^$ ./internal/ratelimit/redisstore/

# 5. Run multi-process integration suite (Unix/Linux; skips on Windows)
GATEWAY_TEST_REDIS_ADDR=127.0.0.1:6379 go test -tags integration -count=3 -timeout 20m -v ./test/integration/...

# 6. Fault-proxy & Mock Backend Failure Injection
# Mock backend exposes POST /admin/mode?mode=ok|500|503|reset|hang (while leaving GET /healthz 200 OK):
#   curl -X POST "http://127.0.0.1:9001/admin/mode?mode=503"
#
# Wrap Redis behind internal/testutil/faultproxy.New(redisAddr) and switch modes dynamically:
#   px.SetMode(faultproxy.Blackhole)              // keep conns open, drop bytes (OpTimeout tests)
#   px.SetMode(faultproxy.Refuse)                 // drop active conns + refuse new dials
#   px.SetMode(faultproxy.Latency(100*time.Millisecond))
#   px.SetMode(faultproxy.Pass)                   // restore normal forwarding

# Circuit breaker & overload concurrency benchmarks:
#   go test "-bench=." -benchmem '-run=^$' ./internal/breaker/... ./internal/overload/...
#   go test -tags integration -race -count=1 -run "TestIntegrationBackpressure|TestIntegrationBulkhead|TestIntegrationCancellation" ./test/integration/...

# 7. Tear down local Redis
make redis-down

# 8. Run 3-replica dev Compose stack + quotacheck verification
make compose-up
make quotacheck-compose
make compose-down
```

## Third-Party Dependencies

- **`github.com/redis/go-redis/v9` (`v9.24.1`)** *(added in Module 08)*: Chosen over `rueidis` and `redigo` for stable `redis.Scripter` support (used by Module 09–10 Lua scripts), idiomatic `context.Context` propagation (`ContextTimeoutEnabled`), configurable pool/dial bounds, and wide ecosystem compatibility.
  - **Alternatives considered:** `rueidis` (lower allocations and RESP3 client-side caching, steeper API surface not yet needed here) and `redigo` (lower-level connection handling without built-in Cluster/Scripter ergonomics).
  - **Maintenance:** Pinned to an exact version in `go.mod`; verify with `go mod verify` during CI and review release notes before minor upgrades.
- **`github.com/prometheus/client_golang` (`v1.25.0`)** *(added in Module 14)*: Chosen for standard Prometheus exposition format/OpenMetrics negotiation (`promhttp.HandlerFor`), default Go runtime/process collectors (`collectors.NewGoCollector`, `collectors.NewProcessCollector`), lint verification (`testutil.GatherAndLint`), and isolated non-global `prometheus.Registry` instances.
  - **Alternatives considered:** OpenTelemetry Metrics SDK (heavier bridge/exporter abstractions unnecessary for direct Prometheus pull scraping) and hand-written Prometheus text exposition (error-prone escaping, bucket cumulative invariants, and content negotiation).
  - **Transitive dependency impact (`go mod graph`):** `17` edges (`12` unique target modules) before adding -> `81` edges (`46` unique target modules) after (`beorn7/perks`, `munnerz/goautoneg`, `prometheus/client_model v0.6.3`, `prometheus/common v0.72.0`, `prometheus/procfs v0.22.0`, `google.golang.org/protobuf v1.36.12`; shared `cespare/xxhash/v2`, `golang.org/x/sys`).
  - **Maintenance:** Imported solely by `internal/metrics` and `internal/admin` (plus tests); verify with `go mod verify`.

# Metrics & Admin scrape benchmarks (ReportAllocs):
#   go test "-bench=BenchmarkRequestChain" -benchmem '-run=^$' ./internal/app/...
#   go test "-bench=BenchmarkGatherSnapshot20x8" -benchmem '-run=^$' ./internal/metrics/...
# Verify metrics endpoint (separate admin listener):
#   curl -s http://127.0.0.1:9102/metrics | grep '^gateway_'

## Coding Standards

- **Standard library first:** Avoid third-party dependencies unless explicitly justified by module requirements.
- **Explicit error handling:** Never swallow errors; wrap contextual errors with `%w`. Use `errors.Join` when validating independent configuration fields so operators see every problem at once. Never leak internal error strings to HTTP clients.
- **No global mutable state:** Do not use `init()` side effects, package-level loggers, or `slog.SetDefault`. Pass dependencies explicitly through constructors.
- **Testable boundaries:** Inject `getenv` into `config.Load` and `io.Writer` into `logging.New` so tests avoid global environment mutation (`t.Setenv`) and run safely in parallel.
- **HTTP & streaming hygiene:** Avoid unbounded body buffering, propagate `context.Context` deadlines, ensure `ResponseWriter` wrappers implement `http.Flusher` and `Unwrap()`, and always re-panic `http.ErrAbortHandler` in recovery middleware.
- **Documentation comments:** Document every exported type, function, and method, and comment on non-obvious *why* decisions in code.
- **Tests:** Prefer table-driven tests with `t.Run`. Every test suite must pass under `-race`.

## Observability Dependencies (Module 15)

- **Zero new Go dependencies:** `internal/dashcheck` and `cmd/dashcheck` rely strictly on the Go standard library plus `internal/metrics` and `internal/reqinfo`. Note that `dashcheck.CheckExpr` is a lightweight static typo checker (catching unknown metrics and label names against a live `metrics.Registry` gather + explicit `redis_exporter` allow-list) rather than a full PromQL AST parser.
- **Pinned Observability Container Tags (`deployments/compose/docker-compose.observability.yml`):**
  - `prom/prometheus:v2.54.1` (pinned `v2.54.1` patch release rather than `latest`).
  - `grafana/grafana:11.4.0` (pinned `11.4.0` release).
  - `oliver006/redis_exporter:v1.61.0` (pinned `v1.61.0` release).
- **Local Verification Caveat on Windows Host:** During Module 15 implementation, Docker Desktop daemon was not running on the development host (`open //./pipe/dockerDesktopLinuxEngine: The system cannot find the file specified`), so container pulls, `promtool check rules`, and live `make obs-up` / `make dashcheck-live` execution were not run here; static validation (`go test -race ./...` and `go run ./cmd/dashcheck`) verified all JSON schemas, PromQL metric/label identifiers, alert anchors, and mock Prometheus live evaluation. Run `make obs-up` and `make dashcheck-live` once Docker Desktop / Docker Engine is running.

## Profiling & Benchmark Tooling (Module 16)

- **Pinned `benchstat` CLI (not in `go.mod`):** Installed as a standalone Go tool via `make bench-tools`:
  - `golang.org/x/perf/cmd/benchstat@v0.0.0-20261117185222-4febdb082b2c`
- **Benchmark & Allocation Guard Workflow:**
  - `make bench`: Runs `go test -run=^$ -bench=. -benchmem -count=10 ./test/bench/...`.
  - `make bench-save`: Saves a baseline capture under `docs/perf/baseline/bench.txt`.
  - `make bench-compare`: Compares `docs/perf/baseline/bench.txt` against `docs/perf/after.txt` via `benchstat`.
  - `go test -v ./test/bench`: Runs `TestGatewayFullAllocsPerRun` (`testing.AllocsPerRun` regression guard on synthetic `Full`).
- **Runtime `GOMAXPROCS` Policy:** Go `1.26.0` enables `containermaxprocs=1` and `updatemaxprocs=1` by default (`go doc runtime.GOMAXPROCS`), automatically bounding `GOMAXPROCS` to Linux cgroup CPU quotas without adding a third-party `automaxprocs` dependency.
- **Module 16 Host Caveats:** Benchmarks ran on a `13th Gen Intel(R) Core(TM) i7-13700HX` (`24` CPUs, Windows `Balanced` power plan) without a local Redis server (`Full_Redis` skipped) or Graphviz `dot` (`go tool pprof -top` / Web UI used instead of SVG export); see [docs/BENCHMARKS.md](docs/BENCHMARKS.md) and [docs/perf/OPTIMIZATION_LOG.md](docs/perf/OPTIMIZATION_LOG.md) for interleaved A/B methodology and raw results.

## Load & Stress Testing Tooling (Module 17)

- **Zero new Go dependencies:** `internal/benchreport` and `cmd/benchreport` use strictly the Go standard library plus `internal/quotacheck` (for `TokenBucketBound` and `SlidingWindowBound` S2 verdict checks).
- **Pinned `k6` version:** `grafana/k6:2.2.0` (matching Windows host binary `k6.exe v2.2.0`, `commit/00a9a1b7f5`, `go1.26.5`). Containerized runs join `deployments/compose/docker-compose.loadtest.yml` under `profiles: ["k6"]` with explicit `cpus`/`mem_limit` caps (`3.0` CPUs, `1024m` for `k6`).
- **Scope & Rig Caveats:**
  - Single-host Windows Docker Desktop (`i7-13700HX`, WSL2 bridge) over synthetic `mockbackend` (`/load`) with `30m` soak duration — non-transferable to Linux multi-host bare-metal clusters.
  - Under Git Bash on Windows, run scripts (`scripts/loadtest/*.sh`) with `MSYS_NO_PATHCONV=1` / `MSYS2_ARG_CONV_EXCL="*"` (already set inside `scripts/loadtest/run_scenario.sh`) and invoke Git Bash (`C:\Program Files\Git\bin\bash.exe`), not WSL `bash.exe`, so `docker compose` volume mounts and socket resolution match Windows Docker Desktop.
