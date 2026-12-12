# Load and Stress Testing Methodology (`k6`)

This document specifies the reproducible open-model load, overhead, enforcement, stress, spike, soak, Redis-contention, and replica-scaling methodology using **k6 `v2.2.0`** (`commit/00a9a1b7f5`, `go1.26.5`, `windows/amd64` host binary and matching pinned `grafana/k6:2.2.0` profile container in [docker-compose.loadtest.yml](../deployments/compose/docker-compose.loadtest.yml)).

---

## 1. Design Rules & Pre-Registered Conventions

### Rule 1 — Open-Model Arrival Rates & VU Sizing Heuristic
- Every latency and throughput measurement uses open-model `constant-arrival-rate` or `ramping-arrival-rate` executors so slow server responses never throttle request schedules (preventing coordinated omission).
- **Closed-loop restriction:** `ramping-vus` is permitted **strictly** in the Stage 2 backend capacity probe (`calibrate_backend.js` with `CALIBRATION_MODE=closed`, tagged `loop_model: CLOSED_LOOP_CAPACITY_PROBE`), never for latency percentiles.
- **VU sizing heuristic (`loadtest/k6/lib/config.js`):**
  ```text
  preAllocatedVUs >= ceil(rate * expected_p99_seconds * 2)
  maxVUs          >= max(2 * preAllocatedVUs, preAllocatedVUs + 16)
  ```

### Rule 2 — Zero Dropped Iterations
- `dropped_iterations{scenario:measure}` must equal **exactly `0`** during the measurement phase of every latency run. Any run where k6 could not launch iterations on schedule is automatically classified **`RIG-LIMITED`** by `cmd/benchreport` and is never averaged into valid results.

### Rule 3 — Warm-Up, Measurement Phases, and Settle Pause
- Steady runs execute a **warm-up scenario** (default `20s`, tagged `phase=warmup`) followed sequentially (`startTime`) by a **measurement scenario** (`phase=measure`).
- Thresholds and reports consume `phase=measure` sub-metrics only (except **S2 Quota Enforcement**, which deliberately omits warm-up so token buckets start full from request 1).
- `scripts/loadtest/run_scenario.sh` enforces a configurable settle pause (`SETTLE_SEC=5` default) between runs.

### Rule 4 — Pre-Registered Run Validity Rules (`internal/benchreport`)
All runs are classified into `VALID`, `RIG-LIMITED`, `INVALID`, or `SMOKE` (excluded from benchmark tables):
1. `dropped_iterations{scenario:measure} == 0`.
2. `k6` peak CPU **`< 70%`** of its container CPU allocation (`LT_K6_CPUS`).
3. `mockbackend` peak CPU **`< 70%`** of its container CPU allocation (`LT_BACKEND_CPUS`).
4. Zero unexpected non-2xx responses (`429` is allowed only in `enforcement`, `stress_ramp`, `replica_scaling`, and gateway capacity calibration; shed `503` is excluded from error rates only in `stress_ramp` / `spike` / `replica_scaling`).
5. Zero container restarts and zero `OOMKilled` events (`containers.json`).
6. Working trees with uncommitted edits mark `git_dirty=true` (`+DIRTY` badge; unlabelled clean export refuses dirty runs).

> **Important disclaimer:** The **70% CPU cap** is a conservative operational convention chosen before testing to preserve headroom against scheduler queueing noise—it is **not** empirically derived as a universal physical knee. Invalid and rig-limited runs are preserved with their raw artifacts and explicitly labelled.

### Rule 5 — Single-Host Rig Capacity & Compose Allocation
- Host hardware observed on this machine: **`13th Gen Intel(R) Core(TM) i7-13700HX`** (`16` physical cores / `24` logical CPUs), **`16,092 MB` RAM**, `Microsoft Windows 11 Home Single Language (10.0.26200)`.
- Explicit per-service limits in [docker-compose.loadtest.yml](../deployments/compose/docker-compose.loadtest.yml):
  - `redis`: `1.5` CPUs, `512m`
  - `mockbackend`: `2.0` CPUs, `512m`
  - `gateway-1..3`: `2.0` CPUs each (`512m` each)
  - `prometheus`: `1.0` CPU, `1024m`
  - `redis_exporter`: `0.25` CPUs, `128m`
  - `grafana`: `0.5` CPUs, `256m`
  - `k6` (when containerized): `3.0` CPUs, `1024m`
  - Total active allocation: `9.75` CPUs (single gateway) / `13.75` CPUs (3 replicas), keeping headroom below `16` physical cores (`24` logical CPUs). Scaling points hitting generator or backend CPU `>= 70%` or `dropped_iterations > 0` are labeled `RIG-LIMITED`.

### Rule 6 — Interleaved Gateway-Added Latency Method
- Paired **DIRECT** (`k6 -> mockbackend/load`) and **GATEWAY** (`k6 -> gateway -> mockbackend/load`) arms use identical arrival rate, payload (`256B`), `delay`, and `k6` configuration.
- Arms alternate **`A B A B ...`** (`5` repetitions at the `50%` mid rate; `3` repetitions at `25%` and `75%` rates) to cancel thermal drift.
- `cmd/benchreport` reports per-arm `p50/p95/p99` median and `[min..max]`, then computes **percentile shift = `median(gateway_pX) - median(direct_pX)`**.
- **Analytical caveat:** This compares two end-to-end distributions from separate time windows (an empirical distribution shift containing run-to-run variance), **not** a per-request breakdown. Each gateway shift is cross-checked against Prometheus `gateway_pre_upstream_duration_seconds`; any disagreement is reported as observed rather than smoothed away.
- **Backend latency contrast (`0 ms` vs `10 ms`):** Tested at both `BACKEND_DELAY=0s` (worst-case relative overhead fraction) and `BACKEND_DELAY=10ms` (realistic fast microservice backend) to demonstrate how constant millisecond proxy overhead shrinks as a fraction of upstream service time.

### Rule 7 — Calibration-Driven Rate Table (`loadtest/rates.json`)
- Scenarios never hardcode fixed load rates. Stage 2 calibration (`scripts/loadtest/calibrate.sh`) runs `S0` to find `R_backend_max`, `R_k6_max`, `R_gw_sat`, sets `R_sat` to the highest valid achieved gateway rate, and writes `r_sat`, `r_25`, `r_50`, and `r_75` into `loadtest/rates.json`.

### Rule 8 — Error Rate & Error-Code Accounting
- `http.setResponseCallback(http.expectedStatuses(...))` marks expected policy/shed codes (`429` in S2, `429`/`503` in S3/S7, `503` in S4) so `http_req_failed` isolates unexpected errors.
- On **non-2xx responses only**, scripts parse the JSON `{"error":"..."}` body (`rate_limit_exceeded`, `overloaded`, `pool_overloaded`, `queue_timeout`, `circuit_open`, `bad_gateway`, `gateway_timeout`, `rate_limiter_unavailable`, `other`).
- **Exact error-rate definition (`internal/benchreport`):**
  $$\text{ErrorRate} = \frac{\text{Non2xx} - \text{Policy429} - \text{Shed503}_{\text{spike/stress}} + \text{TransportErrors}}{\text{AttemptedRequests}}$$
  Every report also prints the unfiltered status counts alongside `ErrorRate`.

### Rule 9 — Deliberate Response Body Choice (`k6 v2.2.0`)
- Verified empirically on `k6.exe v2.2.0` (`cmd/mockbackend /echo`, 5 requests): `discardResponseBodies: true` and `false` both transferred `data_received.count = 1345` bytes (the socket is drained either way), while `true` nullifies `res.body` (`null`), making non-2xx JSON `error` classification impossible.
- Therefore, **`discardResponseBodies: false`** is set identically for both `DIRECT` and `GATEWAY` arms over compact constant `/load?size=256` payloads, while `JSON.parse(res.body)` runs strictly on the non-2xx branch.

### Rule 10 — Reproducibility & Provenance
- Every run saves `manifest.json`, `summary.json`, `k6.log`, `resources.csv`, `containers.json`, `redis_before.txt`, `redis_after.txt`, and `prometheus/*.json` under `docs/perf/loadtest/<run-id>/`.

---

## 2. Scenario Definitions & Reproduction Commands

| Scenario | Script | Config | Command (`RUN_ID` explicit) |
| --- | --- | --- | --- |
| **Stage 1 Smoke** | All 9 scripts (`SMOKE=1`) | Matching `routes.*.json` | `./scripts/loadtest/smoke.sh` |
| **S0 Calibration** | `calibrate_backend.js`, `calibrate_gateway.js` | `routes.full.json` | `make loadtest-calibrate` |
| **S1 Overhead A/B** | `overhead.js` | `routes.{proxy-only,local-tb,redis-tb,redis-swl,full}.json` | `RUN_ID=... SCENARIO=overhead.js ARM=gateway RATE_KEY=r_50 ./scripts/loadtest/run_scenario.sh` |
| **S2 Enforcement** | `enforcement.js` | `routes.hotkey.json` | `RUN_ID=... SCENARIO=enforcement.js ALGO=tb RATE=400 TARGET_URL=http://127.0.0.1:8081 ./scripts/loadtest/run_scenario.sh` |
| **S3 Stress Ramp** | `stress_ramp.js` | `routes.full.json` | `RUN_ID=... SCENARIO=stress_ramp.js ./scripts/loadtest/run_scenario.sh` |
| **S4 Spike** | `spike.js` | `routes.full.json` | `RUN_ID=... SCENARIO=spike.js LT_MAX_IN_FLIGHT=500 ./scripts/loadtest/run_scenario.sh` |
| **S5 Soak (30m+)** | `soak.js` | `routes.full.json` | `RUN_ID=soak-30m SCENARIO=soak.js MEASURE_DURATION=30m LT_PPROF_ENABLED=true PPROF_ADMIN_URLS=http://127.0.0.1:9201 ./scripts/loadtest/run_scenario.sh` |
| **S6 Redis Contention** | `redis_contention.js` | `routes.{hotkey,manykeys}.json` | `RUN_ID=... SCENARIO=redis_contention.js CLIENT_MODE=many_ips LT_TRUSTED_PROXIES=172.28.0.0/16 ./scripts/loadtest/run_scenario.sh` |
| **S7 Replica Scaling** | `replica_scaling.js` | `routes.full.json` | `RUN_ID=... SCENARIO=replica_scaling.js TARGETS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083 REPLICAS=3 ./scripts/loadtest/run_scenario.sh` |

### Longer Soak Runs
A 30-minute soak (`MEASURE_DURATION=30m`) cannot prove multi-hour memory or file-descriptor stability. To run a 4-hour soak with `pprof` goroutine sampling every 10s:
```sh
RUN_ID=soak-4h SCENARIO=soak.js MEASURE_DURATION=4h \
  LT_PPROF_ENABLED=true PPROF_ADMIN_URLS=http://127.0.0.1:9201 \
  ./scripts/loadtest/run_scenario.sh
```

### Knee & Recovery Conventions
- **Knee definition (S3/S7 convention):** First stage where `non-policy error rate > 1%`, **or** `p99 > 5 × p99(S1 25% overhead)`, **or** overload shedding begins (`lt_status_503_shed > 0`).
- **Spike recovery convention (S4):** First recovery interval where `p99 <= 1.5 × pre_spike p99`.

---

## 3. Threats to Validity & Resource Sampling Precision

1. **Shared Single Host & Docker Desktop Linux VM:** Gateway, Redis, `mockbackend`, Prometheus, `redis_exporter`, and `k6` contend for the same `16`-core / `16 GB` laptop and Windows Docker Desktop WSL2 VM bridge rather than isolated network hosts.
2. **Power & Thermal State:** Windows `Balanced` power plan and hybrid P/E-core frequency scaling introduce run-to-run jitter (mitigated only partly via interleaved A/B arms).
3. **Loopback / Compose Bridge Networking:** Zero WAN RTT, packet loss, or NIC interrupt affinity; TLS handshake cost is omitted.
4. **Telemetry Granularity:** `docker stats --no-stream` polls sequentially (~`2s` intervals, recording loop duration in `self_sample_ms`) and misses sub-second CPU bursts; Prometheus `scrape_interval` is `15s` ([prometheus.yml](../deployments/prometheus/prometheus.yml)), so short bursts smooth across `1m` rate windows.
5. **Non-Transferability:** Measured RPS and percentile shifts characterize **this hardware/Docker Desktop rig only** and do not transfer proportionally to Linux bare-metal or multi-AZ cluster deployments.
