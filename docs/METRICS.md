# Prometheus Metrics & Admin Endpoint Reference

This document specifies all gateway metrics, cardinality and label rules, histogram bucket design, reload behavior, and administrative exposition implemented in **Module 14**.

## 1. Admin Listener Isolation & Security (`GATEWAY_ADMIN_ADDR`)

- **Default bind address:** `127.0.0.1:9102` (empty `""` disables the admin HTTP listener, Prometheus registry, and all observers—replacing them with zero-overhead no-ops).
- **Conflict guard:** Startup validation rejects configuring `GATEWAY_ADMIN_ADDR` on the same port as `GATEWAY_LISTEN_ADDR` whenever either host is empty/wildcard (`0.0.0.0`, `::`) or both hosts match.
- **No authentication:** The admin server serves `/metrics` (`GET`, `HEAD`) and `/healthz` (`GET`, `HEAD`) unauthenticated (`405` on other methods, `404` on unknown paths). **Never expose `GATEWAY_ADMIN_ADDR` publicly**; bind strictly to loopback or a firewalled internal management network.
- **Isolated lifecycle & bounds:** Bypassing public `ConnLimiter`, `GlobalShed`, and `RateLimit`, the admin `http.Server` sets `ReadHeaderTimeout=5s`, `ReadTimeout=10s`, `WriteTimeout=15s`, `IdleTimeout=60s`, `promhttp.HandlerOpts.Timeout=10s`, `MaxRequestsInFlight=8`, `ErrorHandling=ContinueOnError`, and an `ErrorLog` adapter to `slog`. It starts only after the public listener binds cleanly (address-in-use returns non-zero exit) and drains gracefully after the public listener shuts down.

## 2. Label Policy & Cardinality Bounds

- **Forbidden label names:** `instance`, `job`, `le` (reserved for histograms), and `quantile`. Prometheus automatically attaches `job` and `instance` from scrape target configuration; emitting a custom `instance` label collides (`exported_instance`).
- **Fixed / normalized values only:**
  - `route`: configured `routes[].id` or constant `"unmatched"` (for `no_route` / early `BodyLimit` / early `GlobalShed`).
  - `pool`: configured `pools[].name`.
  - `upstream`: configured instance URL (`scheme://host:port`, validated free of userinfo/paths).
  - `policy`: configured `policies[].id` or `"none"` (e.g. invalid `X-API-Key`). Routes without a policy and without `X-API-Key` do **not** record rate-limit metrics.
  - `method`: normalized allowlist `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`, `OPTIONS`, or `"OTHER"`.
  - `code_class`: `"1xx"`, `"2xx"`, `"3xx"`, `"4xx"`, `"5xx"`, `"none"` (client canceled before headers), or `"other"` (upstream attempt metrics also emit `"error"`, `"timeout"`, `"canceled"`).
- **Never labeled by:** client ID, API key, key hash, `label`, IP address, raw request path, query string, `User-Agent`, or `X-Request-ID`.

## 3. Terminal `Outcome` Enum (`internal/reqinfo`)

Every request handled outside `/healthz` resolves to one fixed `Outcome` (never `"unknown"`):

`proxied`, `no_route`, `unauthorized`, `rate_limited`, `limiter_unavailable`, `shed_overloaded`, `shed_pool_overloaded`, `shed_queue_timeout`, `no_healthy_upstream`, `circuit_open`, `upstream_error`, `upstream_timeout`, `deadline_exceeded`, `client_canceled`, `request_too_large`, `panic`.

(`Info` is mutated strictly by the single request-handling goroutine—never by attempt timers or background sleep helpers.)

## 4. Direct Metrics Catalog

| Name | Type | Labels | Meaning & Source | Cardinality Bound | Example PromQL |
| --- | --- | --- | --- | --- | --- |
| `gateway_http_requests_total` | Counter | `route`, `method`, `code_class` | Completed non-`/healthz` HTTP requests (`Metrics` middleware). | `Routes x 8 x 7` | `sum(rate(gateway_http_requests_total[1m])) by (route, code_class)` |
| `gateway_http_request_duration_seconds` | Histogram | `route`, `code_class` | End-to-end request duration from `AccessLog` entry to exit (`Metrics` middleware). | `Routes x 7` ($\times 16$ buckets) | `histogram_quantile(0.95, sum(rate(gateway_http_request_duration_seconds_bucket[5m])) by (le, route))` |
| `gateway_http_in_flight_requests` | Gauge | *(none)* | Current active non-`/healthz` requests (`Metrics` middleware). | `1` | `gateway_http_in_flight_requests` |
| `gateway_request_outcomes_total` | Counter | `route`, `outcome` | Terminal request count by classified `Outcome` (`Metrics` middleware). | `Routes x 16` | `sum(rate(gateway_request_outcomes_total{outcome!="proxied"}[1m])) by (outcome)` |
| `gateway_pre_upstream_duration_seconds` | Histogram | `route` | Delay from `Info.Start` to *first* `AttemptObserverTransport` start (routing, rate limit incl. Redis, queueing, balancing; excludes body copy & streaming; observed only when upstream attempted). | `Routes` ($\times 12$ buckets) | `histogram_quantile(0.99, sum(rate(gateway_pre_upstream_duration_seconds_bucket[5m])) by (le, route))` |
| `gateway_panics_total` | Counter | *(none)* | Non-abort downstream handler panics caught by `RecoverWithHook`. | `1` | `rate(gateway_panics_total[5m])` |
| `gateway_access_log_suppressed_total` | Counter | `outcome` | *(Module 15)* Repetitive error access-log records dropped by per-`Outcome` volume limits (`GATEWAY_ACCESS_LOG_MAX_PER_SECOND`). | `17` | `sum(rate(gateway_access_log_suppressed_total[5m])) by (outcome)` |
| `gateway_upstream_requests_total` | Counter | `pool`, `code_class` | Per-attempt outcomes per pool (`AttemptObserverTransport`). `code_class`: `1xx..5xx`, `error`, `timeout`, `canceled`. | `Pools x 9` | `sum(rate(gateway_upstream_requests_total[1m])) by (pool, code_class)` |
| `gateway_upstream_header_duration_seconds` | Histogram | `pool` | Attempt time to upstream response headers (`AttemptObserverTransport`, only when headers arrived). | `Pools` ($\times 16$ buckets) | `histogram_quantile(0.95, sum(rate(gateway_upstream_header_duration_seconds_bucket[5m])) by (le, pool))` |
| `gateway_upstream_retries_total` | Counter | `pool` | Retry attempts initiated onto alternate instances (`RetryTransport`). | `Pools` | `sum(rate(gateway_upstream_retries_total[1m])) by (pool)` |
| `gateway_upstream_retry_budget_exhausted_total` | Counter | `pool` | Eligible retries rejected because pool retry budget was exhausted (`RetryTransport`). | `Pools` | `sum(rate(gateway_upstream_retry_budget_exhausted_total[1m])) by (pool)` |
| `gateway_ratelimit_decisions_total` | Counter | `policy`, `result`, `source` | Policy decisions (`RateLimitWithObserver`). `result`: `allowed\|denied\|unauthorized\|error`; `source`: `redis\|local\|lease\|fail_open\|none` (`local` also covers Module 07 local backend; distinguished cluster-wide via absence of `gateway_redis_state`). | `(Policies+1) x 4 x 5` | `sum(rate(gateway_ratelimit_decisions_total[1m])) by (policy, result, source)` |
| `gateway_ratelimit_decision_duration_seconds` | Histogram | `source` | Time evaluating rate-limit policy check (`RateLimitWithObserver`). | `5` ($\times 12$ buckets) | `histogram_quantile(0.95, sum(rate(gateway_ratelimit_decision_duration_seconds_bucket[5m])) by (le, source))` |
| `gateway_redis_operation_duration_seconds` | Histogram | `op`, `outcome` | Registered only when Redis backend is active. Client-observed RTT incl. pool wait (`op`: `tb\|swl\|lease`; `outcome`: `success\|timeout\|unavailable\|server\|canceled\|other`). Executed inside `Guard`, so Degraded `Skip` never emits samples. | `3 x 6` ($\times 11$ buckets) | `histogram_quantile(0.99, sum(rate(gateway_redis_operation_duration_seconds_bucket[5m])) by (le, op))` |
| `gateway_config_reload_total` | Counter | `result` | Dynamic route reload attempts (`success` or `failure`, `App.Reload`). | `2` | `increase(gateway_config_reload_total[1h])` |

## 5. Scrape-Time Collectors Catalog

Scrape-time collectors load snapshots atomically **once per scrape** and emit `ConstMetric`s without holding request-path locks.

| Name | Type | Labels | Meaning & Notes | Cardinality Bound | Example PromQL |
| --- | --- | --- | --- | --- | --- |
| `gateway_upstream_healthy` | Gauge | `pool`, `upstream` | Active health status (`1` healthy, `0` unhealthy). | `sum(instances)` | `sum(gateway_upstream_healthy) by (pool)` |
| `gateway_circuit_breaker_state` | Gauge | `pool`, `upstream` | `0` = `closed`, `1` = `open`, `2` = `half_open`. | `sum(instances)` | `gateway_circuit_breaker_state == 1` |
| `gateway_circuit_breaker_trips_total` | Counter | `pool`, `upstream` | Closed-to-open transitions per instance. Resets to `0` if breaker replaced on reload (`rate()` handles resets). | `sum(instances)` | `rate(gateway_circuit_breaker_trips_total[5m])` |
| `gateway_circuit_breaker_rejections_total` | Counter | `pool`, `upstream` | Attempts rejected by open or saturated half-open breakers. | `sum(instances)` | `rate(gateway_circuit_breaker_rejections_total[5m])` |
| `gateway_circuit_breaker_half_open_probes_total` | Counter | `pool`, `upstream` | Recovery probe permits granted in `half_open` state. | `sum(instances)` | `rate(gateway_circuit_breaker_half_open_probes_total[5m])` |
| `gateway_redis_state` | Gauge | *(none)* | *(Redis mode only)* Detector health (`1` healthy, `0` degraded). | `1` | `gateway_redis_state` |
| `gateway_redis_state_transitions_total` | Counter | `to` | *(Redis mode only)* Transitions to `degraded` / `healthy`. | `2` | `increase(gateway_redis_state_transitions_total[1h])` |
| `gateway_redis_probes_total` | Counter | `result` | *(Redis mode only)* Recovery probe outcomes (`success`, `failure`). | `2` | `rate(gateway_redis_probes_total[5m])` |
| `gateway_redis_consecutive_failures` | Gauge | *(none)* | *(Redis mode only)* Detector consecutive failure streak. | `1` | `gateway_redis_consecutive_failures` |
| `gateway_redis_pool_hits_total` / `_misses_total` / `_timeouts_total` | Counter | *(none)* | *(Redis mode only)* Cumulative `go-redis` connection pool `PoolStats`. | `3` | `rate(gateway_redis_pool_misses_total[5m])` |
| `gateway_redis_pool_conns` | Gauge | `state` | *(Redis mode only)* Pool connections (`state="total\|idle"`). | `2` | `gateway_redis_pool_conns` |
| `gateway_overload_in_flight` / `_queued` / `_in_flight_limit` | Gauge | *(none)* | Global concurrency limiter state (`limit=0` means unlimited). | `3` | `gateway_overload_in_flight / gateway_overload_in_flight_limit` |
| `gateway_overload_shed_total` / `_queue_timeouts_total` / `_canceled_in_queue_total` | Counter | *(none)* | Global shedding & queue outcomes (`overload.Limiter.Stats()`). | `3` | `rate(gateway_overload_shed_total[1m])` |
| `gateway_pool_overload_*` | Gauge / Counter | `pool` | Same 6 metrics per pool bulkhead (`_in_flight`, `_queued`, `_shed_total`, `_queue_timeouts_total`, `_canceled_in_queue_total`, `_in_flight_limit`). | `Pools x 6` | `sum(rate(gateway_pool_overload_shed_total[1m])) by (pool)` |
| `gateway_connections_active` / `_limit` | Gauge | *(none)* | Active accepted client sockets (`ConnLimiter.Active()`) and cap (`Limit()`). | `2` | `gateway_connections_active` |
| `gateway_config_routes` / `_pools` | Gauge | *(none)* | Active route and pool counts in current `Snapshot`. | `2` | `gateway_config_routes` |
| `gateway_config_last_success_timestamp_seconds` | Gauge | *(none)* | Unix timestamp of startup or last successful reload. | `1` | `time() - gateway_config_last_success_timestamp_seconds` |
| `gateway_build_info` | Gauge | `version`, `go_version` | Constant `1` exposing binary VCS/module version and Go toolchain. | `1` | `gateway_build_info` |
| `go_*` / `process_*` | Gauge / Counter / Summary | *(default)* | Default `collectors.NewGoCollector()` & `NewProcessCollector` series. | Bounded | `go_goroutines`, `process_resident_memory_bytes` |

## 6. Histogram Bucket Design & Accuracy Limits

All bucket boundaries are **initial configurations** subject to calibration after **Module 17** load tests:

- **Request & Upstream Header Duration (`gateway_http_request_duration_seconds`, `gateway_upstream_header_duration_seconds`):**
  `[0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30]` seconds — resolves sub-millisecond fast proxy responses while spanning 30s slow request timeouts.
- **Pre-Upstream & Rate-Limit Decision Duration (`gateway_pre_upstream_duration_seconds`, `gateway_ratelimit_decision_duration_seconds`):**
  `[0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1]` seconds — log-spaced ~2x–2.5x progression capturing both tens-of-microseconds in-memory routing/local limiters (`50us`–`250us`) and multi-millisecond Redis calls / queue waits up to `100ms`.
- **Redis Operations (`gateway_redis_operation_duration_seconds`):**
  `[0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1]` seconds.
- **Quantile accuracy limitation:** Prometheus `histogram_quantile()` interpolates linearly across the matching bucket `[lower, upper]`, so quantile accuracy is strictly limited by bucket boundary resolution.

## 7. Pre-Upstream Latency, Reload Resets & Known Gaps

- **What `gateway_pre_upstream_duration_seconds` measures:** Only the wall time from `Info.Start` (entry at `AccessLog`) to the synchronous start of the first `AttemptObserverTransport.RoundTrip` call (covering `BodyLimit`, `GlobalShed`, `Router`, `RateLimit`, and `PoolBulkhead`). It is a **directly measured component** of gateway overhead, excluding upstream dial/response/body streaming time and downstream response flush.
- **Reload counter resets:** On route reloads, removed upstreams vanish immediately on the next scrape. Replaced breakers (whose config or URL changed) restart at `0`; Prometheus `rate()` and `increase()` detect and compensate for counter resets cleanly.
- **Known visibility gaps:**
  1. **`431 Request Header Fields Too Large` & malformed HTTP requests** are rejected by Go's `net/http` connection reader before any middleware runs and do **not** increment `gateway_http_requests_total`.
  2. **`/healthz`** handled on the public mux is deliberately excluded from `Metrics` and `gateway_http_in_flight_requests` so probe traffic never skews error/latency rates.
  3. **Per-process scope:** Each gateway replica exports only its local metrics; cluster totals require Prometheus `sum(...)` aggregation across targets.
