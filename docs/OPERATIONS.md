# Gateway Operations Runbook

This runbook maps operator symptoms, provisioned Grafana dashboards, and Prometheus alerts (`deployments/prometheus/alerts.yml`) to concrete triage steps, PromQL checks, structured log queries, and remediation actions.

> [!NOTE]
> All alert thresholds in `deployments/prometheus/alerts.yml` are **initial starter examples**. Recalibrate thresholds, `for:` durations, and histogram bucket boundaries against your workload after Module 17 load testing.

---

## Quick Stack Commands

```bash
# Start full local observability stack (3 gateway replicas, redis, mockbackend, redis_exporter, prometheus, grafana)
# Copy deployments/compose/.env.example -> deployments/compose/.env first.
make obs-up

# Static verification of all dashboards and alerts (zero live services required)
make dashcheck-static

# Live PromQL query verification against running Prometheus (defaults to http://127.0.0.1:9090)
make dashcheck-live

# Stop the stack
make obs-down
```

Localhost loopback endpoints when running `obs-up`:
- **Grafana:** `http://127.0.0.1:3000` (`admin` / `${GRAFANA_ADMIN_PASSWORD}`)
- **Prometheus:** `http://127.0.0.1:9090` (PromQL UI + `/alerts`)
- **Gateway admin `/metrics`:** `http://127.0.0.1:9201` (`gw-compose-1`), `127.0.0.1:9202`, `127.0.0.1:9203`
- **Redis Exporter:** `http://127.0.0.1:9121/metrics`

---

## Dashboard Navigation & Latency Caveat

| Dashboard UID | Title | Primary Focus |
| --- | --- | --- |
| `gateway-overview` | Gateway Overview | Traffic RPS, 5xx ratio, end-to-end vs pre-upstream latency, terminal outcomes, global overload, connections |
| `gateway-ratelimit-redis` | Gateway Rate Limit & Redis | Decision rates by source/policy, decision latency, Redis RTT, detector state, `redis_exporter` saturation |
| `gateway-upstreams-resilience` | Gateway Upstreams & Resilience | Upstream attempts, response-header latency, health status, circuit breakers, retries, pool bulkheads |
| `gateway-runtime` | Gateway Go Runtime & Config | Goroutines, heap/RSS memory, CPU, GC pauses, loaded route/pool snapshot size, reload age |

> [!IMPORTANT]
> **Do not subtract upstream header latency from total request latency (`http_request_duration - upstream_header_duration`).**
> `gateway_http_request_duration_seconds` is observed by route `code_class` and includes response body streaming + retry sleeps, whereas `gateway_upstream_header_duration_seconds` is observed per upstream attempt by pool up to response headers only, so subtracting mismatched quantile buckets yields meaningless negative or skewed values. Use **`gateway_pre_upstream_duration_seconds`** (directly measured from request entry to the first upstream attempt) on **Gateway Overview** to isolate pre-upstream gateway overhead.

---

## Playbooks by Symptom / Alert

### 1. High Latency or 5xx Error Spike (`GatewayHigh5xxRate`, `GatewayHighLatencyP99`) <a id="latency-5xx-spike"></a>

- **Dashboard:** `Gateway Overview` (`Request Rate`, `5xx Error Ratio`, `Request Latency`, `Pre-Upstream Latency`, `Terminal Outcomes Rate`).
- **Triage steps:**
  1. Check **Terminal Outcomes Rate** (`sum by (outcome) (rate(gateway_request_outcomes_total[1m]))`) to distinguish gateway rejections (`shed_overloaded`, `limiter_unavailable`, `circuit_open`, `no_healthy_upstream`, `deadline_exceeded`, `panic`) from upstream `proxied` 5xx responses or `upstream_error` / `upstream_timeout`.
  2. Compare **Pre-Upstream Latency** vs **Upstream Response-Header Latency** (`Gateway Upstreams & Resilience`):
     - If `pre_upstream` p99 spiked while upstream latency is normal, check **Rate-Limit & Redis Latency** (`ratelimit-redis`) or **Global Concurrency Queue**.
     - If `upstream_header_duration` spiked, check pool health, retry amplification, and backend CPU/latency.
  3. Filter JSON logs by `status >= 500` or `outcome` (`level="WARN"` for all `5xx`, `level="ERROR"` for `panic recovered`, rate-limiter internal errors, and upstream proxy errors) and correlate component logs using `request_id` + `instance`.
- **Remediation:** Address degraded Redis/upstream dependencies, adjust overload queue/timeouts, or roll back faulty route configs.

---

### 2. Redis Degraded / Local Fallback Active (`GatewayRedisDegraded`) <a id="redis-degraded-fallback"></a>

- **Dashboard:** `Gateway Rate Limit & Redis` (`Redis Detector State`, `Rate-Limit Decisions by Result & Source`, `Redis Operation Latency`, `Redis Exporter` panels).
- **Triage steps:**
  1. Confirm whether `gateway_redis_state` is `1` (`degraded`) across all replicas or only specific `instance` targets.
  2. Inspect **Rate-Limit Decisions by Result & Source** (`source="local"`, `source="lease"`, `source="fail_open"`, `result="error"` -> `503 rate_limiter_unavailable` for `fail_closed` policies).
  3. Inspect **`redis_up`**, **`redis_connected_clients`**, **`redis_memory_used_bytes`**, and gateway **`gateway_redis_pool_timeouts_total`** / **`gateway_redis_pool_conns`** (`idle` vs `total`).
  4. Check gateway startup/runtime logs for `"redis detector transitioned to degraded"` (`error_kind`, `consecutive_failures`, `instance`) and `"recovered to healthy"` transitions.
- **Expectation during fallback:**
  - `bounded_local`: per-replica approximate budget (`quota / ExpectedReplicas * safety%`) with `RateLimit-*` headers omitted.
  - `lease`: cached short-lived token batch until `GATEWAY_LEASE_TTL` expires, then `503`.
  - `fail_open`: unlimited allow (`source="fail_open"`), monitor backend load closely.
  - `fail_closed`: immediate `503 rate_limiter_unavailable` (`Retry-After: 1`).

---

### 3. Upstream Circuit Breaker Open (`GatewayCircuitBreakerOpen`) <a id="upstream-circuit-open"></a>

- **Dashboard:** `Gateway Upstreams & Resilience` (`Circuit Breaker State`, `Circuit Breaker Trips & Rejections`, `Retries & Retry Budget Exhaustion`).
- **Triage steps:**
  1. Identify `(pool, upstream)` with state `1` (`open`) or `2` (`half_open`) and check whether rejections or retries surged first.
  2. Check logs matching `msg="circuit breaker state changed"` (`pool`, `from`, `to`, `reason`) and `msg="upstream circuit breaker open"` (`request_id`, `retry_after_seconds`).
  3. Inspect upstream instance health and response statuses (`gateway_upstream_requests_total{code_class=~"5xx|error|timeout"}`).
- **Remediation:** Wait for exponential backoff probe (`half_open_successes` consecutive successes close the breaker) or remove/restart the unhealthy upstream target and reload routes (`SIGHUP`). Note that `breaker` timers open when `window` failure ratio exceeds threshold (`failure_statuses` defaults `[502, 503, 504]`, not `500` unless configured).

---

### 4. No Healthy Upstreams Remaining (`GatewayNoHealthyUpstreams`) <a id="no-healthy-upstreams"></a>

- **Dashboard:** `Gateway Upstreams & Resilience` (`Healthy Upstream Instances by Pool`), **Overview** (`gateway_request_outcomes_total{outcome="no_healthy_upstream"}`).
- **Triage steps:**
  1. Confirm `gateway_upstream_healthy == 0` for the affected `pool`.
  2. Filter logs for `"no healthy upstream instance available"` and active checker transition logs (`pool`, `instance`, `reason`).
  3. Verify network reachability, `/healthz` path configuration, and backend process liveness from the gateway host/container.
- **Remediation:** Restore backend processes or point the route's pool to healthy instances via atomic reload.

---

### 5. Load Shedding or Pool Bulkhead Saturation (`GatewayLoadSheddingActive`) <a id="load-shedding"></a>

- **Dashboard:** `Gateway Overview` (`Global Concurrency & Queue`, `Active Client Connections vs Limit`), `Gateway Upstreams & Resilience` (`Pool Bulkhead In-Flight`, `Pool Bulkhead Queued & Shed Rate`, `Pool Queue Timeouts`).
- **Triage steps:**
  1. Check terminal outcomes (`shed_overloaded`, `shed_pool_overloaded`, `shed_queue_timeout`, `request_too_large`) and `gateway_connections_active / gateway_connections_limit`.
  2. Distinguish global saturation (`GATEWAY_MAX_IN_FLIGHT`) from single-pool slow-downstream pileups (`pool.max_concurrent`).
  3. Check logs matching `"request shed by concurrency limiter"` or `"request timed out waiting in overload queue"` (`pool`, `error_code`, `request_id`).
- **Remediation:** Fix slow downstream backends holding bulkhead slots, shed abusive clients via tighter rate-limit policies, or scale replicas / tune `MAX_IN_FLIGHT` & pool `max_concurrent` after load validation.

---

### 6. Access-Log Suppression Active (`GatewayAccessLogSuppressionActive`) <a id="access-log-suppression"></a>

- **Dashboard:** `Gateway Overview` (`Access Log Suppression & Config Reloads`).
- **Meaning:** An error outcome (`status >= 400`) exceeded `GATEWAY_ACCESS_LOG_MAX_PER_SECOND` (default `50/s` per `Outcome`). Every subsequent permitted access log for that `outcome` carries `suppressed=<N>` while `gateway_access_log_suppressed_total{outcome}` counts dropped records in real time.
- **Triage steps:** Inspect which `outcome` label is spiking (`rate_limited` flood vs `upstream_error` outage). Metrics and sample logs remain accurate even when repetitive error logs are capped. Temporarily raise `GATEWAY_ACCESS_LOG_MAX_PER_SECOND` (or `0` to uncap) only if full per-request error audit logs are required during debugging.

---

### 7. High Rate-Limit Denials (`429 rate_limited`) <a id="rate-limit-denials"></a>

- **Dashboard:** `Gateway Rate Limit & Redis` (`Rate-Limit Decisions by Policy`, `Rate-Limit Decisions by Result & Source`).
- **Triage steps:**
  1. Check which `policy` and `source` (`redis` vs `local`) show `result="denied"`.
  2. Inspect access logs with `outcome="rate_limited"` (`client_type`, `api_key_label`, `policy`, `ratelimit_source`) — raw API keys and hashes are never logged.
  3. Confirm whether denial spike matches legitimate quota exhaustion (abuse / runaway client retry loop) vs misconfigured `ExpectedReplicas` during `bounded_local` Redis fallback.
