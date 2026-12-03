# Structured Access Logging & Request Correlation

This document specifies the structured JSON/text log schema, volume control behavior, secret redaction guarantees, request correlation helper (`logging.FromContext`), and benchmark measurements implemented in **Module 15**.

---

## 1. Access-Log Schema (`msg: "request"`)

`AccessLogWithOptions` (`internal/middleware/accesslog.go`) emits **one structured log line per HTTP request** using `slog.LogAttrs` with typed attributes (avoiding map allocations or reflection). Requests hitting `/healthz` are included as before, with gateway-pipeline fields omitted cleanly.

| Field | JSON Type | Presence | Source & Notes |
| --- | --- | --- | --- |
| `time` | `string` (RFC3339Nano) | Always | Emitted automatically by `log/slog` handler. |
| `level` | `string` | Always | `"INFO"` when `status < 500`; `"WARN"` when `status >= 500` (5xx errors & panics). |
| `msg` | `string` | Always | Constant `"request"`. |
| `instance` | `string` | When set on app logger | Attached once at startup from `GATEWAY_INSTANCE_ID`. |
| `request_id` | `string` | Always (when `RequestID` active) | Inbound validated `X-Request-ID` or generated 32-char hex ID. |
| `method` | `string` | Always | HTTP request method (`r.Method`). |
| `path` | `string` | Always | `logging.CleanPath(r.URL.Path)` (query string stripped; control chars removed; truncated at `512` UTF-8 bytes without splitting runes). |
| `path_truncated` | `bool` | **Only when cut** (`true`) | Omitted unless cleaned `path` exceeded `512` bytes. |
| `status` | `int` | Always | Final HTTP status (`0` if client canceled before headers; `500` on recovered pre-header panic). |
| `bytes` | `int64` | Always | Response body bytes written through the single `responseRecorder`. |
| `duration_ms` | `float64` | Always | Total request duration from `AccessLog` entry to exit in milliseconds (`ns / 1e6`). |
| `route` | `string` | Routed requests only | Matched `routes[].id` (`reqinfo.Info.Route`); omitted on `/healthz`, `no_route` (404), and pre-router rejections. |
| `pool` | `string` | Routed requests only | Matched target `pools[].name` (`reqinfo.Info.Pool`); omitted when N/A. |
| `upstream` | `string` | When upstream attempted | Selected upstream instance URL (`reqinfo.Info.Upstream`); omitted on 404/429/503 pre-upstream exits. |
| `outcome` | `string` | Pipeline / non-health requests | Resolved bounded `reqinfo.Outcome` enum (`proxied`, `rate_limited`, `circuit_open`, etc.); omitted on local `200 /healthz` probes. |
| `policy` | `string` | Rate-limited routes / keys | Matched `policies[].id` (or `"none"` on invalid API key); omitted when route has no policy & no key. |
| `client_type` | `string` | When identified | `"key"` or `"ip"` (`reqinfo.Info.ClientType`); omitted when identification did not apply. |
| `api_key_label` | `string` | **Only when `client_type == "key"`** and non-empty | Non-secret `api_keys[].label`. Explicitly suppressed if `client_type != "key"`. |
| `ratelimit` | `string` | When evaluated / rejected | Decision string (`allowed`, `denied`, `unauthorized`, `error`); omitted when N/A. |
| `ratelimit_source` | `string` | When evaluated / rejected | Decision backend (`redis`, `local`, `lease`, `fail_open`, `none`); omitted when N/A. |
| `attempts` | `int` | **Only when `attempts > 0`** | Total upstream attempts (`1` = no retries, `2+` = retried); omitted when `0`. |
| `upstream_duration_ms` | `float64` | **Only when `attempts > 0`** | Sum of upstream time-to-response-headers across attempts in milliseconds; omitted when no upstream attempt occurred. |
| `remote_addr` | `string` | When non-empty | Socket remote address (`r.RemoteAddr`). |
| `suppressed` | `int64` | **Only when `> 0`** | Error access-log lines of this `outcome` suppressed since the last emitted log of the same `outcome`. |

---

## 2. Volume Control Configuration & Semantics

Configured via environment variables (validated and error-joined in `internal/config`):

| Env Var | Default | Valid Values | Behavior |
| --- | --- | --- | --- |
| `GATEWAY_ACCESS_LOG_MODE` | `all` | `all`, `errors_and_slow`, `off` | Controls baseline access-log admission (`off` disables request logs while still updating `reqinfo.Info` for Prometheus). |
| `GATEWAY_ACCESS_LOG_SLOW_THRESHOLD` | `1s` | Go duration `> 0` | Latency threshold above which `2xx`/`3xx` requests are always logged in `errors_and_slow` mode. |
| `GATEWAY_ACCESS_LOG_SAMPLE_RATE` | `0` | Finite float `0`–`1` | Deterministic fraction of fast (`< threshold`), non-error (`< 400`) requests logged in `errors_and_slow` mode. |
| `GATEWAY_ACCESS_LOG_MAX_PER_SECOND` | `50` | Integer `>= 0` (`0` disables) | Per-`Outcome` cap/second enforced on all error access logs (`status >= 400`) across **every** mode (`all` and `errors_and_slow`). |

### Deterministic Request Sampling
In `errors_and_slow` mode, fast non-error requests are sampled via `logging.ShouldSample(requestID, rate)` using 64-bit FNV-1a plus a SplitMix64 avalanche finalizer. Decisions require zero locks or RNG state and are deterministic per `request_id`.

### Per-Outcome Suppression & Metric Coupling
- Rather than instantiating `tokenbucket.Limiter` (whose background janitor goroutine requires an explicit `Close()` lifecycle hook missing from standard `func(http.Handler) http.Handler` middleware wrappers), `logging.ErrorLogLimiter` uses a **fixed 17-slot `[len(allOutcomes)]outcomeSlot` array** backed by 1-second fixed windows and atomic `suppressed` counters (`atomic.Int64`).
- Saturating one outcome (e.g., a `rate_limited` flood) **never suppresses** independent error outcomes (`upstream_error`, `circuit_open`, etc.).
- Every dropped log increments **`gateway_access_log_suppressed_total{outcome}`** immediately via `middleware.AccessLogObserver`. On the next permitted log of that `outcome`, `suppressed=<N>` is emitted and the atomic counter resets to `0`.

---

## 3. Request Correlation (`logging.FromContext`) & Secret Redaction

- **`RequestIDWithLogger(logger)`** (`internal/server`) binds `logger.With(slog.String("request_id", id))` into request context via `logging.NewContext`, inheriting `instance` from the startup logger.
- All request-path warnings/errors across `middleware/{bodylimit,ratelimit,shed,recover}`, `proxy/{errors,proxy,retry}` retrieve the scoped logger with `logging.FromContext(ctx, fallback)` rather than passing `request_id` manually at each call site. (`RecoverWithHook` sits outside `RequestID` to catch panics early and attaches `request_id` from response headers when absent in context.)
- **Secret redaction:**
  - Startup emits **one** `msg: "starting"` record carrying `version`, `instance`, `admin_addr`, `limiter_backend`, and the effective `config.Config` via `Config.LogValue()`. `RedisConfig.Password` is masked as `"[REDACTED]"` in `String()`, `Format()`, and `LogValue()`.
  - Inbound query strings (`?token=...`) are never passed to logs; raw API keys (`X-API-Key`) and full SHA-256 digests are never logged (`api_key_label` only).

### Audited Request-Path Log Call Sites
- `internal/middleware/accesslog.go`: access log completion (`request`)
- `internal/middleware/recover.go`: panic recovery (`panic recovered`, `ERROR` + `instance` + `request_id`)
- `internal/middleware/bodylimit.go`: `413` body size exceeded
- `internal/middleware/ratelimit.go`: invalid API key (`401`), client identification error, missing policy, client cancel (`DEBUG`), limiter error (`503`)
- `internal/middleware/shed.go`: global/pool concurrency shed (`503`), queue timeout (`503`), queued cancel (`DEBUG`)
- `internal/proxy/errors.go`: client cancellation (`DEBUG`), upstream error/timeout mapping (`ERROR`, cleaned path)
- `internal/proxy/proxy.go`: circuit-open `503`, no-healthy-upstream `503`
- `internal/proxy/retry.go`: alternate-instance retry attempt (`DEBUG`, using `"upstream"` attribute so `"instance"` stays reserved for the gateway replica)
- Non-request lifecycle loggers retained with `instance`: `ratelimit/fallback/detector.go` transitions, `router/snapshot.go` circuit-breaker state transitions (`OnStateChange`), `upstream/checker.go` active probes (also updated to emit `"upstream"`), and `server/server.go` shutdown/http.Server errors.

---

## 4. Measured Overhead (`BenchmarkAccessLog*`)

Measured on Windows `amd64` (`13th Gen Intel Core i7-13700HX`, writing to `io.Discard` through `RequestIDWithLogger -> AccessLogWithOptions`):

- `BenchmarkAccessLogAll`: `3023 ns/op`, `2569 B/op`, `25 allocs/op`
- `BenchmarkAccessLogErrorsAndSlowFastPath` (skipped fast 200 OK): `1642 ns/op`, `1978 B/op`, `23 allocs/op`
- `BenchmarkAccessLogOff` (`off` mode, baseline wrapper cost): `1978 B/op`, `23 allocs/op`

*(Of the `23` baseline allocations per call in the harness, header cloning in `RequestID`, `httptest.NewRequest` fields/headers, and `reqinfo.Info` account for the fixed wrapper cost; `slog.LogAttrs` formatting adds only `2 allocs / 591 B/op` when an access log is actually emitted.)*

---

## 5. Verbatim Sample Log Lines

Captured directly from running the compiled `app` and `middleware` test suites (`-format=json`):

**1. Startup with effective redacted `config.Config`:**
```json
{"time":"2026-12-03T17:41:01.8714655+05:30","level":"INFO","msg":"starting","instance":"gw-log-test","version":"dev","listen_addr":"127.0.0.1:50100","admin_addr":"","routes_file":"C:\\Users\\VIMAL_~1\\AppData\\Local\\Temp\\TestAppStartupConfigLogRedactionAndRequestCorrelation4229444567\\001\\routes.json","limiter_backend":"local","routes":1,"pools":1,"log_level":"debug","config":{"admin_addr":"","routes_file":"C:\\Users\\VIMAL_~1\\AppData\\Local\\Temp\\TestAppStartupConfigLogRedactionAndRequestCorrelation4229444567\\001\\routes.json","limiter_max_keys":1000,"limiter_backend":"local","instance_id":"gw-log-test","server":{"listen_addr":"127.0.0.1:50100","shutdown_timeout":2000000000,"read_header_timeout":2000000000,"read_timeout":5000000000,"write_timeout":10000000000,"idle_timeout":10000000000,"request_timeout":5000000000,"max_connections":100,"max_in_flight":100,"queue_size":0,"queue_timeout":0,"max_request_body_bytes":1048576,"max_header_bytes":65536},"proxy":{"dial_timeout":1000000000,"tls_handshake_timeout":2000000000,"response_header_timeout":2000000000,"idle_conn_timeout":10000000000,"max_idle_conns":16,"max_idle_conns_per_host":16},"log":{"level":"debug","format":"json","access_log_mode":"all","access_log_slow_threshold":1000000000,"access_log_sample_rate":0,"access_log_max_per_second":50},"redis":{"addr":"","password":"[REDACTED]","db":0,"key_prefix":"","pool_size":0,"min_idle_conns":0,"dial_timeout":0,"read_timeout":0,"write_timeout":0,"pool_timeout":0,"op_timeout":0,"require_on_start":false},"fallback":{"redis_failure_threshold":0,"redis_probe_interval":0,"redis_probe_max_interval":0,"expected_replicas":0,"safety_percent":0,"lease_ttl":0}}}
```

**2. Health endpoint (`/healthz`) omitting inapplicable pipeline fields:**
```json
{"time":"2026-12-03T17:41:01.8876577+05:30","level":"INFO","msg":"request","instance":"gw-log-test","request_id":"2e6cba5f1ddcb9497f4f1aa04fccdf2f","method":"GET","path":"/healthz","status":200,"bytes":15,"duration_ms":0,"remote_addr":"127.0.0.1:50104"}
```

**3. Correlated upstream retry + API-key `200` proxied request (`request_id: "e2e-req-987"`, query `?token=querysecret` stripped):**
```json
{"time":"2026-12-03T17:41:01.8968657+05:30","level":"DEBUG","msg":"retrying request on alternate upstream instance","instance":"gw-log-test","request_id":"e2e-req-987","attempt":2,"upstream":"127.0.0.1:50099","reason":"retry_status"}
{"time":"2026-12-03T17:41:01.897597+05:30","level":"INFO","msg":"request","instance":"gw-log-test","request_id":"e2e-req-987","method":"GET","path":"/items/42","status":200,"bytes":7,"duration_ms":9.9393,"route":"items","pool":"app-pool","upstream":"http://127.0.0.1:50099","outcome":"proxied","policy":"pro","client_type":"key","api_key_label":"acme-prod","ratelimit":"allowed","ratelimit_source":"local","attempts":2,"upstream_duration_ms":1.2866,"remote_addr":"127.0.0.1:50104"}
```

**4. Rate-limited (`429`) access log:**
```json
{"time":"2026-12-03T17:30:56.2272252+05:30","level":"INFO","msg":"request","request_id":"17d6d906fb0cc32765532a15c3d6ba0d","method":"GET","path":"/denied","status":429,"bytes":0,"duration_ms":150,"outcome":"rate_limited","remote_addr":"192.0.2.1:1234"}
```
