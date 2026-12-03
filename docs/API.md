# Gateway HTTP API Reference

This document specifies gateway-owned endpoints (public & admin), rate-limit headers, status/outcome pairs, and gateway-generated error responses as of **Module 14**.

## Gateway-Owned Endpoints

### Public `GET /healthz`
Handled locally by the gateway (never proxied, never shed, and excluded from request metrics and in-flight tracking).

- **Response `200 OK`**:
  ```json
  {"status":"ok"}
  ```

### Admin Listener (`GATEWAY_ADMIN_ADDR`, default `127.0.0.1:9102`, no auth)
- **`GET` / `HEAD /metrics`**: Prometheus text exposition format for gateway, Go runtime, and process collectors (`405 Method Not Allowed` on other HTTP verbs). Empty `GATEWAY_ADMIN_ADDR` disables the admin listener and metrics completely.
- **`GET` / `HEAD /healthz`**: Admin listener liveness returning `200 {"status":"ok"}` (`405` on other HTTP verbs).
- Unknown paths on the admin listener return `404 Not Found`. Never expose this port publicly.

## Authentication & Client Identification Headers

- **`X-API-Key`** *(optional request header)*:
  - When present, the gateway hashes the key (`SHA-256`) and looks it up in the configured `api_keys` table.
  - Valid keys select the key's bound policy and isolate rate-limit buckets per key label.
  - Empty, oversized (`> 256` bytes), or unknown keys return **`401 Unauthorized`** with **no** fallback to anonymous IP limiting.
- **`X-Request-ID`** *(optional request header, always returned)*:
  - Inbound values up to 128 bytes matching `[A-Za-z0-9._-]+` are preserved; otherwise a fresh 128-bit hex ID is generated.
  - Returned on every response (including `401`, `404`, `429`, `502`, `503`, `504`) and forwarded upstream.

## Rate-Limit Response Headers

For authoritative global decisions (`SourceRedis`) and standalone local-backend primaries, the gateway emits **IETF draft-style** `RateLimit-*` headers (`RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`).

> **Header rules under fallback (`bounded_local` / `lease` / `fail_open`):**
> - On **allowed** requests served from `SourceLocal`, `SourceLease`, or `SourceFailOpen`, **no `RateLimit-*` headers are emitted** (so clients do not mistake a per-replica fallback/lease chunk budget for the global quota).
> - On **`429 Too Many Requests`** from `SourceLocal` or `SourceLease`, **only `Retry-After`** (and `Cache-Control: no-store`) is emitted, without `RateLimit-*` headers.
> - On `context.Canceled` (client disconnected mid-check), nothing is written.

| Header | Emitted On | Value |
| --- | --- | --- |
| `RateLimit-Limit` | Allowed + `429` | Configured `Burst` (`token_bucket`) or `Limit` (`sliding_window`). |
| `RateLimit-Remaining` | Allowed + `429` | Whole tokens/requests remaining after this decision (`>= 0`). |
| `RateLimit-Reset` | Allowed + `429` | Integer seconds (rounded up) until the bucket/window is completely reset (`0` if already full). |
| `Retry-After` | `429`, `503` (`no_healthy_upstream`, `circuit_open`, `overloaded`, `pool_overloaded`, `queue_timeout`, `rate_limiter_unavailable`) | Integer seconds (rounded up, `>= 1`) before retrying (`circuit_open` uses earliest open-breaker recovery delay; overload errors emit `1`). |
| `Cache-Control` | `401`, `413`, `429`, `503` | `no-store` to prevent downstream caches from caching rejected responses. |

## Gateway-Generated Error Status Codes

All gateway-generated errors return `Content-Type: application/json; charset=utf-8` and never expose internal error details, raw API keys, or full key hashes (except `431`, which is emitted directly by Go's `net/http` server before routing).

| Status Code | Error Code (`error`) | Cause | Response Body |
| --- | --- | --- | --- |
| `401 Unauthorized` | `invalid_api_key` | `X-API-Key` is empty, `> 256` bytes, duplicated, or unrecognized. | `{"error":"invalid_api_key","request_id":"<id>"}` |
| `404 Not Found` | `no_route` | No configured route matches `(Host, cleaned Path)`. | `{"error":"no_route","request_id":"<id>"}` |
| `413 Request Entity Too Large` | `request_too_large` | Inbound request body exceeded `GATEWAY_MAX_REQUEST_BODY_BYTES` (`Content-Length` or mid-stream `*http.MaxBytesError`). | `{"error":"request_too_large","request_id":"<id>"}` |
| `429 Too Many Requests` | `rate_limit_exceeded` | Client exhausted its policy quota; includes `RateLimit-*`, `Retry-After`, and `Cache-Control: no-store`. | `{"error":"rate_limit_exceeded","request_id":"<id>","retry_after_seconds":<N>}` |
| `431 Request Header Fields Too Large` | *(net/http default)* | Total request headers exceeded `GATEWAY_MAX_HEADER_BYTES` (+ `net/http` 4 KiB buffer). | Standard `net/http` `431` response |
| `502 Bad Gateway` | `bad_gateway` | Upstream connection error, TLS failure, or invalid upstream response before headers. | `{"error":"bad_gateway","request_id":"<id>"}` |
| `503 Service Unavailable` | `overloaded` | Global in-flight limit (`GATEWAY_MAX_IN_FLIGHT`) and queue (`GATEWAY_QUEUE_SIZE`) saturated (includes `Retry-After: 1`, `Cache-Control: no-store`). | `{"error":"overloaded","request_id":"<id>"}` |
| `503 Service Unavailable` | `pool_overloaded` | Matched pool bulkhead (`max_concurrent`) and pool queue saturated (includes `Retry-After: 1`, `Cache-Control: no-store`). | `{"error":"pool_overloaded","request_id":"<id>"}` |
| `503 Service Unavailable` | `queue_timeout` | Queued request exceeded `GATEWAY_QUEUE_TIMEOUT` or pool `queue_timeout` before a concurrency slot freed (includes `Retry-After: 1`, `Cache-Control: no-store`). | `{"error":"queue_timeout","request_id":"<id>"}` |
| `503 Service Unavailable` | `no_healthy_upstream` | All instances in the matched upstream pool failed active health checks (includes `Retry-After: 1`). | `{"error":"no_healthy_upstream","request_id":"<id>"}` |
| `503 Service Unavailable` | `circuit_open` | At least one healthy instance exists, but every healthy instance's circuit breaker is `open` (includes rounded-up `Retry-After >= 1`). | `{"error":"circuit_open","request_id":"<id>"}` |
| `503 Service Unavailable` | `rate_limiter_unavailable` | Redis unavailable under `fail_closed` (or exhausted `lease` / local `ErrTooManyKeys` fallback); includes `Retry-After: 1`. | `{"error":"rate_limiter_unavailable","request_id":"<id>"}` |
| `504 Gateway Timeout` | `gateway_timeout` (`"gateway timeout"`) | Upstream attempt exceeded `header_timeout` / `UPSTREAM_RESPONSE_HEADER_TIMEOUT`, or request exceeded `route.timeout` / `GATEWAY_REQUEST_TIMEOUT` before headers arrived. | `{"error":"gateway timeout","request_id":"<id>"}` |

## Status & Metric `outcome` Mapping (`gateway_request_outcomes_total`)

| Scenario | HTTP Status | `outcome` Label |
| --- | --- | --- |
| Upstream responded (`2xx`/`4xx`/`5xx`) | Upstream status | `proxied` |
| Unknown route | `404` | `no_route` |
| Invalid/oversized `X-API-Key` | `401` | `unauthorized` |
| Rate-limit quota exhausted | `429` | `rate_limited` |
| Redis unavailable (`fail_closed`) / local `ErrTooManyKeys` | `503` | `limiter_unavailable` |
| Global concurrency cap saturated | `503` | `shed_overloaded` |
| Pool bulkhead saturated | `503` | `shed_pool_overloaded` |
| Global or pool queue timeout | `503` | `shed_queue_timeout` |
| All pool upstreams unhealthy | `503` | `no_healthy_upstream` |
| All healthy instances tripped open | `503` | `circuit_open` |
| Upstream TCP/dial/transport failure | `502` | `upstream_error` |
| Attempt `header_timeout` fired | `504` | `upstream_timeout` |
| Total `route.timeout` / `REQUEST_TIMEOUT` elapsed | `504` | `deadline_exceeded` |
| Client disconnected/canceled context | *(none written / partial)* | `client_canceled` |
| Request body exceeded `MAX_REQUEST_BODY_BYTES` | `413` | `request_too_large` |
| Downstream handler panic recovered | `500` (or partial) | `panic` |
