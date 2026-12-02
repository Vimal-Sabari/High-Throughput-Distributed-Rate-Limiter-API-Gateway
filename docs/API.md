# Gateway HTTP API Reference

This document specifies gateway-owned endpoints, rate-limit headers, and all gateway-generated error responses as of **Module 12**.

## Gateway-Owned Endpoints

### `GET /healthz`
Handled locally by the gateway (never proxied and never shadowed by a `"/"` catch-all route).

- **Response `200 OK`**:
  ```json
  {"status":"ok"}
  ```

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
| `Retry-After` | `429`, `503` (`no_healthy_upstream`, `circuit_open`) | Integer seconds (rounded up, `>= 1`) before retrying (`circuit_open` uses earliest open-breaker recovery delay). |
| `Cache-Control` | `401`, `429`, `503` (`rate_limiter_unavailable`) | `no-store` to prevent downstream caches from caching rejected responses. |

## Gateway-Generated Error Status Codes

All gateway-generated errors return `Content-Type: application/json; charset=utf-8` and never expose internal error details, raw API keys, or full key hashes.

| Status Code | Error Code (`error`) | Cause | Response Body |
| --- | --- | --- | --- |
| `401 Unauthorized` | `invalid_api_key` | `X-API-Key` is empty, `> 256` bytes, duplicated, or unrecognized. | `{"error":"invalid_api_key","request_id":"<id>"}` |
| `404 Not Found` | `no_route` | No configured route matches `(Host, cleaned Path)`. | `{"error":"no_route","request_id":"<id>"}` |
| `429 Too Many Requests` | `rate_limit_exceeded` | Client exhausted its policy quota; includes `RateLimit-*`, `Retry-After`, and `Cache-Control: no-store`. | `{"error":"rate_limit_exceeded","request_id":"<id>","retry_after_seconds":<N>}` |
| `502 Bad Gateway` | `bad_gateway` | Upstream connection error, TLS failure, or invalid upstream response before headers. | `{"error":"bad_gateway","request_id":"<id>"}` |
| `503 Service Unavailable` | `no_healthy_upstream` | All instances in the matched upstream pool failed active health checks (includes `Retry-After: 1`). | `{"error":"no_healthy_upstream","request_id":"<id>"}` |
| `503 Service Unavailable` | `circuit_open` | At least one healthy instance exists, but every healthy instance's circuit breaker is `open` (includes rounded-up `Retry-After >= 1`). | `{"error":"circuit_open","request_id":"<id>"}` |
| `503 Service Unavailable` | `rate_limiter_unavailable` | Redis unavailable under `fail_closed` (or exhausted `lease` / local `ErrTooManyKeys` fallback); includes `Retry-After: 1`. | `{"error":"rate_limiter_unavailable","request_id":"<id>"}` |
| `504 Gateway Timeout` | `gateway_timeout` (`"gateway timeout"`) | Request exceeded `GATEWAY_REQUEST_TIMEOUT` before upstream headers arrived. | `{"error":"gateway timeout","request_id":"<id>"}` |
