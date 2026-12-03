// Package reqinfo holds the single per-request mutable record populated across gateway layers
// so outer observability middlewares (Metrics, AccessLog) can read outcomes determined by
// inner layers without wrapping extra context values on the hot path.
package reqinfo

// Outcome classifies the terminal result of a gateway request into a fixed bounded set.
type Outcome string

const (
	// OutcomeUnknown indicates no layer set an outcome and fallback heuristics could not classify it.
	OutcomeUnknown Outcome = "unknown"
	// OutcomeProxied indicates an upstream instance returned a response (any HTTP status).
	OutcomeProxied Outcome = "proxied"
	// OutcomeNoRoute indicates no configured route matched the request host and path.
	OutcomeNoRoute Outcome = "no_route"
	// OutcomeUnauthorized indicates X-API-Key authentication failed.
	OutcomeUnauthorized Outcome = "unauthorized"
	// OutcomeRateLimited indicates the client exhausted its rate-limit quota (429).
	OutcomeRateLimited Outcome = "rate_limited"
	// OutcomeLimiterUnavailable indicates the rate limiter failed or was unavailable under fail_closed (503).
	OutcomeLimiterUnavailable Outcome = "limiter_unavailable"
	// OutcomeShedOverloaded indicates the global concurrency limit shed the request (503).
	OutcomeShedOverloaded Outcome = "shed_overloaded"
	// OutcomeShedPoolOverloaded indicates the per-pool bulkhead shed the request (503).
	OutcomeShedPoolOverloaded Outcome = "shed_pool_overloaded"
	// OutcomeShedQueueTimeout indicates an overload wait queue timed out before acquiring a slot (503).
	OutcomeShedQueueTimeout Outcome = "shed_queue_timeout"
	// OutcomeNoHealthyUpstream indicates every instance in the target pool failed health checks (503).
	OutcomeNoHealthyUpstream Outcome = "no_healthy_upstream"
	// OutcomeCircuitOpen indicates healthy instances exist but all have open circuit breakers (503).
	OutcomeCircuitOpen Outcome = "circuit_open"
	// OutcomeUpstreamError indicates a pre-header transport or invalid-response failure (502).
	OutcomeUpstreamError Outcome = "upstream_error"
	// OutcomeUpstreamTimeout indicates the per-attempt header timer fired before headers arrived (504).
	OutcomeUpstreamTimeout Outcome = "upstream_timeout"
	// OutcomeDeadlineExceeded indicates the overall route or gateway request deadline elapsed (504).
	OutcomeDeadlineExceeded Outcome = "deadline_exceeded"
	// OutcomeClientCanceled indicates the downstream client disconnected or canceled its context.
	OutcomeClientCanceled Outcome = "client_canceled"
	// OutcomeRequestTooLarge indicates the request body exceeded GATEWAY_MAX_REQUEST_BODY_BYTES (413).
	OutcomeRequestTooLarge Outcome = "request_too_large"
	// OutcomePanic indicates the downstream handler panicked.
	OutcomePanic Outcome = "panic"
)
