package proxy

import (
	"context"
	"errors"
	"net/http"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

type attemptCtxKey struct{}

// AttemptState carries the target instance, breaker permit, and failure statuses for
// one upstream attempt in the request context.
type AttemptState struct {
	Instance        *upstream.Instance
	Permit          *breaker.Permit
	FailureStatuses []int
}

// WithAttempt stores state in ctx so BreakerTransport can classify the RoundTrip result.
func WithAttempt(ctx context.Context, state *AttemptState) context.Context {
	return context.WithValue(ctx, attemptCtxKey{}, state)
}

// AttemptFromContext extracts the AttemptState attached for the current attempt.
func AttemptFromContext(ctx context.Context) (*AttemptState, bool) {
	if ctx == nil {
		return nil, false
	}
	st, ok := ctx.Value(attemptCtxKey{}).(*AttemptState)
	return st, ok && st != nil
}

// BreakerTransport wraps an underlying http.RoundTripper to record per-attempt circuit breaker
// outcomes synchronously after response headers arrive (or fail to arrive) without buffering
// response bodies or counting post-header body streaming errors.
type BreakerTransport struct {
	base http.RoundTripper
}

// NewBreakerTransport wraps base with per-attempt circuit breaker classification.
func NewBreakerTransport(base http.RoundTripper) *BreakerTransport {
	return &BreakerTransport{base: base}
}

// RoundTrip executes the attempt on base and reports Success, Failure, or Ignore to AttemptState.Permit.
func (t *BreakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.base == nil {
		return nil, errors.New("proxy: BreakerTransport has nil base RoundTripper")
	}
	att, ok := AttemptFromContext(req.Context())
	if !ok || att.Permit == nil {
		return t.base.RoundTrip(req)
	}

	resp, err := t.base.RoundTrip(req)
	out := ClassifyAttempt(req.Context(), resp, err, att.FailureStatuses)
	att.Permit.Done(out)
	return resp, err
}

// ClassifyAttempt maps a single RoundTrip result (before body streaming) to a breaker.Outcome:
//   - context.Canceled -> OutcomeIgnore (caller canceled; does not penalize healthy instance)
//   - gateway DeadlineExceeded before headers or any transport error -> OutcomeFailure
//   - HTTP status in failureStatuses (default [502, 503, 504]) -> OutcomeFailure
//   - any other HTTP response (including 4xx and plain 500 if omitted from failureStatuses) -> OutcomeSuccess
func ClassifyAttempt(ctx context.Context, resp *http.Response, err error, failureStatuses []int) breaker.Outcome {
	if err != nil {
		if errors.Is(err, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled)) {
			return breaker.OutcomeIgnore
		}
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return breaker.OutcomeIgnore
		}
		return breaker.OutcomeFailure
	}
	if resp == nil {
		return breaker.OutcomeFailure
	}
	for _, code := range failureStatuses {
		if resp.StatusCode == code {
			return breaker.OutcomeFailure
		}
	}
	return breaker.OutcomeSuccess
}
