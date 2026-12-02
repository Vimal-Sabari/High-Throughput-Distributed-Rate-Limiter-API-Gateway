// Package ratelimit defines the rate-limiter interface, decision contract, and clock abstractions.
package ratelimit

import (
	"context"
	"errors"
	"time"
)

// DecisionSource identifies which authority produced a rate-limit Decision.
type DecisionSource string

const (
	// SourceRedis indicates an authoritative decision returned by Redis.
	SourceRedis DecisionSource = "redis"
	// SourceLocal indicates a fallback decision served by the local bounded limiter.
	SourceLocal DecisionSource = "local"
	// SourceLease indicates a token-bucket decision served from a locally leased chunk.
	SourceLease DecisionSource = "lease"
	// SourceFailOpen indicates an admission granted solely by fail_open policy during outage.
	SourceFailOpen DecisionSource = "fail_open"
)

// Limiter enforces a rate-limiting policy per key.
// Implementations must be safe for concurrent use by multiple goroutines.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
}

// Decision describes the outcome of a single rate-limit check.
type Decision struct {
	Allowed    bool
	Limit      int            // configured burst/capacity reported to clients
	Remaining  int            // whole tokens left after this decision
	RetryAfter time.Duration  // 0 if allowed; time until one token is available if denied
	ResetAfter time.Duration  // time until the bucket is full again
	Source     DecisionSource // optional decision provenance (empty for standalone local primaries)
}

// ErrTooManyKeys is returned when a local limiter's bounded key capacity is exhausted
// and no idle-full buckets can be evicted to make room.
var ErrTooManyKeys = errors.New("ratelimit: max keys limit exceeded")
