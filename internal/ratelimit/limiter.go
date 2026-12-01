// Package ratelimit defines the rate-limiter interface, decision contract, and clock abstractions.
package ratelimit

import (
	"context"
	"errors"
	"time"
)

// Limiter enforces a rate-limiting policy per key.
// Implementations must be safe for concurrent use by multiple goroutines.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
}

// Decision describes the outcome of a single rate-limit check.
type Decision struct {
	Allowed    bool
	Limit      int           // configured burst/capacity reported to clients
	Remaining  int           // whole tokens left after this decision
	RetryAfter time.Duration // 0 if allowed; time until one token is available if denied
	ResetAfter time.Duration // time until the bucket is full again
}

// ErrTooManyKeys is returned when a local limiter's bounded key capacity is exhausted
// and no idle-full buckets can be evicted to make room.
var ErrTooManyKeys = errors.New("ratelimit: max keys limit exceeded")
