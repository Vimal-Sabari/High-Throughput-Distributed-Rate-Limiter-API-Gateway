package proxy

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

// BackoffDelay computes full-jitter exponential backoff for retry attempt >= 1:
//
//	cap = min(maxDelay, base * 2^(attempt-1))
//	delay = rand in [0, cap]
func BackoffDelay(attempt int, base, maxDelay time.Duration, randInt64N func(n int64) int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		return 0
	}
	if maxDelay < base {
		maxDelay = base
	}

	capDelay := base
	for i := 1; i < attempt; i++ {
		if capDelay > maxDelay/2 {
			capDelay = maxDelay
			break
		}
		capDelay *= 2
	}
	if capDelay > maxDelay {
		capDelay = maxDelay
	}
	if capDelay <= 0 {
		return 0
	}

	if randInt64N == nil {
		randInt64N = rand.Int64N
	}
	n := int64(capDelay)
	if n == math.MaxInt64 {
		return time.Duration(randInt64N(n))
	}
	return time.Duration(randInt64N(n + 1))
}

// SleepContext waits for d or until ctx is canceled, returning ctx.Err() if interrupted.
func SleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
