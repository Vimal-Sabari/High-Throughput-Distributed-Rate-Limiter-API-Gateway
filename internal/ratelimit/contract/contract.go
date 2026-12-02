// Package contract provides clock-independent behavioral contract checks that any
// ratelimit.Limiter implementation can run using real time and slow-refill parameters.
package contract

import (
	"context"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

// Factory constructs a fresh Limiter configured for slow-refill testing with the given
// rate, refill/window period, and burst/limit, returning a cleanup callback.
type Factory func(t *testing.T, rate int, per time.Duration, burst int) (ratelimit.Limiter, func())

// RunBehaviorTests verifies the clock-independent Limiter contract invariants:
// full initial burst admission, denial behavior after exhaustion, Decision field
// consistency, and per-key isolation.
func RunBehaviorTests(t *testing.T, name string, factory Factory) {
	t.Helper()

	t.Run(name+"/behavior_contract", func(t *testing.T) {
		// Use a long period so real-time refill/expiry cannot advance during the check.
		lim, cleanup := factory(t, 1, time.Hour, 3)
		defer cleanup()

		ctx := context.Background()
		for i := 0; i < 3; i++ {
			d, err := lim.Allow(ctx, "client-1")
			if err != nil {
				t.Fatalf("Allow(%d) unexpected error: %v", i, err)
			}
			if !d.Allowed {
				t.Fatalf("Allow(%d) expected Allowed=true", i)
			}
			if d.Limit != 3 {
				t.Errorf("Allow(%d) Limit = %d, want 3", i, d.Limit)
			}
			if d.Remaining != 2-i {
				t.Errorf("Allow(%d) Remaining = %d, want %d", i, d.Remaining, 2-i)
			}
			if d.RetryAfter != 0 {
				t.Errorf("Allow(%d) RetryAfter = %v, want 0", i, d.RetryAfter)
			}
			if d.ResetAfter <= 0 {
				t.Errorf("Allow(%d) ResetAfter = %v, want > 0", i, d.ResetAfter)
			}
		}

		denied, err := lim.Allow(ctx, "client-1")
		if err != nil {
			t.Fatalf("Allow(denied) unexpected error: %v", err)
		}
		if denied.Allowed {
			t.Fatal("expected 4th request to be denied")
		}
		if denied.Limit != 3 {
			t.Errorf("denied Limit = %d, want 3", denied.Limit)
		}
		if denied.Remaining != 0 {
			t.Errorf("denied Remaining = %d, want 0", denied.Remaining)
		}
		if denied.RetryAfter <= 0 {
			t.Errorf("denied RetryAfter = %v, want > 0", denied.RetryAfter)
		}
		if denied.ResetAfter <= 0 {
			t.Errorf("denied ResetAfter = %v, want > 0", denied.ResetAfter)
		}
		if denied.RetryAfter > denied.ResetAfter {
			t.Errorf("denied RetryAfter (%v) > ResetAfter (%v)", denied.RetryAfter, denied.ResetAfter)
		}

		// Independent key must start with full capacity and never be affected by client-1.
		other, err := lim.Allow(ctx, "client-2")
		if err != nil || !other.Allowed || other.Remaining != 2 || other.Limit != 3 {
			t.Fatalf("independent key got (%+v, %v), want Allowed=true Remaining=2 Limit=3", other, err)
		}
	})
}
