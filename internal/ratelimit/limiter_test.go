package ratelimit_test

import (
	"context"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/contract"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

type limiterFactory func(t *testing.T, clk *ratelimit.FakeClock, rate int, per time.Duration, burst int) (ratelimit.Limiter, func())

// runLimiterContractTests verifies behavioral invariants required of every Limiter implementation.
// Module 09 (Redis limiter) can plug an additional factory into this suite.
func runLimiterContractTests(t *testing.T, name string, factory limiterFactory) {
	t.Helper()

	t.Run(name+"/burst_and_deny_contract", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		lim, cleanup := factory(t, clk, 10, time.Second, 3)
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
				t.Errorf("Limit = %d, want 3", d.Limit)
			}
			if d.Remaining != 2-i {
				t.Errorf("Remaining = %d, want %d", d.Remaining, 2-i)
			}
			if d.RetryAfter != 0 {
				t.Errorf("RetryAfter = %v, want 0", d.RetryAfter)
			}
		}

		denied, err := lim.Allow(ctx, "client-1")
		if err != nil {
			t.Fatalf("Allow(denied) unexpected error: %v", err)
		}
		if denied.Allowed {
			t.Fatal("expected 4th request to be denied")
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

		// Independent key must still start with full burst.
		other, err := lim.Allow(ctx, "client-2")
		if err != nil || !other.Allowed || other.Remaining != 2 {
			t.Fatalf("independent key got (%+v, %v), want Allowed=true Remaining=2", other, err)
		}

		// Waiting RetryAfter must admit one request.
		clk.Advance(denied.RetryAfter)
		recovered, err := lim.Allow(ctx, "client-1")
		if err != nil || !recovered.Allowed {
			t.Fatalf("after RetryAfter got (%+v, %v), want Allowed=true", recovered, err)
		}
	})
}

func TestLimiterContract(t *testing.T) {
	runLimiterContractTests(t, "tokenbucket", func(t *testing.T, clk *ratelimit.FakeClock, rate int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		l, err := tokenbucket.New(tokenbucket.Config{
			Rate:    rate,
			Per:     per,
			Burst:   burst,
			MaxKeys: 1024,
			Clock:   clk,
		})
		if err != nil {
			t.Fatalf("tokenbucket.New error: %v", err)
		}
		return l, l.Close
	})

	runLimiterContractTests(t, "slidingwindow", func(t *testing.T, clk *ratelimit.FakeClock, rate int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		// With burst == rate == 3 and window == per / (rate/burst), wait: in contract test
		// rate=10, per=1s, burst=3 -> after 3 requests at t=0, slidingwindow would wait 1s
		// (not 100ms) for the oldest of 3 to expire! Notice RetryAfter returned by the limiter
		// itself IS tested: clk.Advance(denied.RetryAfter) must admit the next request!
		l, err := slidingwindow.New(slidingwindow.Config{
			Limit:   burst,
			Window:  per,
			MaxKeys: 1024,
			Clock:   clk,
		})
		if err != nil {
			t.Fatalf("slidingwindow.New error: %v", err)
		}
		return l, l.Close
	})

	contract.RunBehaviorTests(t, "tokenbucket", func(t *testing.T, rate int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		l, err := tokenbucket.New(tokenbucket.Config{
			Rate:    rate,
			Per:     per,
			Burst:   burst,
			MaxKeys: 1024,
		})
		if err != nil {
			t.Fatalf("tokenbucket.New error: %v", err)
		}
		return l, l.Close
	})

	contract.RunBehaviorTests(t, "slidingwindow", func(t *testing.T, _ int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		l, err := slidingwindow.New(slidingwindow.Config{
			Limit:   burst,
			Window:  per,
			MaxKeys: 1024,
		})
		if err != nil {
			t.Fatalf("slidingwindow.New error: %v", err)
		}
		return l, l.Close
	})
}
