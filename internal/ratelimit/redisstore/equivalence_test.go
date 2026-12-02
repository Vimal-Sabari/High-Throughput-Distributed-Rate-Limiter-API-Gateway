package redisstore_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func absDurationDiff(a, b time.Duration) time.Duration {
	if a > b {
		return a - b
	}
	return b - a
}

// assertDecisionsEquivalent checks that Redis decisions match the local reference limiter:
// Allowed, Limit, and Remaining must match identically, and RetryAfter/ResetAfter must agree within 1us.
func assertDecisionsEquivalent(t *testing.T, step int, got, want ratelimit.Decision) {
	t.Helper()
	if got.Allowed != want.Allowed || got.Limit != want.Limit || got.Remaining != want.Remaining {
		t.Fatalf("step %d mismatch: redis=%+v local=%+v", step, got, want)
	}
	if diff := absDurationDiff(got.RetryAfter, want.RetryAfter); diff > time.Microsecond {
		t.Fatalf("step %d RetryAfter diff %v > 1us: redis=%v local=%v", step, diff, got.RetryAfter, want.RetryAfter)
	}
	if diff := absDurationDiff(got.ResetAfter, want.ResetAfter); diff > time.Microsecond {
		t.Fatalf("step %d ResetAfter diff %v > 1us: redis=%v local=%v", step, diff, got.ResetAfter, want.ResetAfter)
	}
}

func TestEquivalenceTokenBucketWithLocal(t *testing.T) {
	client, _ := redistest.Connect(t)
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed=%d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	// Choose parameters where per_us / rate_milli is an integer number of microseconds so
	// local nanosecond refill and Redis microsecond refill match within <= 1us.
	paramSets := []struct {
		name  string
		rate  int
		per   time.Duration
		burst int
	}{
		{"1_per_1s_burst_3", 1, time.Second, 3},
		{"10_per_1s_burst_5", 10, time.Second, 5},
		{"5_per_500ms_burst_8", 5, 500 * time.Millisecond, 8},
	}

	keys := []string{"eq_k0", "eq_k1", "eq_k2", "eq_k3"}
	ctx := context.Background()

	for idx, ps := range paramSets {
		t.Run(ps.name, func(t *testing.T) {
			clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
			localLim, err := tokenbucket.New(tokenbucket.Config{
				Rate:    ps.rate,
				Per:     ps.per,
				Burst:   ps.burst,
				MaxKeys: 64,
				Shards:  4,
				Clock:   clk,
			})
			if err != nil {
				t.Fatalf("local tokenbucket.New: %v", err)
			}
			defer localLim.Close()

			redisLim, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
				Rate:     ps.rate,
				Per:      ps.per,
				Burst:    ps.burst,
				PolicyID: fmt.Sprintf("eq_tb_%d", idx),
			}, nil, func() int64 { return clk.Now().UnixMicro() })
			if err != nil {
				t.Fatalf("NewTokenBucketTest: %v", err)
			}

			for step := 0; step < 1000; step++ {
				// Advance in whole milliseconds (including 0ms bursts and occasional multi-second idles).
				switch {
				case rng.IntN(10) == 0:
					clk.Advance(time.Duration(rng.IntN(2500)) * time.Millisecond)
				case rng.IntN(3) == 0:
					// 0ms advance (same millisecond burst)
				default:
					clk.Advance(time.Duration(1+rng.IntN(250)) * time.Millisecond)
				}

				k := keys[rng.IntN(len(keys))]
				want, err := localLim.Allow(ctx, k)
				if err != nil {
					t.Fatalf("step %d local Allow: %v", step, err)
				}
				got, err := redisLim.Allow(ctx, k)
				if err != nil {
					t.Fatalf("step %d redis Allow: %v", step, err)
				}
				assertDecisionsEquivalent(t, step, got, want)
			}
		})
	}
}

func TestEquivalenceSlidingWindowWithLocal(t *testing.T) {
	client, _ := redistest.Connect(t)
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed=%d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))

	paramSets := []struct {
		name   string
		limit  int
		window time.Duration
	}{
		{"limit_3_window_100ms", 3, 100 * time.Millisecond},
		{"limit_10_window_1s", 10, time.Second},
		{"limit_25_window_5s", 25, 5 * time.Second},
	}

	keys := []string{"eq_s0", "eq_s1", "eq_s2"}
	ctx := context.Background()

	for idx, ps := range paramSets {
		t.Run(ps.name, func(t *testing.T) {
			clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
			localLim, err := slidingwindow.New(slidingwindow.Config{
				Limit:   ps.limit,
				Window:  ps.window,
				MaxKeys: 64,
				Shards:  4,
				Clock:   clk,
			})
			if err != nil {
				t.Fatalf("local slidingwindow.New: %v", err)
			}
			defer localLim.Close()

			redisLim, err := redisstore.NewSlidingWindowTest(client, redisstore.SlidingWindowConfig{
				Limit:    ps.limit,
				Window:   ps.window,
				PolicyID: fmt.Sprintf("eq_swl_%d", idx),
			}, nil, func() int64 { return clk.Now().UnixMicro() })
			if err != nil {
				t.Fatalf("NewSlidingWindowTest: %v", err)
			}

			for step := 0; step < 1000; step++ {
				switch {
				case rng.IntN(12) == 0:
					clk.Advance(ps.window)
				case rng.IntN(4) == 0:
					// 0ms advance (multiple requests on identical microsecond)
				default:
					clk.Advance(time.Duration(1+rng.IntN(80)) * time.Millisecond)
				}

				k := keys[rng.IntN(len(keys))]
				want, err := localLim.Allow(ctx, k)
				if err != nil {
					t.Fatalf("step %d local Allow: %v", step, err)
				}
				got, err := redisLim.Allow(ctx, k)
				if err != nil {
					t.Fatalf("step %d redis Allow: %v", step, err)
				}
				assertDecisionsEquivalent(t, step, got, want)
			}
		})
	}
}
