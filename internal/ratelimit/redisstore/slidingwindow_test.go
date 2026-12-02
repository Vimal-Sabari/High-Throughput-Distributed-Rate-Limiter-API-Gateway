package redisstore_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/contract"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func TestRedisSlidingWindowSemantics(t *testing.T) {
	client, prefix := redistest.Connect(t)
	rdb := client.Cmdable().(*redis.Client)
	ctx := context.Background()

	t.Run("exact_limit_boundary_same_us_and_readonly_denial", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		lim, err := redisstore.NewSlidingWindowTest(client, redisstore.SlidingWindowConfig{
			Limit:    3,
			Window:   time.Second,
			PolicyID: "swl_sem",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewSlidingWindowTest: %v", err)
		}

		// Two requests in the exact same microsecond at t=0 + one at t=+200ms.
		for i := 0; i < 2; i++ {
			d, err := lim.Allow(ctx, "c1")
			if err != nil || !d.Allowed || d.Remaining != 2-i || d.ResetAfter != time.Second {
				t.Fatalf("same-us Allow(%d) = (%+v, %v)", i, d, err)
			}
		}
		clk.Advance(200 * time.Millisecond)
		d3, err := lim.Allow(ctx, "c1")
		if err != nil || !d3.Allowed || d3.Remaining != 0 {
			t.Fatalf("3rd Allow = (%+v, %v)", d3, err)
		}

		key := redisKey(t, prefix, "c1", "swl_sem", redisstore.AlgoSlidingWindow)
		if card, err := rdb.ZCard(ctx, key).Result(); err != nil || card != 3 {
			t.Fatalf("ZCard = %d, err=%v, want 3", card, err)
		}

		wantTTL, err := redisstore.SlidingWindowTTL(time.Second, redisstore.DefaultMargin)
		if err != nil {
			t.Fatalf("SlidingWindowTTL: %v", err)
		}
		if pttl, err := rdb.PTTL(ctx, key).Result(); err != nil || pttl <= wantTTL-time.Second || pttl > wantTTL {
			t.Fatalf("PTTL = %v, err=%v, want near %v", pttl, err, wantTTL)
		}

		// Denied at t=+200ms: retry = oldest(0)+1s-200ms = 800ms, reset = newest(200ms)+1s-200ms = 1s.
		denied, err := lim.Allow(ctx, "c1")
		if err != nil || denied.Allowed || denied.Remaining != 0 ||
			denied.RetryAfter != 800*time.Millisecond || denied.ResetAfter != time.Second {
			t.Fatalf("denied = (%+v, %v)", denied, err)
		}
		if card, err := rdb.ZCard(ctx, key).Result(); err != nil || card != 3 {
			t.Fatalf("denied request must not ZADD: ZCard = %d, want 3", card)
		}

		// Entry at t=0 expires at EXACTLY now == t+1s; 1us earlier it must remain active.
		clk.Advance(800*time.Millisecond - time.Microsecond) // t = 999,999us
		justBefore, err := lim.Allow(ctx, "c1")
		if err != nil || justBefore.Allowed || justBefore.RetryAfter != time.Microsecond {
			t.Fatalf("at 999,999us got (%+v, %v), want denied RetryAfter=1us", justBefore, err)
		}

		clk.Advance(time.Microsecond) // t = 1,000,000us (both t=0 entries expire!)
		atBoundary, err := lim.Allow(ctx, "c1")
		if err != nil || !atBoundary.Allowed || atBoundary.Remaining != 1 {
			t.Fatalf("at exact window boundary got (%+v, %v), want Allowed=true Remaining=1", atBoundary, err)
		}
	})

	t.Run("multi_window_wraparound", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		lim, err := redisstore.NewSlidingWindowTest(client, redisstore.SlidingWindowConfig{
			Limit:    4,
			Window:   500 * time.Millisecond,
			PolicyID: "swl_wrap",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewSlidingWindowTest: %v", err)
		}

		for w := 0; w < 10; w++ {
			for i := 0; i < 4; i++ {
				d, err := lim.Allow(ctx, "wrap_user")
				if err != nil || !d.Allowed || d.Remaining != 3-i {
					t.Fatalf("window %d req %d got (%+v, %v)", w, i, d, err)
				}
				clk.Advance(10 * time.Millisecond)
			}
			denied, err := lim.Allow(ctx, "wrap_user")
			if err != nil || denied.Allowed {
				t.Fatalf("window %d 5th req got (%+v, %v), want denied", w, denied, err)
			}
			clk.Advance(500 * time.Millisecond)
		}
	})
}

func TestRedisSlidingWindowContract(t *testing.T) {
	client, _ := redistest.Connect(t)
	var seq int
	contract.RunBehaviorTests(t, "redis_slidingwindow", func(t *testing.T, _ int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		seq++
		l, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
			Limit:    burst,
			Window:   per,
			PolicyID: fmt.Sprintf("swl_contract_%d", seq),
		})
		if err != nil {
			t.Fatalf("NewSlidingWindow: %v", err)
		}
		return l, func() {}
	})
}
