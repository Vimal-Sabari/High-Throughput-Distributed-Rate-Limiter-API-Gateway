package tokenbucket_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

func newTestLimiter(t *testing.T, cfg tokenbucket.Config) *tokenbucket.Limiter {
	t.Helper()
	l, err := tokenbucket.New(cfg)
	if err != nil {
		t.Fatalf("tokenbucket.New(%+v) unexpected error: %v", cfg, err)
	}
	t.Cleanup(l.Close)
	return l
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name        string
		cfg         tokenbucket.Config
		wantSubstrs []string
	}{
		{
			name:        "zero rate",
			cfg:         tokenbucket.Config{Rate: 0, Per: time.Second, Burst: 1, MaxKeys: 10},
			wantSubstrs: []string{"Rate"},
		},
		{
			name:        "zero per",
			cfg:         tokenbucket.Config{Rate: 10, Per: 0, Burst: 1, MaxKeys: 10},
			wantSubstrs: []string{"Per"},
		},
		{
			name:        "zero burst",
			cfg:         tokenbucket.Config{Rate: 10, Per: time.Second, Burst: 0, MaxKeys: 10},
			wantSubstrs: []string{"Burst"},
		},
		{
			name:        "zero max keys",
			cfg:         tokenbucket.Config{Rate: 10, Per: time.Second, Burst: 1, MaxKeys: 0},
			wantSubstrs: []string{"MaxKeys"},
		},
		{
			name:        "non power of two shards",
			cfg:         tokenbucket.Config{Rate: 10, Per: time.Second, Burst: 1, MaxKeys: 10, Shards: 6},
			wantSubstrs: []string{"Shards"},
		},
		{
			name:        "negative shards and negative idle ttl",
			cfg:         tokenbucket.Config{Rate: 10, Per: time.Second, Burst: 1, MaxKeys: 10, Shards: -4, IdleTTL: -time.Second},
			wantSubstrs: []string{"Shards", "IdleTTL"},
		},
		{
			name:        "multiple errors aggregated",
			cfg:         tokenbucket.Config{Rate: -1, Per: -time.Second, Burst: 0, MaxKeys: 0, Shards: 3},
			wantSubstrs: []string{"Rate", "Per", "Burst", "MaxKeys", "Shards"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tokenbucket.New(tc.cfg)
			if err == nil {
				t.Fatal("New() expected error, got nil")
			}
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error %q missing %q", err.Error(), sub)
				}
			}
		})
	}
}

func TestTokenBucketRefillBoundariesAndOverflow(t *testing.T) {
	ctx := context.Background()

	t.Run("starts full and refills 1 token per 1/rate seconds", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: 10, Per: time.Second, Burst: 3, MaxKeys: 64, Clock: clk,
		})

		for i := 0; i < 3; i++ {
			d, err := l.Allow(ctx, "k")
			if err != nil || !d.Allowed {
				t.Fatalf("burst request %d failed: %+v, %v", i, d, err)
			}
		}
		if d, _ := l.Allow(ctx, "k"); d.Allowed {
			t.Fatal("expected 4th request to be denied")
		}

		// 1ns before 100ms refill instant -> still denied.
		clk.Advance(100*time.Millisecond - time.Nanosecond)
		dBefore, err := l.Allow(ctx, "k")
		if err != nil || dBefore.Allowed {
			t.Fatalf("1ns before refill expected denied, got %+v, %v", dBefore, err)
		}
		if dBefore.RetryAfter != time.Nanosecond {
			t.Fatalf("RetryAfter = %v, want 1ns", dBefore.RetryAfter)
		}

		// Advance 1ns -> exact refill instant -> allowed.
		clk.Advance(time.Nanosecond)
		dAt, err := l.Allow(ctx, "k")
		if err != nil || !dAt.Allowed {
			t.Fatalf("at exact refill instant expected allowed, got %+v, %v", dAt, err)
		}
		if dAt.Remaining != 0 {
			t.Fatalf("Remaining = %d, want 0", dAt.Remaining)
		}
		if dAt.ResetAfter != 300*time.Millisecond {
			t.Fatalf("ResetAfter = %v, want 300ms", dAt.ResetAfter)
		}
	})

	t.Run("partial progress accumulates and never exceeds burst even after huge idle", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: 2, Per: time.Second, Burst: 4, MaxKeys: 64, Clock: clk,
		})

		for i := 0; i < 4; i++ {
			_, _ = l.Allow(ctx, "k")
		}

		// Advance 300ms (0.6 tokens) + 200ms (0.4 tokens) = 1.0 token.
		clk.Advance(300 * time.Millisecond)
		if d, _ := l.Allow(ctx, "k"); d.Allowed {
			t.Fatal("expected denied at 300ms")
		}
		clk.Advance(200 * time.Millisecond)
		if d, _ := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatal("expected allowed at 500ms from accumulated fractional progress")
		}

		// Advance 100 years -> must clamp without overflow and never exceed Burst (4).
		clk.Advance(100 * 365 * 24 * time.Hour)
		for i := 0; i < 4; i++ {
			d, err := l.Allow(ctx, "k")
			if err != nil || !d.Allowed || d.Remaining != 3-i {
				t.Fatalf("post-huge-idle request %d = (%+v, %v)", i, d, err)
			}
		}
		if d, _ := l.Allow(ctx, "k"); d.Allowed {
			t.Fatal("expected denied after exhausting Burst post-idle")
		}
	})

	t.Run("retry_after rounds up on non-integer nanosecond periods", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: 3, Per: time.Second, Burst: 1, MaxKeys: 64, Clock: clk,
		})
		_, _ = l.Allow(ctx, "k")
		d, err := l.Allow(ctx, "k")
		if err != nil || d.Allowed {
			t.Fatalf("expected denial, got %+v, %v", d, err)
		}
		// 1s / 3 = 333,333,333.333... ns -> rounded up = 333,333,334 ns.
		want := 333333334 * time.Nanosecond
		if d.RetryAfter != want {
			t.Fatalf("RetryAfter = %v, want %v", d.RetryAfter, want)
		}
		clk.Advance(d.RetryAfter)
		if okD, _ := l.Allow(ctx, "k"); !okD.Allowed {
			t.Fatal("waiting RetryAfter did not admit next token")
		}
	})
}

func TestNoDriftOverTenMinutesOneMsSteps(t *testing.T) {
	cases := []struct {
		name  string
		rate  int
		per   time.Duration
		burst int
		want  int
	}{
		{
			name:  "7_per_second_burst_2",
			rate:  7,
			per:   time.Second,
			burst: 2,
			want:  2 + 7*600,
		},
		{
			name:  "1_per_3_seconds_sub_millitoken_steps",
			rate:  1,
			per:   3 * time.Second,
			burst: 2,
			want:  2 + 200,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
			l := newTestLimiter(t, tokenbucket.Config{
				Rate: tc.rate, Per: tc.per, Burst: tc.burst, MaxKeys: 64, Clock: clk,
			})

			ctx := context.Background()
			admitted := 0

			// Drain initial burst at t=0.
			for {
				d, err := l.Allow(ctx, "drift-key")
				if err != nil {
					t.Fatalf("Allow error: %v", err)
				}
				if !d.Allowed {
					break
				}
				admitted++
			}

			const totalDuration = 10 * time.Minute
			const step = time.Millisecond
			steps := int(totalDuration / step) // 600,000 steps

			for i := 0; i < steps; i++ {
				clk.Advance(step)
				if d, _ := l.Allow(ctx, "drift-key"); d.Allowed {
					admitted++
				}
			}

			diff := admitted - tc.want
			if diff < -1 || diff > 1 {
				t.Fatalf("admitted = %d, theoretical = %d (drift = %d > 1 token)", admitted, tc.want, diff)
			}
		})
	}
}

func TestClockBackwardsDoesNotCorruptState(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, tokenbucket.Config{
		Rate: 1, Per: time.Second, Burst: 2, MaxKeys: 64, Clock: clk,
	})

	ctx := context.Background()
	_, _ = l.Allow(ctx, "k") // remaining = 1

	// Move clock backwards by 10s.
	clk.Advance(-10 * time.Second)
	d, err := l.Allow(ctx, "k")
	if err != nil || !d.Allowed || d.Remaining != 0 {
		t.Fatalf("after clock backwards expected Allowed=true Remaining=0, got %+v, %v", d, err)
	}

	// Still backwards relative to original lastRefill -> denied.
	if d2, _ := l.Allow(ctx, "k"); d2.Allowed {
		t.Fatal("expected denied while clock is still behind lastRefill")
	}

	// Return to original + 1s -> 1 token refilled.
	clk.Advance(11 * time.Second)
	if d3, _ := l.Allow(ctx, "k"); !d3.Allowed {
		t.Fatal("expected allowed once clock moved 1s past lastRefill")
	}
}

func TestMaxKeysAndLosslessEviction(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, tokenbucket.Config{
		Rate:    10,
		Per:     time.Second,
		Burst:   2,
		MaxKeys: 3,
		Shards:  1, // single shard makes exact MaxKeys testing deterministic
		Clock:   clk,
	})

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		key := fmt.Sprintf("active-%d", i)
		d, err := l.Allow(ctx, key)
		if err != nil || !d.Allowed {
			t.Fatalf("key %s failed: %+v, %v", key, d, err)
		}
	}

	// Shard is full of non-idle buckets (1 token left each, not full) -> ErrTooManyKeys.
	if _, err := l.Allow(ctx, "overflow"); !errors.Is(err, ratelimit.ErrTooManyKeys) {
		t.Fatalf("expected ErrTooManyKeys, got %v", err)
	}

	// Advance clock enough to refill those 1-missing-token buckets (>= 200ms fills Burst=2 from 0).
	clk.Advance(250 * time.Millisecond)

	// Inserting a new key sweeps idle-full buckets losslessly and succeeds.
	d, err := l.Allow(ctx, "new-key")
	if err != nil || !d.Allowed {
		t.Fatalf("expected lossless eviction to make room for new-key, got %+v, %v", d, err)
	}

	// Deterministic Sweep() clears idle-full buckets too.
	clk.Advance(300 * time.Millisecond)
	if evicted := l.Sweep(); evicted == 0 {
		t.Fatal("expected Sweep() to evict idle-full buckets")
	}
}

func TestAllocations(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, tokenbucket.Config{
		Rate: 1_000_000, Per: time.Second, Burst: 1_000_000, MaxKeys: 1024, Clock: clk,
	})

	ctx := context.Background()
	if _, err := l.Allow(ctx, "hot-key"); err != nil {
		t.Fatalf("warmup Allow error: %v", err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		d, err := l.Allow(ctx, "hot-key")
		if err != nil || !d.Allowed {
			t.Fatalf("Allow failed: %+v, %v", d, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Allow on existing key allocated %.2f times per call, want 0", allocs)
	}
}

func TestConcurrencySingleKeyAndRealClockAndManyKeys(t *testing.T) {
	ctx := context.Background()

	t.Run("64 goroutines frozen clock admit exact Burst", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		const burst = 50
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: 100, Per: time.Second, Burst: burst, MaxKeys: 128, Clock: clk,
		})

		var admitted atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 64; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					if d, err := l.Allow(ctx, "single-hot"); err == nil && d.Allowed {
						admitted.Add(1)
					}
				}
			}()
		}
		wg.Wait()

		if got := admitted.Load(); got != burst {
			t.Fatalf("admitted = %d, want exact Burst %d", got, burst)
		}
	})

	t.Run("real clock 200ms upper bound", func(t *testing.T) {
		const (
			rate  = 100
			per   = time.Second
			burst = 10
		)
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: rate, Per: per, Burst: burst, MaxKeys: 128,
		})

		var admitted atomic.Int64
		start := time.Now()
		deadline := start.Add(200 * time.Millisecond)

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					if d, err := l.Allow(ctx, "real-clock-key"); err == nil && d.Allowed {
						admitted.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)

		maxExpected := int64(burst) + int64(float64(rate)*elapsed.Seconds()) + 1
		if got := admitted.Load(); got > maxExpected {
			t.Fatalf("admitted = %d exceeded upper bound %d (elapsed=%v)", got, maxExpected, elapsed)
		}
	})

	t.Run("many keys concurrent under race", func(t *testing.T) {
		l := newTestLimiter(t, tokenbucket.Config{
			Rate: 100, Per: time.Second, Burst: 10, MaxKeys: 4096,
		})
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					key := fmt.Sprintf("user-%d-%d", id, i%10)
					_, _ = l.Allow(ctx, key)
				}
			}(g)
		}
		wg.Wait()
	})
}

func TestJanitorStopsCleanlyAndAllowWorksAfterClose(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseline := runtime.NumGoroutine()

	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := tokenbucket.New(tokenbucket.Config{
		Rate:            10,
		Per:             time.Second,
		Burst:           2,
		MaxKeys:         64,
		JanitorInterval: 10 * time.Millisecond,
		Clock:           clk,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}

	time.Sleep(30 * time.Millisecond)
	l.Close()
	l.Close() // idempotent

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > baseline+1 {
		t.Fatalf("goroutine leak after Close: got %d, baseline %d", n, baseline)
	}

	// Allow after Close still enforces rate limits.
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if d, err := l.Allow(ctx, "post-close"); err != nil || !d.Allowed {
			t.Fatalf("Allow(%d) after Close failed: %+v, %v", i, d, err)
		}
	}
	if d, err := l.Allow(ctx, "post-close"); err != nil || d.Allowed {
		t.Fatalf("3rd Allow after Close should be denied, got %+v, %v", d, err)
	}
}
