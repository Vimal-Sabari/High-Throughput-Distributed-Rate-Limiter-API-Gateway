package slidingwindow_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
)

func newTestLimiter(t *testing.T, cfg slidingwindow.Config) *slidingwindow.Limiter {
	t.Helper()
	l, err := slidingwindow.New(cfg)
	if err != nil {
		t.Fatalf("slidingwindow.New(%+v) unexpected error: %v", cfg, err)
	}
	t.Cleanup(l.Close)
	return l
}

func TestConfigValidationAndMemoryGuard(t *testing.T) {
	tests := []struct {
		name        string
		cfg         slidingwindow.Config
		wantSubstrs []string
	}{
		{
			name:        "zero limit",
			cfg:         slidingwindow.Config{Limit: 0, Window: time.Second, MaxKeys: 10},
			wantSubstrs: []string{"Limit"},
		},
		{
			name:        "zero window",
			cfg:         slidingwindow.Config{Limit: 10, Window: 0, MaxKeys: 10},
			wantSubstrs: []string{"Window"},
		},
		{
			name:        "zero max keys",
			cfg:         slidingwindow.Config{Limit: 10, Window: time.Second, MaxKeys: 0},
			wantSubstrs: []string{"MaxKeys"},
		},
		{
			name:        "non power of two shards",
			cfg:         slidingwindow.Config{Limit: 10, Window: time.Second, MaxKeys: 10, Shards: 12},
			wantSubstrs: []string{"Shards"},
		},
		{
			name:        "exceeds default 512 MiB memory ceiling",
			cfg:         slidingwindow.Config{Limit: 10_000, Window: time.Second, MaxKeys: 10_000}, // ~763 MiB
			wantSubstrs: []string{"memory", "ceiling"},
		},
		{
			name:        "huge limit and max keys does not overflow",
			cfg:         slidingwindow.Config{Limit: 1_000_000_000, Window: time.Second, MaxKeys: 1_000_000_000},
			wantSubstrs: []string{"memory", "ceiling"},
		},
		{
			name:        "custom memory ceiling exceeded",
			cfg:         slidingwindow.Config{Limit: 100, Window: time.Second, MaxKeys: 20, MaxMemoryBytes: 8000}, // 100*20*8 = 16000 > 8000
			wantSubstrs: []string{"memory", "8000"},
		},
		{
			name:        "multiple errors aggregated",
			cfg:         slidingwindow.Config{Limit: 0, Window: -time.Second, MaxKeys: 0, Shards: 5},
			wantSubstrs: []string{"Limit", "Window", "MaxKeys", "Shards"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := slidingwindow.New(tc.cfg)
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

func TestExactWindowBoundaryAndDecisionFields(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, slidingwindow.Config{
		Limit:   3,
		Window:  time.Second,
		MaxKeys: 64,
		Clock:   clk,
	})
	ctx := context.Background()

	// t=0: admit 3
	for i := 0; i < 3; i++ {
		if i > 0 {
			clk.Advance(100 * time.Millisecond)
		}
		d, err := l.Allow(ctx, "c1")
		if err != nil || !d.Allowed {
			t.Fatalf("Allow(%d) failed: %+v, %v", i, d, err)
		}
		if d.Limit != 3 || d.Remaining != 2-i || d.RetryAfter != 0 || d.ResetAfter != time.Second {
			t.Fatalf("Allow(%d) unexpected decision: %+v", i, d)
		}
	}
	// Entries at t=0ms, t=100ms, t=200ms. Current clock = t+200ms.

	// Denied requests must NOT be recorded and must return exact RetryAfter and ResetAfter.
	dDenied, err := l.Allow(ctx, "c1")
	if err != nil || dDenied.Allowed {
		t.Fatalf("expected denial at t=200ms, got %+v, %v", dDenied, err)
	}
	// Oldest=0ms -> expires at 1000ms -> RetryAfter = 800ms. Newest=200ms -> empties at 1200ms -> ResetAfter = 1000ms.
	if dDenied.Remaining != 0 || dDenied.RetryAfter != 800*time.Millisecond || dDenied.ResetAfter != time.Second {
		t.Fatalf("unexpected denied decision: %+v", dDenied)
	}

	// Retry repeatedly while denied; must not extend block.
	clk.Advance(799*time.Millisecond + 999_999*time.Nanosecond) // t = 1s - 1ns
	for i := 0; i < 5; i++ {
		dEarly, _ := l.Allow(ctx, "c1")
		if dEarly.Allowed {
			t.Fatalf("1ns before t0+Window should be denied, got %+v", dEarly)
		}
		if dEarly.RetryAfter != time.Nanosecond {
			t.Fatalf("RetryAfter = %v, want 1ns", dEarly.RetryAfter)
		}
	}

	// Advance 1ns -> t = t0 + Window -> oldest entry expires (half-open (now-Window, now]).
	clk.Advance(time.Nanosecond)
	dExact, err := l.Allow(ctx, "c1")
	if err != nil || !dExact.Allowed || dExact.Remaining != 0 {
		t.Fatalf("at t0+Window expected allowed with Remaining=0, got %+v, %v", dExact, err)
	}
}

// fixedWindowRef is used ONLY inside this test to demonstrate the 2x boundary-burst flaw
// of fixed windows compared to the exact sliding-window log.
type fixedWindowRef struct {
	limit       int
	window      time.Duration
	windowStart time.Time
	count       int
}

func (f *fixedWindowRef) allow(now time.Time) bool {
	if now.Sub(f.windowStart) >= f.window {
		f.windowStart = now.Truncate(f.window)
		f.count = 0
	}
	if f.count >= f.limit {
		return false
	}
	f.count++
	return true
}

func TestNoBurstAtBoundaryVsFixedWindow(t *testing.T) {
	const limit = 5
	const window = time.Second

	start := time.Unix(1_700_000_000, 0) // aligned to 1s boundary
	clk := ratelimit.NewFakeClock(start)
	sw := newTestLimiter(t, slidingwindow.Config{
		Limit: limit, Window: window, MaxKeys: 64, Clock: clk,
	})
	fw := &fixedWindowRef{limit: limit, window: window, windowStart: start}

	ctx := context.Background()
	clk.Set(start.Add(999 * time.Millisecond))

	fwAdmitted := 0
	swAdmitted := 0

	// Burst Limit requests 1ms before fixed-window boundary.
	for i := 0; i < limit; i++ {
		if fw.allow(clk.Now()) {
			fwAdmitted++
		}
		if d, _ := sw.Allow(ctx, "k"); d.Allowed {
			swAdmitted++
		}
	}

	// Advance 1ms across the fixed-window boundary and burst Limit more requests.
	clk.Advance(time.Millisecond)
	for i := 0; i < limit; i++ {
		if fw.allow(clk.Now()) {
			fwAdmitted++
		}
		if d, _ := sw.Allow(ctx, "k"); d.Allowed {
			swAdmitted++
		}
	}

	if fwAdmitted != 2*limit {
		t.Fatalf("fixed window reference admitted %d, expected 2x limit (%d)", fwAdmitted, 2*limit)
	}
	if swAdmitted != limit {
		t.Fatalf("sliding window admitted %d within 1ms across boundary, must be <= %d", swAdmitted, limit)
	}
}

// bruteForceModel is a trivially-correct slice-scan reference model of the sliding-window log.
type bruteForceModel struct {
	limit   int
	window  int64
	entries []int64
	lastNow int64
}

func (m *bruteForceModel) allow(nowNs int64) ratelimit.Decision {
	if nowNs < m.lastNow {
		nowNs = m.lastNow
	} else {
		m.lastNow = nowNs
	}

	var live []int64
	for _, ts := range m.entries {
		if nowNs-ts < m.window {
			live = append(live, ts)
		}
	}
	m.entries = live

	if len(m.entries) < m.limit {
		m.entries = append(m.entries, nowNs)
		return ratelimit.Decision{
			Allowed:    true,
			Limit:      m.limit,
			Remaining:  m.limit - len(m.entries),
			RetryAfter: 0,
			ResetAfter: time.Duration(m.window),
		}
	}

	oldest := m.entries[0]
	newest := m.entries[len(m.entries)-1]
	return ratelimit.Decision{
		Allowed:    false,
		Limit:      m.limit,
		Remaining:  0,
		RetryAfter: time.Duration(m.window - (nowNs - oldest)),
		ResetAfter: time.Duration(m.window - (nowNs - newest)),
	}
}

func TestPropertyAgainstBruteForceModel(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed=%d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	const limit = 7
	const window = 500 * time.Millisecond

	start := time.Unix(1_700_000_000, 0)
	clk := ratelimit.NewFakeClock(start)
	sw := newTestLimiter(t, slidingwindow.Config{
		Limit: limit, Window: window, MaxKeys: 64, Clock: clk,
	})
	ref := &bruteForceModel{limit: limit, window: int64(window)}
	ctx := context.Background()

	for step := 0; step < 5000; step++ {
		switch rng.IntN(10) {
		case 0:
			// Zero time delta (same nanosecond burst)
		case 1:
			// Occasional clock regression
			clk.Advance(-time.Duration(rng.IntN(50)+1) * time.Millisecond)
		case 2:
			// Large jump across windows
			clk.Advance(time.Duration(rng.IntN(1500)+1) * time.Millisecond)
		default:
			// Small forward step
			clk.Advance(time.Duration(rng.IntN(150)+1) * time.Millisecond)
		}

		now := clk.Now()
		got, err := sw.Allow(ctx, "prop-key")
		if err != nil {
			t.Fatalf("step %d Allow error: %v", step, err)
		}
		want := ref.allow(now.UnixNano())

		if got != want {
			t.Fatalf("step %d (now=%v): got %+v, want %+v", step, now, got, want)
		}
	}
}

func TestRingWraparoundAndClockBackwards(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, slidingwindow.Config{
		Limit: 4, Window: 100 * time.Millisecond, MaxKeys: 64, Clock: clk,
	})
	ctx := context.Background()

	// Perform 30 full windows * 4 admissions = 120 admissions (wraps ring 30 times).
	for round := 0; round < 30; round++ {
		for i := 0; i < 4; i++ {
			clk.Advance(10 * time.Millisecond)
			d, err := l.Allow(ctx, "wrap")
			if err != nil || !d.Allowed {
				t.Fatalf("round %d req %d failed: %+v, %v", round, i, d, err)
			}
		}
		if d, _ := l.Allow(ctx, "wrap"); d.Allowed {
			t.Fatalf("round %d 5th request should be denied", round)
		}
		clk.Advance(100 * time.Millisecond)
	}

	// Clock backwards must not corrupt or allow extra requests.
	for i := 0; i < 4; i++ {
		_, _ = l.Allow(ctx, "back")
	}
	clk.Advance(-5 * time.Second)
	if d, _ := l.Allow(ctx, "back"); d.Allowed {
		t.Fatal("clock backwards must not admit extra requests")
	}
	clk.Advance(5*time.Second + 100*time.Millisecond)
	if d, _ := l.Allow(ctx, "back"); !d.Allowed {
		t.Fatal("expected recovery once clock moved past original window")
	}
}

func TestMaxKeysAndJanitorEviction(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, slidingwindow.Config{
		Limit: 2, Window: 100 * time.Millisecond, MaxKeys: 3, Shards: 1, Clock: clk,
	})
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		d, err := l.Allow(ctx, fmt.Sprintf("k-%d", i))
		if err != nil || !d.Allowed {
			t.Fatalf("key k-%d failed: %+v, %v", i, d, err)
		}
	}

	// Active keys still inside window -> ErrTooManyKeys.
	if _, err := l.Allow(ctx, "overflow"); !errors.Is(err, ratelimit.ErrTooManyKeys) {
		t.Fatalf("expected ErrTooManyKeys, got %v", err)
	}

	// Advance past Window -> all keys expired -> automatic lossless eviction frees space.
	clk.Advance(100 * time.Millisecond)
	d, err := l.Allow(ctx, "new-key")
	if err != nil || !d.Allowed {
		t.Fatalf("expected eviction to allow new-key, got %+v, %v", d, err)
	}

	// Deterministic Sweep() evicts expired keys too.
	clk.Advance(100 * time.Millisecond)
	if evicted := l.Sweep(); evicted == 0 {
		t.Fatal("expected Sweep() to evict expired logs")
	}
}

func TestAllocationsZeroOnExistingKey(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l := newTestLimiter(t, slidingwindow.Config{
		Limit: 1000, Window: time.Second, MaxKeys: 1024, Clock: clk,
	})
	ctx := context.Background()

	if _, err := l.Allow(ctx, "hot"); err != nil {
		t.Fatalf("warmup Allow error: %v", err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		d, err := l.Allow(ctx, "hot")
		if err != nil || !d.Allowed {
			t.Fatalf("Allow failed: %+v, %v", d, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("Allow on existing key allocated %.2f times, want 0", allocs)
	}
}

func TestConcurrencyFrozenAndRealClockAndManyKeys(t *testing.T) {
	ctx := context.Background()

	t.Run("64 goroutines frozen clock admit exact Limit", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		const limit = 25
		l := newTestLimiter(t, slidingwindow.Config{
			Limit: limit, Window: time.Second, MaxKeys: 128, Clock: clk,
		})

		var admitted atomic.Int64
		var wg sync.WaitGroup
		for g := 0; g < 64; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					if d, err := l.Allow(ctx, "hot"); err == nil && d.Allowed {
						admitted.Add(1)
					}
				}
			}()
		}
		wg.Wait()

		if got := admitted.Load(); got != limit {
			t.Fatalf("admitted = %d, want exact Limit %d", got, limit)
		}
	})

	t.Run("real clock sliding window invariant", func(t *testing.T) {
		const limit = 5
		const window = 60 * time.Millisecond
		l := newTestLimiter(t, slidingwindow.Config{
			Limit: limit, Window: window, MaxKeys: 128,
		})

		var mu sync.Mutex
		var admittedTimes []time.Time

		deadline := time.Now().Add(200 * time.Millisecond)
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					d, err := l.Allow(ctx, "real")
					if err == nil && d.Allowed {
						mu.Lock()
						admittedTimes = append(admittedTimes, time.Now())
						mu.Unlock()
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}
		wg.Wait()

		// Verify any interval strictly narrower than Window (minus 10ms scheduling slack)
		// never contains more than Limit admitted requests.
		const slack = 10 * time.Millisecond
		for i := 0; i < len(admittedTimes); i++ {
			inWindow := 0
			for j := i; j < len(admittedTimes); j++ {
				if admittedTimes[j].Sub(admittedTimes[i]) < window-slack {
					inWindow++
				}
			}
			if inWindow > limit {
				t.Fatalf("found %d admissions within %v (< Window %v), limit=%d", inWindow, window-slack, window, limit)
			}
		}
	})

	t.Run("many keys concurrent under race", func(t *testing.T) {
		l := newTestLimiter(t, slidingwindow.Config{
			Limit: 10, Window: time.Second, MaxKeys: 4096,
		})
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					_, _ = l.Allow(ctx, fmt.Sprintf("k-%d-%d", id, i%10))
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
	l, err := slidingwindow.New(slidingwindow.Config{
		Limit:           2,
		Window:          time.Second,
		MaxKeys:         64,
		JanitorInterval: 10 * time.Millisecond,
		Clock:           clk,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}

	time.Sleep(30 * time.Millisecond)
	l.Close()
	l.Close()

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
