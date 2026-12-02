package redisstore_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func TestConcurrencyTokenBucketSingleKey(t *testing.T) {
	client, prefix := redistest.Connect(t)
	ctx := context.Background()

	t.Run("single_limiter_64_goroutines", func(t *testing.T) {
		lim, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
			Rate:     1,
			Per:      time.Hour,
			Burst:    100,
			PolicyID: "conc_tb_1",
		})
		if err != nil {
			t.Fatalf("NewTokenBucket: %v", err)
		}

		const workers = 64
		const callsPerWorker = 4
		var admitted atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < callsPerWorker; i++ {
					d, err := lim.Allow(ctx, "hot_client")
					if err != nil {
						t.Errorf("Allow: %v", err)
						return
					}
					if d.Allowed {
						admitted.Add(1)
					}
				}
			}()
		}
		close(start)
		wg.Wait()

		if got := admitted.Load(); got != 100 {
			t.Fatalf("admitted = %d, want exactly 100", got)
		}
	})

	t.Run("three_independent_clients_sharing_key", func(t *testing.T) {
		limiters := make([]*redisstore.TokenBucketLimiter, 3)
		for i := 0; i < 3; i++ {
			c, err := redisstore.New(client.Config())
			if err != nil {
				t.Fatalf("New replica client %d: %v", i, err)
			}
			defer c.Close()

			l, err := redisstore.NewTokenBucket(c, redisstore.TokenBucketConfig{
				Rate:      1,
				Per:       time.Hour,
				Burst:     100,
				PolicyID:  "conc_tb_3rep",
				KeyPrefix: prefix,
			})
			if err != nil {
				t.Fatalf("NewTokenBucket replica %d: %v", i, err)
			}
			limiters[i] = l
		}

		const workersPerReplica = 22
		const callsPerWorker = 3
		var admitted atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})

		for r := 0; r < 3; r++ {
			lim := limiters[r]
			for w := 0; w < workersPerReplica; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for i := 0; i < callsPerWorker; i++ {
						d, err := lim.Allow(ctx, "shared_hot")
						if err != nil {
							t.Errorf("replica Allow: %v", err)
							return
						}
						if d.Allowed {
							admitted.Add(1)
						}
					}
				}()
			}
		}
		close(start)
		wg.Wait()

		if got := admitted.Load(); got != 100 {
			t.Fatalf("3-replica admitted = %d, want exactly 100", got)
		}
	})
}

func TestConcurrencySlidingWindowSingleKeyThreeReplicas(t *testing.T) {
	client, prefix := redistest.Connect(t)
	ctx := context.Background()

	limiters := make([]*redisstore.SlidingWindowLimiter, 3)
	for i := 0; i < 3; i++ {
		c, err := redisstore.New(client.Config())
		if err != nil {
			t.Fatalf("New replica client %d: %v", i, err)
		}
		defer c.Close()

		l, err := redisstore.NewSlidingWindow(c, redisstore.SlidingWindowConfig{
			Limit:     100,
			Window:    time.Hour,
			PolicyID:  "conc_swl_3rep",
			KeyPrefix: prefix,
		})
		if err != nil {
			t.Fatalf("NewSlidingWindow replica %d: %v", i, err)
		}
		limiters[i] = l
	}

	const workersPerReplica = 22
	const callsPerWorker = 3
	var admitted atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for r := 0; r < 3; r++ {
		lim := limiters[r]
		for w := 0; w < workersPerReplica; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < callsPerWorker; i++ {
					d, err := lim.Allow(ctx, "shared_swl_hot")
					if err != nil {
						t.Errorf("replica SWL Allow: %v", err)
						return
					}
					if d.Allowed {
						admitted.Add(1)
					}
				}
			}()
		}
	}
	close(start)
	wg.Wait()

	if got := admitted.Load(); got != 100 {
		t.Fatalf("3-replica SWL admitted = %d, want exactly 100", got)
	}
}

func TestConcurrencyManyKeysIsolation(t *testing.T) {
	client, _ := redistest.Connect(t)
	ctx := context.Background()

	tb, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
		Rate:     1,
		Per:      time.Hour,
		Burst:    5,
		PolicyID: "conc_many_tb",
	})
	if err != nil {
		t.Fatalf("NewTokenBucket: %v", err)
	}
	sw, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
		Limit:    5,
		Window:   time.Hour,
		PolicyID: "conc_many_swl",
	})
	if err != nil {
		t.Fatalf("NewSlidingWindow: %v", err)
	}

	const numKeys = 200
	const workersPerKey = 20

	runMany := func(name string, allowFn func(ctx context.Context, k string) (bool, error)) {
		t.Helper()
		counts := make([]atomic.Int64, numKeys)
		var wg sync.WaitGroup
		start := make(chan struct{})

		for k := 0; k < numKeys; k++ {
			keyName := fmt.Sprintf("mk_%03d", k)
			for w := 0; w < workersPerKey; w++ {
				wg.Add(1)
				go func(idx int, key string) {
					defer wg.Done()
					<-start
					ok, err := allowFn(ctx, key)
					if err != nil {
						t.Errorf("%s key %s: %v", name, key, err)
						return
					}
					if ok {
						counts[idx].Add(1)
					}
				}(k, keyName)
			}
		}
		close(start)
		wg.Wait()

		for k := 0; k < numKeys; k++ {
			if got := counts[k].Load(); got != 5 {
				t.Fatalf("%s key %d admitted = %d, want 5", name, k, got)
			}
		}
	}

	runMany("tokenbucket", func(ctx context.Context, k string) (bool, error) {
		d, err := tb.Allow(ctx, k)
		return d.Allowed, err
	})
	runMany("slidingwindow", func(ctx context.Context, k string) (bool, error) {
		d, err := sw.Allow(ctx, k)
		return d.Allowed, err
	})
}

func TestConcurrencySustainedRealTime(t *testing.T) {
	client, _ := redistest.Connect(t)
	ctx := context.Background()

	// Tolerance accounts for scheduling jitter around period boundaries over a 1s wall run.
	t.Run("token_bucket_sustained_1s", func(t *testing.T) {
		const rate = 20
		const per = 200 * time.Millisecond
		const burst = 10
		lim, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
			Rate:     rate,
			Per:      per,
			Burst:    burst,
			PolicyID: "sustained_tb",
		})
		if err != nil {
			t.Fatalf("NewTokenBucket: %v", err)
		}

		start := time.Now()
		deadline := start.Add(1 * time.Second)
		var admitted atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					d, err := lim.Allow(ctx, "sustained_tb_key")
					if err != nil {
						t.Errorf("Allow: %v", err)
						return
					}
					if d.Allowed {
						admitted.Add(1)
					}
					time.Sleep(5 * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)

		// Max tokens minted = burst + rate*(elapsed/per) + 1 period rounding tolerance.
		maxExpected := int64(burst) + int64(rate)*int64(elapsed/per) + int64(rate)
		got := admitted.Load()
		if got <= int64(burst) || got > maxExpected {
			t.Fatalf("TB sustained 1s admitted=%d (elapsed=%v), want in (%d, %d]", got, elapsed, burst, maxExpected)
		}
	})

	t.Run("sliding_window_sustained_1s", func(t *testing.T) {
		const limit = 20
		const window = 200 * time.Millisecond
		lim, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
			Limit:    limit,
			Window:   window,
			PolicyID: "sustained_swl",
		})
		if err != nil {
			t.Fatalf("NewSlidingWindow: %v", err)
		}

		start := time.Now()
		deadline := start.Add(1 * time.Second)
		var admitted atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) {
					d, err := lim.Allow(ctx, "sustained_swl_key")
					if err != nil {
						t.Errorf("Allow: %v", err)
						return
					}
					if d.Allowed {
						admitted.Add(1)
					}
					time.Sleep(5 * time.Millisecond)
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)

		// Over N windows (~5 for 1s/200ms) + 1 boundary window tolerance.
		windows := int64(elapsed/window) + 2
		maxExpected := int64(limit) * windows
		got := admitted.Load()
		if got <= int64(limit) || got > maxExpected {
			t.Fatalf("SWL sustained 1s admitted=%d (elapsed=%v), want in (%d, %d]", got, elapsed, limit, maxExpected)
		}
	})
}
