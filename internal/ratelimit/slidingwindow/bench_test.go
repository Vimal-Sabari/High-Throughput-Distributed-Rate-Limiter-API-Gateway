package slidingwindow_test

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

func BenchmarkAllowSingleHotKeyParallel(b *testing.B) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := slidingwindow.New(slidingwindow.Config{
		Limit:   1000,
		Window:  time.Second,
		MaxKeys: 1024,
		Clock:   clk,
	})
	if err != nil {
		b.Fatalf("New error: %v", err)
	}
	defer l.Close()

	ctx := context.Background()
	_, _ = l.Allow(ctx, "hot-key")

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = l.Allow(ctx, "hot-key")
		}
	})
}

func BenchmarkAllowManyKeysParallel(b *testing.B) {
	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("client-%06d", i)
	}

	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := slidingwindow.New(slidingwindow.Config{
		Limit:   100,
		Window:  time.Second,
		MaxKeys: 200_000,
		Shards:  64,
		Clock:   clk,
	})
	if err != nil {
		b.Fatalf("New error: %v", err)
	}
	defer l.Close()

	ctx := context.Background()
	for _, k := range keys {
		_, _ = l.Allow(ctx, k)
	}

	var idx atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := keys[idx.Add(1)%numKeys]
			_, _ = l.Allow(ctx, k)
		}
	})
}

func BenchmarkAllowMixedParallel(b *testing.B) {
	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("client-%06d", i)
	}

	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := slidingwindow.New(slidingwindow.Config{
		Limit:   100,
		Window:  time.Second,
		MaxKeys: 200_000,
		Shards:  64,
		Clock:   clk,
	})
	if err != nil {
		b.Fatalf("New error: %v", err)
	}
	defer l.Close()

	ctx := context.Background()
	_, _ = l.Allow(ctx, "hot-key")
	for _, k := range keys {
		_, _ = l.Allow(ctx, k)
	}

	var idx atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := idx.Add(1)
			if n%5 == 0 {
				_, _ = l.Allow(ctx, "hot-key")
			} else {
				_, _ = l.Allow(ctx, keys[n%numKeys])
			}
		}
	})
}

func TestMemoryPerActiveKeyComparison(t *testing.T) {
	const numKeys = 1000
	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("mem-key-%04d", i)
	}
	ctx := context.Background()
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))

	measure := func(name string, fn func()) uint64 {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		fn()
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		// TotalAlloc delta captures exact bytes allocated during key insertion,
		// avoiding noisy HeapAlloc negative deltas from unrelated background GC.
		perKey := (after.TotalAlloc - before.TotalAlloc) / numKeys
		t.Logf("%s: totalAllocDelta=%d B, approxPerKey=%d B", name, after.TotalAlloc-before.TotalAlloc, perKey)
		return perKey
	}

	for _, limit := range []int{10, 100, 1000, 10000} {
		tbBytes := measure(fmt.Sprintf("tokenbucket/limit=%d", limit), func() {
			tb, err := tokenbucket.New(tokenbucket.Config{
				Rate: limit, Per: time.Second, Burst: limit, MaxKeys: 2000, Clock: clk,
			})
			if err != nil {
				t.Fatalf("tokenbucket.New error: %v", err)
			}
			for _, k := range keys {
				_, _ = tb.Allow(ctx, k)
			}
			runtime.KeepAlive(tb)
			tb.Close()
		})

		swBytes := measure(fmt.Sprintf("slidingwindow/limit=%d", limit), func() {
			sw, err := slidingwindow.New(slidingwindow.Config{
				Limit: limit, Window: time.Second, MaxKeys: 2000, Clock: clk,
			})
			if err != nil {
				t.Fatalf("slidingwindow.New error: %v", err)
			}
			for _, k := range keys {
				_, _ = sw.Allow(ctx, k)
			}
			runtime.KeepAlive(sw)
			sw.Close()
		})

		if tbBytes == 0 || swBytes == 0 {
			t.Fatalf("expected non-zero allocation measurement at limit=%d", limit)
		}
	}
}
