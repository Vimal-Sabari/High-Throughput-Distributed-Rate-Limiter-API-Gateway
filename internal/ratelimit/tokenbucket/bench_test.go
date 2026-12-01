package tokenbucket_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

func BenchmarkAllowSingleHotKeyParallel(b *testing.B) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	l, err := tokenbucket.New(tokenbucket.Config{
		Rate:    1_000_000,
		Per:     time.Second,
		Burst:   1_000_000,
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
	l, err := tokenbucket.New(tokenbucket.Config{
		Rate:    1_000_000,
		Per:     time.Second,
		Burst:   1_000_000,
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
	l, err := tokenbucket.New(tokenbucket.Config{
		Rate:    1_000_000,
		Per:     time.Second,
		Burst:   1_000_000,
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
