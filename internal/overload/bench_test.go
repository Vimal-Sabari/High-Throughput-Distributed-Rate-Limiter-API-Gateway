package overload_test

import (
	"context"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

func BenchmarkLimiterFastPath(b *testing.B) {
	lim, err := overload.New(overload.Config{MaxConcurrent: 10000})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, err := lim.Acquire(ctx)
			if err != nil {
				b.Fatal(err)
			}
			p.Release()
		}
	})
}

func BenchmarkLimiterShed(b *testing.B) {
	lim, err := overload.New(overload.Config{MaxConcurrent: 1})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	holder, _ := lim.Acquire(ctx)
	defer holder.Release()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, err := lim.Acquire(ctx)
			if err == nil {
				p.Release()
			}
		}
	})
}
