package breaker_test

import (
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
)

func BenchmarkBreakerClosedAllowDone(b *testing.B) {
	br, err := breaker.New(breaker.DefaultConfig())
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p, ok := br.Allow()
			if !ok {
				b.Fatal("expected Allow=true")
			}
			p.Done(breaker.OutcomeSuccess)
		}
	})
}
