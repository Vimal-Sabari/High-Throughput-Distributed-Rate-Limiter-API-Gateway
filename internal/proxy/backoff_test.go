package proxy_test

import (
	"context"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
)

func TestBackoffDelayAndSleepContext(t *testing.T) {
	base := 25 * time.Millisecond
	maxD := 100 * time.Millisecond

	// Deterministic min=0 and max=n-1 checks across attempts 1..4.
	zeroRand := func(int64) int64 { return 0 }
	maxRand := func(n int64) int64 { return n - 1 }

	wantCaps := []time.Duration{25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 100 * time.Millisecond}
	for attempt, wantCap := range wantCaps {
		if d := proxy.BackoffDelay(attempt+1, base, maxD, zeroRand); d != 0 {
			t.Fatalf("attempt %d min jitter = %v, want 0", attempt+1, d)
		}
		if d := proxy.BackoffDelay(attempt+1, base, maxD, maxRand); d != wantCap {
			t.Fatalf("attempt %d max jitter = %v, want %v", attempt+1, d, wantCap)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancel()
	}()
	if err := proxy.SleepContext(ctx, 2*time.Second); err == nil {
		t.Fatal("expected context canceled error")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("SleepContext took %v after cancel, want fast abort", elapsed)
	}
}
