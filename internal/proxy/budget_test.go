package proxy_test

import (
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
)

func TestRetryBudgetWindowAndRotation(t *testing.T) {
	// ratio=0.1, minPerSec=1 => base allowance = 10 over 10s window.
	b := proxy.NewRetryBudget(0.1, 1)
	now := time.Unix(1_700_000_000, 0)

	// 10 min-allowance retries allowed even with 0 initial requests.
	for i := 0; i < 10; i++ {
		if !b.AllowRetry(now) {
			t.Fatalf("min-allowance retry %d denied", i)
		}
	}
	if b.AllowRetry(now) {
		t.Fatal("11th retry should exceed min allowance (10)")
	}

	// Add 100 initial requests -> total allowance becomes 0.1*100 + 10 = 20 (10 more retries).
	for i := 0; i < 100; i++ {
		b.RecordRequest(now)
	}
	for i := 0; i < 10; i++ {
		if !b.AllowRetry(now) {
			t.Fatalf("ratio-backed retry %d denied", i)
		}
	}
	if b.AllowRetry(now) {
		t.Fatal("21st retry should exceed ratio + min allowance")
	}

	// Advance 11 seconds -> old retries age out completely; 10 min-allowance retries available again.
	now = now.Add(11 * time.Second)
	for i := 0; i < 10; i++ {
		if !b.AllowRetry(now) {
			t.Fatalf("post-expiry retry %d denied", i)
		}
	}
}

func TestRetryBudgetZeroAllocsAndRace(t *testing.T) {
	b := proxy.NewRetryBudget(0.5, 10)
	now := time.Now()
	allocsReq := testing.AllocsPerRun(100, func() {
		b.RecordRequest(now)
	})
	if allocsReq != 0 {
		t.Fatalf("RecordRequest allocs = %v, want 0", allocsReq)
	}
	allocsRetry := testing.AllocsPerRun(100, func() {
		b.AllowRetry(now)
	})
	if allocsRetry != 0 {
		t.Fatalf("AllowRetry allocs = %v, want 0", allocsRetry)
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				b.RecordRequest(time.Now())
				_ = b.AllowRetry(time.Now())
			}
		}()
	}
	wg.Wait()
}
