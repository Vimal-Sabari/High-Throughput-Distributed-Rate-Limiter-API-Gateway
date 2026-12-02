package upstream_test

import (
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

func TestPoolPickWithExcludeBreakerAndOutcomes(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	brCfg := breaker.Config{
		Enabled:             true,
		Window:              10 * time.Second,
		MinRequests:         2,
		FailureRatio:        0.5,
		OpenTimeout:         5 * time.Second,
		MaxOpenTimeout:      20 * time.Second,
		HalfOpenMaxRequests: 1,
		HalfOpenSuccesses:   1,
		FailureStatuses:     []int{503},
		Now:                 func() time.Time { return now },
	}
	pool, err := upstream.NewPoolWithResilience(
		"users",
		[]string{"http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003"},
		upstream.HealthCheckConfig{},
		brCfg,
		upstream.RetryPolicy{},
	)
	if err != nil {
		t.Fatalf("NewPoolWithResilience: %v", err)
	}

	// Open inst[0] and inst[1]; leave inst[2] Closed initially, then transition inst[2] to HalfOpen.
	for _, idx := range []int{0, 1, 2} {
		for k := 0; k < 2; k++ {
			p, _ := pool.Instances[idx].Breaker.Allow()
			p.Done(breaker.OutcomeFailure)
		}
	}
	// Advance clock so ONLY inst[2] (after closing/reopening? or mark inst[0] unhealthy, exclude inst[1]!)
	// Scenario: inst[0] unhealthy, inst[1] Open, inst[2] HalfOpen (HalfOpenMaxRequests=1).
	pool.Instances[0].SetHealthy(false)
	now = now.Add(5 * time.Second)
	// Keep inst[1] freshly re-opened by exhausting one probe cleanly:
	p1, ok := pool.Instances[1].Breaker.Allow()
	if !ok {
		t.Fatal("expected inst[1] probe")
	}
	p1.Done(breaker.OutcomeFailure) // now inst[1] is Open with 10s timeout!

	// Now ONLY inst[2] is HalfOpen (at now, waiting for its 1 probe).
	// Even across repeated scans starting at 0/1/2, PickWithExclude must return inst[2] on first hit
	// WITHOUT consuming inst[2]'s HalfOpen permit on a skipped instance.
	chosen, res := pool.PickWithExclude(0)
	if chosen != pool.Instances[2] || res.Status != upstream.PickOK {
		t.Fatalf("expected inst[2] PickOK, got inst=%v res=%+v", chosen, res)
	}
	// Second concurrent pick must see inst[2]'s HalfOpen slot occupied and inst[1] Open -> PickCircuitOpen!
	chosen2, res2 := pool.PickWithExclude(0)
	if chosen2 != nil || res2.Status != upstream.PickCircuitOpen || res2.RetryAfter <= 0 {
		t.Fatalf("expected PickCircuitOpen with RetryAfter>0, got inst=%v res=%+v", chosen2, res2)
	}
	res.Permit.Done(breaker.OutcomeSuccess) // inst[2] closes!

	// Exclusion bitmask skips inst[2] -> only inst[1] (Open) remains -> PickCircuitOpen.
	chosen3, res3 := pool.PickWithExclude(uint64(1) << uint(pool.Instances[2].Index))
	if chosen3 != nil || res3.Status != upstream.PickCircuitOpen {
		t.Fatalf("excluded inst[2] expected PickCircuitOpen, got inst=%v res=%+v", chosen3, res3)
	}

	// Mark remaining healthy instances unhealthy -> PickNoHealthy.
	pool.Instances[1].SetHealthy(false)
	pool.Instances[2].SetHealthy(false)
	chosen4, res4 := pool.PickWithExclude(0)
	if chosen4 != nil || res4.Status != upstream.PickNoHealthy {
		t.Fatalf("all unhealthy expected PickNoHealthy, got inst=%v res=%+v", chosen4, res4)
	}
}

func TestPoolPickWithExcludeZeroAllocs(t *testing.T) {
	pool, err := upstream.NewPool("users", []string{"http://127.0.0.1:9001", "http://127.0.0.1:9002"}, upstream.HealthCheckConfig{})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		inst, res := pool.PickWithExclude(0)
		if inst == nil || res.Status != upstream.PickOK {
			t.Fatal("expected PickOK")
		}
		res.Permit.Done(breaker.OutcomeSuccess)
	})
	if allocs != 0 {
		t.Fatalf("PickWithExclude allocs = %v, want 0", allocs)
	}
}
