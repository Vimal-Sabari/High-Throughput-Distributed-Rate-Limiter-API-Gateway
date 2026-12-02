package router_test

import (
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func TestSnapshotReloadBreakerCarryOverAndReset(t *testing.T) {
	intPtr := func(i int) *int { return &i }
	cfg1 := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name:      "users",
				Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
				CircuitBreaker: &config.CircuitBreakerConfig{
					MinRequests: intPtr(2),
				},
			},
		},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "users"}},
	}
	snap1, err := router.BuildSnapshot(cfg1)
	if err != nil {
		t.Fatalf("BuildSnapshot snap1: %v", err)
	}

	// Trip inst[0] breaker Open in snap1.
	inst1 := snap1.Pools["users"].Instances[0]
	for i := 0; i < 2; i++ {
		p, _ := inst1.Breaker.Allow()
		p.Done(breaker.OutcomeFailure)
	}
	if inst1.Breaker.State() != breaker.StateOpen {
		t.Fatalf("expected Open before reload, got %v", inst1.Breaker.State())
	}

	// 1. Reload with UNCHANGED breaker config -> Open state carries over!
	snap2, err := router.BuildSnapshotWithOptions(cfg1, snap1, nil)
	if err != nil {
		t.Fatalf("BuildSnapshot snap2: %v", err)
	}
	if snap2.Pools["users"].Instances[0].Breaker.State() != breaker.StateOpen {
		t.Fatalf("expected carried-over Open state, got %v", snap2.Pools["users"].Instances[0].Breaker.State())
	}

	// 2. Reload with CHANGED breaker config -> starts fresh in Closed!
	cfgChanged := cfg1
	cfgChanged.Pools[0].CircuitBreaker = &config.CircuitBreakerConfig{MinRequests: intPtr(5)}
	snap3, err := router.BuildSnapshotWithOptions(cfgChanged, snap2, nil)
	if err != nil {
		t.Fatalf("BuildSnapshot snap3: %v", err)
	}
	if snap3.Pools["users"].Instances[0].Breaker.State() != breaker.StateClosed {
		t.Fatalf("expected reset Closed state on breaker config change, got %v", snap3.Pools["users"].Instances[0].Breaker.State())
	}
}
