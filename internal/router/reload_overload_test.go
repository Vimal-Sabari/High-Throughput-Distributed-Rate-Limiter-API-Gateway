package router_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func TestReloadBulkheadCarryOverAndTimeoutCrossCheck(t *testing.T) {
	intPtr := func(v int) *int { return &v }
	strPtr := func(s string) *string { return &s }
	boolPtr := func(b bool) *bool { return &b }

	cfg1 := config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:          "p1",
			Instances:     []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
			HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
			MaxConcurrent: intPtr(5),
			QueueSize:     intPtr(2),
			QueueTimeout:  strPtr("50ms"),
		}},
		Routes: []config.RouteConfig{{
			ID: "r1", PathPrefix: "/v1", Pool: "p1", Timeout: strPtr("5s"),
		}},
	}
	limits := config.RouteValidationLimits{
		WriteTimeout:         10 * time.Second,
		HeaderTimeoutCeiling: 5 * time.Second,
	}

	snap1, err := router.BuildSnapshotWithLimits(cfg1, nil, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100}, limits)
	if err != nil {
		t.Fatalf("BuildSnapshotWithLimits 1 failed: %v", err)
	}
	b1 := snap1.Pools["p1"].Bulkhead
	if b1 == nil {
		t.Fatal("expected non-nil bulkhead on snap1")
	}

	// Reload with identical bulkhead settings (even adding route): bulkhead MUST be reused cleanly.
	cfg2 := cfg1
	cfg2.Routes = append(cfg2.Routes, config.RouteConfig{ID: "r2", PathPrefix: "/v2", Pool: "p1"})
	snap2, err := router.BuildSnapshotWithLimits(cfg2, snap1, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100}, limits)
	if err != nil {
		t.Fatalf("BuildSnapshotWithLimits 2 failed: %v", err)
	}
	if snap2.Pools["p1"].Bulkhead != b1 {
		t.Fatal("expected unchanged pool bulkhead to be carried over across reload")
	}

	// Hold a slot on old bulkhead, then reload with changed max_concurrent -> new bulkhead allocated
	// while old slot holder completes without interference.
	held, err := b1.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire on old bulkhead failed: %v", err)
	}
	cfg3 := config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:          "p1",
			Instances:     []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
			HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
			MaxConcurrent: intPtr(10),
		}},
		Routes: []config.RouteConfig{{ID: "r1", PathPrefix: "/v1", Pool: "p1"}},
	}
	snap3, err := router.BuildSnapshotWithLimits(cfg3, snap2, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100}, limits)
	if err != nil {
		t.Fatalf("BuildSnapshotWithLimits 3 failed: %v", err)
	}
	if snap3.Pools["p1"].Bulkhead == b1 {
		t.Fatal("expected changed max_concurrent to allocate fresh bulkhead")
	}
	held.Release()
	if st := b1.Stats(); st.InFlight != 0 {
		t.Fatalf("old bulkhead InFlight = %d, want 0 after release", st.InFlight)
	}

	// Reload with route timeout >= WriteTimeout MUST fail validation, leaving old snapshot active in Router.
	rt := router.New(snap3, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	badCfg := cfg3
	badCfg.Routes = []config.RouteConfig{{ID: "r1", PathPrefix: "/v1", Pool: "p1", Timeout: strPtr("10s")}}
	if _, err := router.BuildSnapshotWithLimits(badCfg, snap3, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100}, limits); err == nil || !strings.Contains(err.Error(), "WRITE_TIMEOUT") {
		t.Fatalf("expected WRITE_TIMEOUT cross-validation error, got %v", err)
	}
	if rt.Snapshot() != snap3 {
		t.Fatal("router snapshot changed unexpectedly after failed reload build")
	}

	// Concurrent swaps and 200 parallel requests under -race.
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if id == 0 && j%3 == 0 {
					rt.Swap(snap2)
				} else if id == 1 && j%3 == 0 {
					rt.Swap(snap3)
				}
				rec := httptest.NewRecorder()
				rt.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/v1/x", nil))
				if rec.Code != http.StatusOK {
					t.Errorf("concurrent reload req status = %d", rec.Code)
				}
			}
		}(g)
	}
	wg.Wait()
}
