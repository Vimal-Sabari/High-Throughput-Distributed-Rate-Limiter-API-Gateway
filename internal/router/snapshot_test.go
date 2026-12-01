package router_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func buildTestSnap(t *testing.T, prefix, poolName, instanceURL string) *router.Snapshot {
	t.Helper()
	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: poolName, Instances: []config.InstanceConfig{{URL: instanceURL}}},
		},
		Routes: []config.RouteConfig{
			{ID: "route-" + poolName, PathPrefix: prefix, Pool: poolName},
		},
	})
	if err != nil {
		t.Fatalf("BuildSnapshot unexpected error: %v", err)
	}
	return snap
}

func TestRouterNoRouteReturns404JSON(t *testing.T) {
	snap := buildTestSnap(t, "/users", "users", "http://localhost:9001")
	rt := router.New(snap, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("next handler should not be called on no-match")
	}))

	h := middleware.RequestID()(rt)
	req := httptest.NewRequest(http.MethodGet, "/unknown", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON body: %v", err)
	}
	if body["error"] != "no_route" {
		t.Fatalf("error = %q, want no_route", body["error"])
	}
	if body["request_id"] == "" {
		t.Fatal("expected request_id in 404 JSON response")
	}
}

func TestRouterInFlightKeepsOriginalSnapshotAndConcurrentSwap(t *testing.T) {
	snapA := buildTestSnap(t, "/api", "pool-a", "http://localhost:9001")
	snapB := buildTestSnap(t, "/api", "pool-b", "http://localhost:9002")

	inNext := make(chan struct{})
	releaseNext := make(chan struct{})
	var seenPool string

	var rt *router.Router
	rt = router.New(snapA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m, ok := router.FromContext(r.Context())
		if !ok {
			t.Error("expected Match in context")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.URL.Path != "/api/items" {
			t.Errorf("cleaned path = %q, want /api/items", r.URL.Path)
		}

		// Pause only the first request to prove Swap mid-flight does not alter its Match.
		if m.Pool.Name == "pool-a" && seenPool == "" {
			seenPool = m.Pool.Name
			close(inNext)
			<-releaseNext
			mAfter, _ := router.FromContext(r.Context())
			if inst := mAfter.Pool.Pick(); inst == nil || inst.URL.String() != "http://localhost:9001" {
				t.Errorf("in-flight target changed to %v", inst)
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(m.Pool.Name))
	}))

	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/api/sub/../items", nil)
		rec := httptest.NewRecorder()
		rt.ServeHTTP(rec, req)
		if rec.Body.String() != "pool-a" {
			t.Errorf("in-flight response = %q, want pool-a", rec.Body.String())
		}
	}()

	<-inNext
	rt.Swap(snapB)
	close(releaseNext)
	<-done

	// Verify subsequent requests observe snapB.
	req2 := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	rec2 := httptest.NewRecorder()
	rt.ServeHTTP(rec2, req2)
	if rec2.Body.String() != "pool-b" {
		t.Fatalf("post-swap response = %q, want pool-b", rec2.Body.String())
	}

	// Concurrent swaps + 200 parallel requests under -race.
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%20 == 0 {
				if idx%40 == 0 {
					rt.Swap(snapA)
				} else {
					rt.Swap(snapB)
				}
			}
			r := httptest.NewRequest(http.MethodGet, "/api/items", nil)
			w := httptest.NewRecorder()
			rt.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Errorf("unexpected status %d", w.Code)
			}
		}(i)
	}
	wg.Wait()
}
