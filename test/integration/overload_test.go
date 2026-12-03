//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startTrackedBackend(t *testing.T, hold time.Duration) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var cur, peak atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
			return
		}
		if r.URL.Path == "/admin/stats" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
			return
		}
		nowCur := cur.Add(1)
		for {
			p := peak.Load()
			if nowCur <= p || peak.CompareAndSwap(p, nowCur) {
				break
			}
		}
		defer cur.Add(-1)

		if hold > 0 {
			timer := time.NewTimer(hold)
			select {
			case <-timer.C:
			case <-r.Context().Done():
				timer.Stop()
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &cur, &peak
}

func TestIntegrationBackpressureE2E(t *testing.T) {
	backend, _, backendPeak := startTrackedBackend(t, 450*time.Millisecond)

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	falseVal := false
	routesJSON, err := json.Marshal(config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:        "slow",
			Instances:   []config.InstanceConfig{{URL: backend.URL}},
			HealthCheck: &config.HealthCheckConfig{Enabled: &falseVal},
		}},
		Routes: []config.RouteConfig{{ID: "slow", PathPrefix: "/busy", Pool: "slow"}},
	})
	if err != nil {
		t.Fatalf("Marshal routes error: %v", err)
	}
	if err := os.WriteFile(routesPath, routesJSON, 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}

	gwAddr := freeTCPAddr(t)
	cfg, err := config.Load(func(k string) string {
		return map[string]string{
			"GATEWAY_LISTEN_ADDR":   gwAddr,
			"GATEWAY_ROUTES_FILE":   routesPath,
			"GATEWAY_MAX_IN_FLIGHT": "10",
			"GATEWAY_QUEUE_SIZE":    "0",
			"GATEWAY_LOG_LEVEL":     "error",
		}[k]
	})
	if err != nil {
		t.Fatalf("config.Load error: %v", err)
	}
	cfg.AdminAddr = ""

	a, err := app.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- a.Run(ctx) }()
	defer func() {
		cancel()
		<-runDone
	}()

	gwURL := "http://" + gwAddr
	for i := 0; i < 40; i++ {
		resp, err := http.Get(gwURL + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}

	baselineGoroutines := runtime.NumGoroutine()
	const workers = 100
	const maxInFlight = 10
	// Ceiling formula for an in-process test running client, gateway, and backend together:
	//   baseline + 4*workers (worker + 2 client http.Transport loops + 1 gateway server conn)
	//   + 3*maxInFlight (2 proxy Transport loops + 1 backend conn) + 120 transient dial/idle slack.
	goroutineCeiling := baselineGoroutines + 4*workers + 3*maxInFlight + 120

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        200,
			MaxIdleConnsPerHost: 200,
			MaxConnsPerHost:     workers,
		},
	}
	defer client.CloseIdleConnections()

	loadCtx, loadCancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer loadCancel()

	var (
		wg            sync.WaitGroup
		mu            sync.Mutex
		shedLatencies []time.Duration
		okCount       atomic.Int64
		shedCount     atomic.Int64
		healthFail    atomic.Int64
		maxGoroutines atomic.Int64
	)

	// Continuous /healthz probe throughout overload -> must stay 200.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for loadCtx.Err() == nil {
			resp, err := client.Get(gwURL + "/healthz")
			if err != nil || resp.StatusCode != http.StatusOK {
				healthFail.Add(1)
			}
			if resp != nil {
				resp.Body.Close()
			}
			g := int64(runtime.NumGoroutine())
			for {
				prev := maxGoroutines.Load()
				if g <= prev || maxGoroutines.CompareAndSwap(prev, g) {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for loadCtx.Err() == nil {
				start := time.Now()
				req, _ := http.NewRequestWithContext(loadCtx, http.MethodGet, gwURL+"/busy", nil)
				resp, err := client.Do(req)
				lat := time.Since(start)
				if err != nil {
					continue
				}
				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
				switch resp.StatusCode {
				case http.StatusOK:
					okCount.Add(1)
				case http.StatusServiceUnavailable:
					shedCount.Add(1)
					mu.Lock()
					shedLatencies = append(shedLatencies, lat)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()

	if healthFail.Load() > 0 {
		t.Fatalf("/healthz failed %d times during overload", healthFail.Load())
	}
	if peak := backendPeak.Load(); peak > 10 {
		t.Fatalf("backend observed peak concurrency %d > cap 10", peak)
	}
	if okCount.Load() == 0 || shedCount.Load() == 0 {
		t.Fatalf("expected mix of 200 and 503 overloaded, got ok=%d shed=%d", okCount.Load(), shedCount.Load())
	}

	slices.Sort(shedLatencies)
	p95Idx := int(float64(len(shedLatencies)) * 0.95)
	if p95Idx >= len(shedLatencies) {
		p95Idx = len(shedLatencies) - 1
	}
	// Deliberately loose bound (< 150ms, well below the 450ms backend hold) to tolerate -race instrumentation and scheduler jitter.
	if p95 := shedLatencies[p95Idx]; p95 > 150*time.Millisecond {
		t.Fatalf("p95 shed latency = %v, want < 150ms loose bound", p95)
	}
	if int(maxGoroutines.Load()) > goroutineCeiling {
		t.Fatalf("max goroutines %d exceeded ceiling %d", maxGoroutines.Load(), goroutineCeiling)
	}

	// Wait for in-flight requests to drain and verify goroutines return near baseline + global InFlight == 0.
	client.CloseIdleConnections()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if a.GlobalOverloadStats().InFlight == 0 && runtime.NumGoroutine() <= baselineGoroutines+25 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if st := a.GlobalOverloadStats(); st.InFlight != 0 {
		t.Fatalf("post-load GlobalOverloadStats.InFlight = %d, want 0", st.InFlight)
	}
	if g := runtime.NumGoroutine(); g > baselineGoroutines+25 {
		t.Fatalf("goroutines after drain = %d, baseline = %d", g, baselineGoroutines)
	}
}

func TestIntegrationBulkheadIsolationAndQueueBehavior(t *testing.T) {
	slowBackend, _, _ := startTrackedBackend(t, 400*time.Millisecond)
	fastBackend, _, _ := startTrackedBackend(t, 0)

	intPtr := func(v int) *int { return &v }
	strPtr := func(s string) *string { return &s }
	boolPtr := func(b bool) *bool { return &b }

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	routesJSON, _ := json.Marshal(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name:          "slowpool",
				Instances:     []config.InstanceConfig{{URL: slowBackend.URL}},
				HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
				MaxConcurrent: intPtr(5),
			},
			{
				Name:        "fastpool",
				Instances:   []config.InstanceConfig{{URL: fastBackend.URL}},
				HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
			},
			{
				Name:          "qpool",
				Instances:     []config.InstanceConfig{{URL: slowBackend.URL}},
				HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
				MaxConcurrent: intPtr(2),
				QueueSize:     intPtr(5),
				QueueTimeout:  strPtr("200ms"),
			},
		},
		Routes: []config.RouteConfig{
			{ID: "r-slow", PathPrefix: "/slow", Pool: "slowpool"},
			{ID: "r-fast", PathPrefix: "/fast", Pool: "fastpool"},
			{ID: "r-q", PathPrefix: "/q", Pool: "qpool"},
		},
	})
	_ = os.WriteFile(routesPath, routesJSON, 0o600)

	gwAddr := freeTCPAddr(t)
	cfg, err := config.Load(func(k string) string {
		return map[string]string{
			"GATEWAY_LISTEN_ADDR":   gwAddr,
			"GATEWAY_ROUTES_FILE":   routesPath,
			"GATEWAY_MAX_IN_FLIGHT": "5000",
			"GATEWAY_LOG_LEVEL":     "error",
		}[k]
	})
	if err != nil {
		t.Fatalf("config.Load error: %v", err)
	}
	cfg.AdminAddr = ""
	a, err := app.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- a.Run(ctx) }()
	defer func() {
		cancel()
		<-runDone
	}()

	gwURL := "http://" + gwAddr
	for i := 0; i < 40; i++ {
		if resp, err := http.Get(gwURL + "/healthz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}

	client := &http.Client{Timeout: 5 * time.Second}

	// Measure unloaded fastpool baseline p95.
	var baseFast []time.Duration
	for i := 0; i < 10; i++ {
		start := time.Now()
		resp, err := client.Get(gwURL + "/fast")
		d := time.Since(start)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("baseline fast GET failed: %v", err)
		}
		resp.Body.Close()
		baseFast = append(baseFast, d)
	}
	slices.Sort(baseFast)
	baseP95 := baseFast[len(baseFast)-1]
	if baseP95 < 2*time.Millisecond {
		baseP95 = 2 * time.Millisecond
	}

	// Saturate slowpool (cap 5) with 25 concurrent clients, while 15 concurrent fast clients hit fastpool.
	var wg sync.WaitGroup
	var fastErrs, slowOverloaded atomic.Int64
	var fastLatMu sync.Mutex
	var fastLats []time.Duration

	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(gwURL + "/slow")
			if err != nil {
				return
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(b), "pool_overloaded") {
				slowOverloaded.Add(1)
			}
		}()
	}

	for i := 0; i < 15; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				start := time.Now()
				resp, err := client.Get(gwURL + "/fast")
				d := time.Since(start)
				if err != nil || resp.StatusCode != http.StatusOK {
					fastErrs.Add(1)
					if resp != nil {
						resp.Body.Close()
					}
					continue
				}
				resp.Body.Close()
				fastLatMu.Lock()
				fastLats = append(fastLats, d)
				fastLatMu.Unlock()
			}
		}()
	}
	wg.Wait()

	if fastErrs.Load() > 0 {
		t.Fatalf("fastpool returned %d errors while slowpool was saturated", fastErrs.Load())
	}
	if slowOverloaded.Load() == 0 {
		t.Fatal("expected slowpool to return pool_overloaded 503 responses")
	}
	slices.Sort(fastLats)
	fastP95 := fastLats[int(float64(len(fastLats))*0.95)]
	// Generous 15x + 50ms ceiling accounts for -race test scheduling while proving no slowpool queueing spill.
	if fastP95 > baseP95*15+50*time.Millisecond {
		t.Fatalf("fastpool p95 %v degraded too far vs baseline %v", fastP95, baseP95)
	}

	// Queue behavior: cap=2, queue=5, queue_timeout=200ms, burst 30 against 400ms backend.
	var qWG sync.WaitGroup
	var q200, qTimeout, qShed atomic.Int64
	var qWaitMu sync.Mutex
	var maxRejectedWait time.Duration
	for i := 0; i < 30; i++ {
		qWG.Add(1)
		go func() {
			defer qWG.Done()
			start := time.Now()
			resp, err := client.Get(gwURL + "/q")
			d := time.Since(start)
			if err != nil {
				return
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			switch {
			case resp.StatusCode == http.StatusOK:
				q200.Add(1)
			case resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(b), "queue_timeout"):
				qTimeout.Add(1)
				qWaitMu.Lock()
				if d > maxRejectedWait {
					maxRejectedWait = d
				}
				qWaitMu.Unlock()
			case resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(b), "pool_overloaded"):
				qShed.Add(1)
			}
		}()
	}
	qWG.Wait()

	if q200.Load() > 7 { // at most initial cap(2)+queue(5) can finish on a single wave
		t.Fatalf("unexpectedly many admitted queued requests: q200=%d", q200.Load())
	}
	if qTimeout.Load() == 0 || qShed.Load() == 0 {
		t.Fatalf("expected both queue_timeout and pool_overloaded, got 200=%d timeout=%d shed=%d", q200.Load(), qTimeout.Load(), qShed.Load())
	}
	if maxRejectedWait > 500*time.Millisecond {
		t.Fatalf("queued request waited %v (> generous tolerance above 200ms queue_timeout)", maxRejectedWait)
	}
}

type blockingFakeLimiter struct {
	started chan struct{}
}

func (b *blockingFakeLimiter) Allow(ctx context.Context, key string) (ratelimit.Decision, error) {
	close(b.started)
	<-ctx.Done()
	return ratelimit.Decision{}, ctx.Err()
}

func TestIntegrationCancellationPropagatesAcrossLayers(t *testing.T) {
	globalLim, _ := overload.New(overload.Config{MaxConcurrent: 4})
	poolLim, _ := overload.New(overload.Config{MaxConcurrent: 4})
	fakeLim := &blockingFakeLimiter{started: make(chan struct{})}

	// Part 1: Client disconnect aborts blocking Redis/rate-limit call and releases Global + Pool slots.
	reg, _ := policy.BuildRegistryWithOptions(config.RoutesConfig{}, policy.BuildOptions{Backend: config.LimiterBackendLocal}, nil)
	_ = reg

	rateLimitHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := fakeLim.Allow(r.Context(), "k")
		if err != nil {
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	poolLookup := func(context.Context) (*overload.Limiter, string, bool) { return poolLim, "p", true }
	h := middleware.GlobalShed(globalLim, nil)(middleware.PoolBulkhead(poolLookup, nil)(rateLimitHandler))

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/rl", nil).WithContext(ctx1))
	}()
	<-fakeLim.started
	cancel1()
	select {
	case <-done1:
	case <-time.After(time.Second):
		t.Fatal("rate limiter did not abort promptly on client cancellation")
	}
	if globalLim.Stats().InFlight != 0 || poolLim.Stats().InFlight != 0 {
		t.Fatalf("slot leak after client cancel in rate limit: global=%+v pool=%+v", globalLim.Stats(), poolLim.Stats())
	}

	// Part 2: Client cancel mid-upstream releases global/pool slots AND cancels backend ctx.Done.
	backendSawCancel := make(chan struct{}, 1)
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		backendSawCancel <- struct{}{}
	}))
	defer upstreamSrv.Close()

	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout: time.Second, TLSHandshakeTimeout: 2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second, IdleConnTimeout: 10 * time.Second,
		MaxIdleConns: 16, MaxIdleConnsPerHost: 16,
	})
	defer tr.CloseIdleConnections()
	rp, _ := proxy.New(5*time.Second, tr, nil)
	falseVal := false
	snap, _ := router.BuildSnapshotWithLimits(config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name: "p", Instances: []config.InstanceConfig{{URL: upstreamSrv.URL}},
			HealthCheck: &config.HealthCheckConfig{Enabled: &falseVal},
		}},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p"}},
	}, nil, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100}, config.RouteValidationLimits{})

	h2 := middleware.GlobalShed(globalLim, nil)(router.New(snap, middleware.PoolBulkhead(poolLookup, nil)(rp)))
	gw2 := httptest.NewServer(h2)
	defer gw2.Close()

	ctx2, cancel2 := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel2()
	req2, _ := http.NewRequestWithContext(ctx2, http.MethodGet, gw2.URL+"/wait", nil)
	_, err := gw2.Client().Do(req2)
	if !errors.Is(err, context.DeadlineExceeded) && err == nil {
		t.Fatalf("expected client timeout err, got %v", err)
	}
	select {
	case <-backendSawCancel:
	case <-time.After(time.Second):
		t.Fatal("upstream handler did not see client disconnect cancellation")
	}
	if globalLim.Stats().InFlight != 0 || poolLim.Stats().InFlight != 0 {
		t.Fatalf("slot leak after upstream cancel: global=%+v pool=%+v", globalLim.Stats(), poolLim.Stats())
	}
}
