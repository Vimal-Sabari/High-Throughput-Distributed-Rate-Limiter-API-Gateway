package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func baseAppConfig(routesFile string) config.Config {
	return config.Config{
		RoutesFile: routesFile,
		Server: config.ServerConfig{
			ListenAddr:        "127.0.0.1:0",
			ShutdownTimeout:   2 * time.Second,
			ReadHeaderTimeout: 1 * time.Second,
			ReadTimeout:       2 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       10 * time.Second,
			RequestTimeout:    2 * time.Second,
		},
		Proxy: config.ProxyConfig{
			DialTimeout:           1 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
			IdleConnTimeout:       10 * time.Second,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   32,
		},
		Log: config.LogConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

func writeRoutesJSON(t *testing.T, path string, cfg config.RoutesConfig) {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal error: %v", err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatalf("os.WriteFile error: %v", err)
	}
}

func TestAppRunStopsOnContextCancel(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users"},
		},
	})

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	logger, err := logging.New(cfg.Log, &logBuf)
	if err != nil {
		t.Fatalf("logging.New() unexpected error: %v", err)
	}

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New() unexpected error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- application.Run(ctx)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("Run() returned unexpected error: %v", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not exit promptly after context cancellation")
	}

	logs := logBuf.String()
	for _, want := range []string{"starting", "127.0.0.1:0", "shutting down", "stopped"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs %q missing %q", logs, want)
		}
	}
}

func TestAppStartupInvalidRoutesFails(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "bad-routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "p1", Instances: nil},
		},
		Routes: []config.RouteConfig{
			{ID: "r1", PathPrefix: "bad", Pool: "missing"},
		},
	})

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	logger, _ := logging.New(cfg.Log, &logBuf)

	_, err := app.New(cfg, logger)
	if err == nil {
		t.Fatal("expected app.New to fail on invalid routes file")
	}
	for _, sub := range []string{"p1", "r1", "missing"} {
		if !strings.Contains(err.Error(), sub) {
			t.Errorf("startup error %q missing %q", err.Error(), sub)
		}
	}
}

func TestAppReloadAndConcurrency(t *testing.T) {
	backendA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("backend-A"))
	}))
	defer backendA.Close()

	backendB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("backend-B"))
	}))
	defer backendB.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	cfgA := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "pool-a", Instances: []config.InstanceConfig{{URL: backendA.URL}}},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "pool-a"},
		},
	}
	cfgB := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "pool-b", Instances: []config.InstanceConfig{{URL: backendB.URL}}},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "pool-b"},
		},
	}
	writeRoutesJSON(t, routesPath, cfgA)

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	logger, _ := logging.New(cfg.Log, &logBuf)

	application, err := app.New(cfg, logger, upstream.WithMaxStartJitter(0))
	if err != nil {
		t.Fatalf("app.New unexpected error: %v", err)
	}
	defer application.Close()

	gw := httptest.NewServer(application.Router())
	defer gw.Close()

	getBody := func(path string) string {
		resp, err := gw.Client().Get(gw.URL + path)
		if err != nil {
			t.Fatalf("Get %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	if got := getBody("/api/test"); got != "backend-A" {
		t.Fatalf("initial route = %q, want backend-A", got)
	}

	// Valid reload switches traffic to backend-B.
	writeRoutesJSON(t, routesPath, cfgB)
	if err := application.Reload(context.Background()); err != nil {
		t.Fatalf("valid Reload failed: %v", err)
	}
	if got := getBody("/api/test"); got != "backend-B" {
		t.Fatalf("post-reload route = %q, want backend-B", got)
	}

	// Invalid reload preserves backend-B and logs error.
	if err := os.WriteFile(routesPath, []byte(`{"pools":[],"routes":[{"id":"r1","path_prefix":"bad","pool":"ghost"}]}`), 0o600); err != nil {
		t.Fatalf("WriteFile error: %v", err)
	}
	if err := application.Reload(context.Background()); err == nil {
		t.Fatal("expected Reload to fail on invalid routes file")
	}
	if got := getBody("/api/test"); got != "backend-B" {
		t.Fatalf("after failed reload route = %q, want preserved backend-B", got)
	}
	if !strings.Contains(logBuf.String(), "routes reload validation failed") {
		t.Fatalf("expected error log for failed reload, got: %s", logBuf.String())
	}

	// Concurrent reloads + 200 parallel requests under -race.
	writeRoutesJSON(t, routesPath, cfgA)
	_ = application.Reload(context.Background())

	var wg sync.WaitGroup
	const workers = 50
	const totalRequests = 200
	jobs := make(chan struct{}, totalRequests)
	for i := 0; i < totalRequests; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	parallelClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 128,
		},
		Timeout: 5 * time.Second,
	}
	defer parallelClient.CloseIdleConnections()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				resp, err := parallelClient.Get(gw.URL + "/api/test")
				if err != nil {
					t.Errorf("parallel request error: %v", err)
					return
				}
				b, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if string(b) != "backend-A" && string(b) != "backend-B" {
					t.Errorf("unexpected response body: %q", b)
				}
			}
		}()
	}

	for r := 0; r < 10; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = application.Reload(context.Background())
		}()
	}
	wg.Wait()
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v: %s", timeout, msg)
}

func TestAppReloadCarriesHealthAndStopsOldCheckers(t *testing.T) {
	var downProbes atomic.Int64
	downBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			downProbes.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("down"))
	}))
	defer downBackend.Close()

	upBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte("up"))
	}))
	defer upBackend.Close()

	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	hc := &config.HealthCheckConfig{
		Path:               strPtr("/healthz"),
		Interval:           strPtr("40ms"),
		Timeout:            strPtr("20ms"),
		UnhealthyThreshold: intPtr(2),
		HealthyThreshold:   intPtr(2),
	}

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name: "svc",
				Instances: []config.InstanceConfig{
					{URL: downBackend.URL},
					{URL: upBackend.URL},
				},
				HealthCheck: hc,
			},
		},
		Routes: []config.RouteConfig{
			{ID: "svc", PathPrefix: "/svc", Pool: "svc"},
		},
	})

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	logger, _ := logging.New(cfg.Log, &logBuf)

	application, err := app.New(cfg, logger, upstream.WithMaxStartJitter(0))
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	defer application.Close()

	waitForCondition(t, 2*time.Second, func() bool {
		return !application.Router().Snapshot().Pools["svc"].Instances[0].IsHealthy()
	}, "downBackend marked unhealthy")

	// Reload keeping downBackend and upBackend in the same pool: downBackend must stay unhealthy.
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name: "svc",
				Instances: []config.InstanceConfig{
					{URL: downBackend.URL},
					{URL: upBackend.URL},
				},
				HealthCheck: hc,
			},
		},
		Routes: []config.RouteConfig{
			{ID: "svc-v2", PathPrefix: "/svc", Pool: "svc"},
		},
	})
	if err := application.Reload(context.Background()); err != nil {
		t.Fatalf("Reload error: %v", err)
	}

	// Carried over health state must not reset downBackend to optimistic-healthy.
	if application.Router().Snapshot().Pools["svc"].Instances[0].IsHealthy() {
		t.Fatal("reload reset previously unhealthy instance back to healthy")
	}

	// Remove downBackend in another reload and verify old checkers stopped probing it.
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name:        "svc",
				Instances:   []config.InstanceConfig{{URL: upBackend.URL}},
				HealthCheck: hc,
			},
		},
		Routes: []config.RouteConfig{
			{ID: "svc-v3", PathPrefix: "/svc", Pool: "svc"},
		},
	})
	if err := application.Reload(context.Background()); err != nil {
		t.Fatalf("Reload removing downBackend error: %v", err)
	}

	downProbes.Store(0)
	time.Sleep(80 * time.Millisecond)
	if n := downProbes.Load(); n != 0 {
		t.Fatalf("old checker continued probing removed instance (%d probes)", n)
	}
}

func TestAppEndToEndLoadBalancingAndHealthChecks(t *testing.T) {
	type mockNode struct {
		srv     *httptest.Server
		healthy atomic.Bool
		hits    atomic.Int64
	}

	newNode := func(name string) *mockNode {
		n := &mockNode{}
		n.healthy.Store(true)
		n.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				if n.healthy.Load() {
					w.WriteHeader(http.StatusOK)
				} else {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return
			}
			n.hits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(name))
		}))
		return n
	}

	n1 := newNode("node-1")
	defer n1.srv.Close()
	n2 := newNode("node-2")
	defer n2.srv.Close()
	n3 := newNode("node-3")
	defer n3.srv.Close()

	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{
				Name: "api",
				Instances: []config.InstanceConfig{
					{URL: n1.srv.URL},
					{URL: n2.srv.URL},
					{URL: n3.srv.URL},
				},
				HealthCheck: &config.HealthCheckConfig{
					Path:               strPtr("/healthz"),
					Interval:           strPtr("40ms"),
					Timeout:            strPtr("20ms"),
					UnhealthyThreshold: intPtr(2),
					HealthyThreshold:   intPtr(2),
				},
			},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "api"},
		},
	})

	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baselineGoroutines := runtime.NumGoroutine()

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	l, _ := logging.New(cfg.Log, &logBuf)
	application, err := app.New(cfg, l, upstream.WithMaxStartJitter(0))
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	defer application.Close()

	gw := httptest.NewServer(application.Router())
	defer gw.Close()

	// 1. Traffic spreads evenly across 3 healthy instances.
	for i := 0; i < 30; i++ {
		resp, err := gw.Client().Get(gw.URL + "/api/echo")
		if err != nil {
			t.Fatalf("Get error: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d, want 200", resp.StatusCode)
		}
	}
	if n1.hits.Load() != 10 || n2.hits.Load() != 10 || n3.hits.Load() != 10 {
		t.Fatalf("expected 10/10/10 spread, got %d/%d/%d", n1.hits.Load(), n2.hits.Load(), n3.hits.Load())
	}

	// 2. Take node-2 down: removed within interval*unhealthy_threshold + tolerance, zero 5xx after removal.
	n2.healthy.Store(false)
	pool := application.Router().Snapshot().Pools["api"]
	waitForCondition(t, 500*time.Millisecond, func() bool {
		return !pool.Instances[1].IsHealthy()
	}, "node-2 removed from rotation")

	n1.hits.Store(0)
	n2.hits.Store(0)
	n3.hits.Store(0)
	for i := 0; i < 40; i++ {
		resp, err := gw.Client().Get(gw.URL + "/api/echo")
		if err != nil {
			t.Fatalf("Get error: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected zero 5xx after unhealthy removal, got %d", resp.StatusCode)
		}
	}
	if n2.hits.Load() != 0 {
		t.Fatalf("unhealthy node-2 received %d requests, want 0", n2.hits.Load())
	}
	if n1.hits.Load() == 0 || n3.hits.Load() == 0 || n1.hits.Load()+n3.hits.Load() != 40 {
		t.Fatalf("expected all 40 requests on healthy nodes, got %d/%d", n1.hits.Load(), n3.hits.Load())
	}

	// 3. Bring node-2 back: rejoins rotation.
	n2.healthy.Store(true)
	waitForCondition(t, 500*time.Millisecond, func() bool {
		return pool.Instances[1].IsHealthy()
	}, "node-2 rejoined rotation")

	n1.hits.Store(0)
	n2.hits.Store(0)
	n3.hits.Store(0)
	for i := 0; i < 30; i++ {
		resp, err := gw.Client().Get(gw.URL + "/api/echo")
		if err != nil {
			t.Fatalf("Get error: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	if n2.hits.Load() == 0 {
		t.Fatal("recovered node-2 did not rejoin rotation")
	}

	// 4. All down -> 503 with Retry-After: 1.
	n1.healthy.Store(false)
	n2.healthy.Store(false)
	n3.healthy.Store(false)
	waitForCondition(t, 500*time.Millisecond, func() bool {
		return !pool.Instances[0].IsHealthy() && !pool.Instances[1].IsHealthy() && !pool.Instances[2].IsHealthy()
	}, "all instances unhealthy")

	resp, err := gw.Client().Get(gw.URL + "/api/echo")
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", resp.Header.Get("Retry-After"))
	}
	if !strings.Contains(string(body), "no_healthy_upstream") {
		t.Fatalf("unexpected 503 body: %s", body)
	}

	gw.CloseClientConnections()
	gw.Close()
	application.Close()

	waitForCondition(t, 2*time.Second, func() bool {
		return runtime.NumGoroutine() <= baselineGoroutines+2
	}, "checkers and servers leaked goroutines")
}

func TestAppReloadPolicyPreservationAndReset(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer backend.Close()

	disabled := false
	hc := &config.HealthCheckConfig{Enabled: &disabled}

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "p", Instances: []config.InstanceConfig{{URL: backend.URL}}, HealthCheck: hc},
		},
		Policies: []config.PolicyConfig{
			{ID: "stay", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 2},
			{ID: "change", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 2},
		},
		Routes: []config.RouteConfig{
			{ID: "r-stay", PathPrefix: "/stay", Pool: "p", Policy: "stay"},
			{ID: "r-change", PathPrefix: "/change", Pool: "p", Policy: "change"},
		},
	})

	var logBuf syncBuffer
	cfg := baseAppConfig(routesPath)
	logger, _ := logging.New(cfg.Log, &logBuf)
	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	defer application.Close()

	gw := httptest.NewServer(application.Router())
	defer gw.Close()

	// Exhaust Burst=2 on both /stay and /change.
	for _, p := range []string{"/stay", "/change"} {
		for i := 0; i < 2; i++ {
			resp, err := gw.Client().Get(gw.URL + p)
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatalf("warmup %s #%d = (%d, %v)", p, i, resp.StatusCode, err)
			}
			_ = resp.Body.Close()
		}
	}

	// Reload: "stay" unchanged, "change" updates Burst=3.
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "p", Instances: []config.InstanceConfig{{URL: backend.URL}}, HealthCheck: hc},
		},
		Policies: []config.PolicyConfig{
			{ID: "stay", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 2},
			{ID: "change", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 3},
		},
		Routes: []config.RouteConfig{
			{ID: "r-stay", PathPrefix: "/stay", Pool: "p", Policy: "stay"},
			{ID: "r-change", PathPrefix: "/change", Pool: "p", Policy: "change"},
		},
	})
	if err := application.Reload(context.Background()); err != nil {
		t.Fatalf("Reload error: %v", err)
	}

	// /stay still exhausted -> 429.
	respStay, err := gw.Client().Get(gw.URL + "/stay")
	if err != nil {
		t.Fatalf("Get /stay error: %v", err)
	}
	_ = respStay.Body.Close()
	if respStay.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("/stay after reload status = %d, want 429 (preserved state)", respStay.StatusCode)
	}

	// /change reset with Burst=3 -> 200.
	respChange, err := gw.Client().Get(gw.URL + "/change")
	if err != nil {
		t.Fatalf("Get /change error: %v", err)
	}
	_ = respChange.Body.Close()
	if respChange.StatusCode != http.StatusOK {
		t.Fatalf("/change after reload status = %d, want 200 (reset state)", respChange.StatusCode)
	}

	// Concurrent traffic during reload must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				if id == 0 && i%3 == 0 {
					_ = application.Reload(context.Background())
				}
				resp, err := gw.Client().Get(gw.URL + "/stay")
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}
		}(g)
	}
	wg.Wait()
}

func closedTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestAppRedisStartupOptionalAndShutdown(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users"},
		},
	})

	// Disabled when Addr is empty.
	var noRedisBuf syncBuffer
	noRedisLogger, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, &noRedisBuf)
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	appNoRedis, err := app.New(baseAppConfig(routesPath), noRedisLogger)
	if err != nil {
		t.Fatalf("app.New without Redis: %v", err)
	}
	if appNoRedis.RedisClient() != nil {
		t.Fatal("expected nil RedisClient when GATEWAY_REDIS_ADDR is empty")
	}
	appNoRedis.Close()

	// Optional Redis down on startup logs warning, redacts secret, and closes cleanly on Close().
	closedAddr := closedTCPAddr(t)
	cfg := baseAppConfig(routesPath)
	secret := "super-secret-redis-password"
	cfg.Redis = config.RedisConfig{
		Addr:           closedAddr,
		Password:       secret,
		DB:             0,
		KeyPrefix:      "rl",
		PoolSize:       4,
		MinIdleConns:   0,
		DialTimeout:    150 * time.Millisecond,
		ReadTimeout:    150 * time.Millisecond,
		WriteTimeout:   150 * time.Millisecond,
		PoolTimeout:    150 * time.Millisecond,
		OpTimeout:      150 * time.Millisecond,
		RequireOnStart: false,
	}

	var logBuf syncBuffer
	logger, err := logging.New(cfg.Log, &logBuf)
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New with RequireOnStart=false unexpected error: %v", err)
	}
	if application.RedisClient() == nil {
		t.Fatal("expected non-nil RedisClient")
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "redis unavailable at startup") {
		t.Fatalf("expected startup warning in logs, got %s", logs)
	}
	if strings.Contains(logs, secret) {
		t.Fatalf("Redis password leaked in logs: %s", logs)
	}

	application.Close()
	if err := application.RedisClient().Ping(context.Background()); !redisstore.IsKind(err, redisstore.KindUnavailable) {
		t.Fatalf("Ping after App.Close() kind = %v (err=%v), want unavailable", redisstore.Classify(err), err)
	}

	// RequireOnStart=true aborts startup cleanly when Redis is unreachable.
	cfg.Redis.RequireOnStart = true
	if _, err := app.New(cfg, logger); err == nil {
		t.Fatal("app.New with RequireOnStart=true expected error, got nil")
	} else if strings.Contains(err.Error(), secret) {
		t.Fatalf("Redis password leaked in error: %v", err)
	}
}

func TestAppInstanceIDLogAndRedisReloadRejection(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Policies: []config.PolicyConfig{
			{ID: "free", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users", Policy: "free"},
		},
	})

	// backend=redis without Redis addr rejected cleanly.
	badCfg := baseAppConfig(routesPath)
	badCfg.LimiterBackend = config.LimiterBackendRedis
	if _, err := app.New(badCfg, nil); err == nil {
		t.Fatal("expected error for backend=redis without Redis.Addr")
	}

	// backend=redis with RequireOnStart=false attaches instance id to every log line and
	// rejects reloads that violate Redis limiter bounds while keeping the old snapshot intact.
	closedAddr := closedTCPAddr(t)
	cfg := baseAppConfig(routesPath)
	cfg.LimiterBackend = config.LimiterBackendRedis
	cfg.InstanceID = "gw-alpha-01"
	cfg.Redis = config.RedisConfig{
		Addr:         closedAddr,
		KeyPrefix:    "rl",
		PoolSize:     4,
		DialTimeout:  50 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
		PoolTimeout:  50 * time.Millisecond,
		OpTimeout:    50 * time.Millisecond,
	}

	var logBuf syncBuffer
	logger, err := logging.New(cfg.Log, &logBuf)
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	defer application.Close()

	// Write a reload file exceeding 2^52 TB bound -> Reload must fail and preserve old snapshot.
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Policies: []config.PolicyConfig{
			{ID: "free", Algorithm: "token_bucket", Limit: 4_503_600, Per: "1s", Burst: 4_503_600},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users", Policy: "free"},
		},
	})

	if err := application.Reload(context.Background()); err == nil {
		t.Fatal("expected Reload failure on 2^52 policy violation")
	}
	pol, ok := application.Router().Snapshot().Registry.Policy("free")
	if !ok || pol.Burst != 5 {
		t.Fatalf("old snapshot policy lost after failed reload: ok=%v pol=%+v", ok, pol)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- application.Run(ctx) }()
	time.Sleep(30 * time.Millisecond)
	cancel()
	if runErr := <-errCh; runErr != nil {
		t.Fatalf("Run: %v", runErr)
	}

	// Verify every JSON log line carries "instance":"gw-alpha-01".
	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) < 3 {
		t.Fatalf("expected multiple log lines, got %d:\n%s", len(lines), logBuf.String())
	}
	for i, line := range lines {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("log line %d invalid JSON %q: %v", i, line, err)
		}
		if got, _ := obj["instance"].(string); got != "gw-alpha-01" {
			t.Fatalf("log line %d missing instance=gw-alpha-01: %s", i, line)
		}
	}
}

func TestAppFallbackDetectorSeedingExpectedReplicasAndLocalWarning(t *testing.T) {
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	writeRoutesJSON(t, routesPath, config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Policies: []config.PolicyConfig{
			{ID: "bl_pol", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeBoundedLocal},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users", Policy: "bl_pol"},
		},
	})

	// 1. backend=local accepts failure_mode even with ExpectedReplicas=0 and logs one warning listing affected policy IDs.
	var localBuf syncBuffer
	localLogger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &localBuf)
	localCfg := baseAppConfig(routesPath)
	localCfg.LimiterBackend = config.LimiterBackendLocal
	appLocal, err := app.New(localCfg, localLogger)
	if err != nil {
		t.Fatalf("app.New local with failure_mode unexpected error: %v", err)
	}
	appLocal.Close()
	if !strings.Contains(localBuf.String(), "no effect") || !strings.Contains(localBuf.String(), "bl_pol") {
		t.Fatalf("expected startup warning listing bl_pol, got:\n%s", localBuf.String())
	}

	// 2. backend=redis with bounded_local requires ExpectedReplicas >= 1.
	closedAddr := closedTCPAddr(t)
	redisCfg := baseAppConfig(routesPath)
	redisCfg.LimiterBackend = config.LimiterBackendRedis
	redisCfg.Redis = config.RedisConfig{
		Addr: closedAddr, KeyPrefix: "rl", PoolSize: 4,
		DialTimeout: 50 * time.Millisecond, ReadTimeout: 50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond, PoolTimeout: 50 * time.Millisecond, OpTimeout: 50 * time.Millisecond,
	}
	if _, err := app.New(redisCfg, localLogger); err == nil {
		t.Fatal("expected ExpectedReplicas error under backend=redis with bounded_local")
	}

	// 3. When Redis ping fails on startup (RequireOnStart=false), Detector starts Degraded immediately.
	redisCfg.Fallback = config.FallbackConfig{
		RedisFailureThreshold: 5,
		RedisProbeInterval:    time.Second,
		RedisProbeMaxInterval: 10 * time.Second,
		ExpectedReplicas:      2,
		SafetyPercent:         80,
		LeaseTTL:              2 * time.Second,
	}
	appRedis, err := app.New(redisCfg, localLogger)
	if err != nil {
		t.Fatalf("app.New seeded degraded: %v", err)
	}
	defer appRedis.Close()
	if appRedis.Detector() == nil || appRedis.Detector().State() != fallback.StateDegraded {
		t.Fatalf("expected detector seeded Degraded on failed startup ping, got %v", appRedis.Detector())
	}
}

func TestAppStartupAndReloadRejectRouteTimeoutExceedingWriteTimeout(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	boolPtr := func(b bool) *bool { return &b }

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer backend.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	badStartupCfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:        "p",
			Instances:   []config.InstanceConfig{{URL: backend.URL}},
			HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
		}},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p", Timeout: strPtr("60s")}},
	}
	writeRoutesJSON(t, routesPath, badStartupCfg)

	cfg := baseAppConfig(routesPath)
	cfg.Server.WriteTimeout = 30 * time.Second
	cfg.Server.RequestTimeout = 10 * time.Second
	cfg.Proxy.ResponseHeaderTimeout = 5 * time.Second

	var logBuf syncBuffer
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)

	if _, err := app.New(cfg, logger); err == nil || !strings.Contains(err.Error(), "WRITE_TIMEOUT") {
		t.Fatalf("expected startup WRITE_TIMEOUT cross-validation error, got %v", err)
	}

	// Start with valid timeout (< 30s), then attempt reload with timeout >= 30s -> rejected, old snapshot stays live.
	goodCfg := badStartupCfg
	goodCfg.Routes = []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p", Timeout: strPtr("5s")}}
	writeRoutesJSON(t, routesPath, goodCfg)

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New valid error: %v", err)
	}
	defer application.Close()

	gw := httptest.NewServer(application.Router())
	defer gw.Close()

	writeRoutesJSON(t, routesPath, badStartupCfg)
	if err := application.Reload(context.Background()); err == nil || !strings.Contains(err.Error(), "WRITE_TIMEOUT") {
		t.Fatalf("expected reload WRITE_TIMEOUT rejection, got %v", err)
	}

	resp, err := gw.Client().Get(gw.URL + "/ok")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("old snapshot should continue serving after failed reload: status=%v err=%v", resp, err)
	}
	resp.Body.Close()
}
