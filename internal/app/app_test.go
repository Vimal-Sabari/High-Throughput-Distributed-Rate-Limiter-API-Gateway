package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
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

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New unexpected error: %v", err)
	}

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
