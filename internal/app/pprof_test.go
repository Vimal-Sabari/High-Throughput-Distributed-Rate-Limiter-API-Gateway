package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func TestAppPprofIsolationStartupWarnAndPublic404(t *testing.T) {
	prevMutex := runtime.SetMutexProfileFraction(-1)
	t.Cleanup(func() {
		runtime.SetMutexProfileFraction(prevMutex)
		runtime.SetBlockProfileRate(0)
	})

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	routesJSON := fmt.Sprintf(`{
		"pools": [{"name": "p1", "instances": [{"url": %q}]}],
		"routes": [{"id": "api", "path_prefix": "/api", "pool": "p1"}]
	}`, backend.URL)
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	if err := os.WriteFile(routesPath, []byte(routesJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pubAddr := pubLn.Addr().String()
	_ = pubLn.Close()

	var logBuf bytes.Buffer
	logCfg := config.LogConfig{
		Level:                  "info",
		Format:                 "json",
		AccessLogMode:          config.AccessLogModeAll,
		AccessLogSlowThreshold: 1 * time.Second,
		AccessLogMaxPerSecond:  50,
	}
	logger, err := logging.New(logCfg, &logBuf)
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		AdminAddr:      "127.0.0.1:0",
		RoutesFile:     routesPath,
		LimiterMaxKeys: 1000,
		LimiterBackend: config.LimiterBackendLocal,
		InstanceID:     "gw-pprof-test",
		Server: config.ServerConfig{
			ListenAddr:          pubAddr,
			ShutdownTimeout:     2 * time.Second,
			ReadHeaderTimeout:   2 * time.Second,
			ReadTimeout:         5 * time.Second,
			WriteTimeout:        10 * time.Second,
			IdleTimeout:         10 * time.Second,
			RequestTimeout:      5 * time.Second,
			MaxConnections:      100,
			MaxInFlight:         100,
			MaxRequestBodyBytes: 1024 * 1024,
			MaxHeaderBytes:      65536,
		},
		Proxy: config.ProxyConfig{
			DialTimeout:           1 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
			IdleConnTimeout:       10 * time.Second,
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   16,
		},
		Log: logCfg,
		Pprof: config.PprofConfig{
			Enabled:       true,
			MutexFraction: 4,
			BlockRate:     100000,
		},
	}

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	defer application.Close()

	if application.PublicHandler() == nil || application.PublicHandler() == http.DefaultServeMux {
		t.Fatal("public handler must be non-nil and never http.DefaultServeMux")
	}
	if application.AdminHandler() == nil || application.AdminHandler() == http.DefaultServeMux {
		t.Fatal("admin handler must be non-nil and never http.DefaultServeMux")
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 4 {
		t.Fatalf("mutex profile fraction = %d, want 4", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- application.Run(ctx) }()

	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(3 * time.Second)
	var adminBase string
	for time.Now().Before(deadline) {
		if addr := application.AdminBoundAddr(); addr != "" {
			resp, err := client.Get("http://" + addr + "/healthz")
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				adminBase = "http://" + addr
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if adminBase == "" {
		cancel()
		t.Fatal("admin listener did not become ready")
	}

	// Admin port exposes /debug/pprof/.
	admResp, err := client.Get(adminBase + "/debug/pprof/")
	if err != nil {
		cancel()
		t.Fatalf("GET admin /debug/pprof/ error: %v", err)
	}
	admResp.Body.Close()
	if admResp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("admin /debug/pprof/ status = %d, want 200", admResp.StatusCode)
	}

	// Public listener treats /debug/pprof/ as a normal unmatched route (404 JSON no_route).
	pubResp, err := client.Get("http://" + pubAddr + "/debug/pprof/")
	if err != nil {
		cancel()
		t.Fatalf("GET public /debug/pprof/ error: %v", err)
	}
	pubBody, _ := io.ReadAll(pubResp.Body)
	pubResp.Body.Close()
	if pubResp.StatusCode != http.StatusNotFound || !strings.Contains(string(pubBody), "no_route") {
		cancel()
		t.Fatalf("public /debug/pprof/ = %d %q, want 404 no_route", pubResp.StatusCode, string(pubBody))
	}

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("application.Run error: %v", err)
	}

	// Startup warning log must mention pprof enabled + admin bind address.
	var sawWarn bool
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["level"] == "WARN" && strings.Contains(fmt.Sprint(entry["msg"]), "pprof") {
			if entry["admin_addr"] == "127.0.0.1:0" {
				sawWarn = true
			}
		}
	}
	if !sawWarn {
		t.Fatalf("expected WARN startup log containing pprof and admin_addr, got:\n%s", logBuf.String())
	}
}
