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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func TestAppStartupConfigLogRedactionAndRequestCorrelation(t *testing.T) {
	var hits atomic.Int32
	failingBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failingBackend.Close()

	healthyBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("healthy"))
	}))
	defer healthyBackend.Close()

	keyHash := "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b" // sha256("1")
	routesJSON := fmt.Sprintf(`{
		"pools": [
			{
				"name": "app-pool",
				"instances": [
					{"url": %q},
					{"url": %q}
				],
				"retry": {
					"enabled": true,
					"max_attempts": 2,
					"statuses": [503]
				}
			}
		],
		"policies": [
			{"id": "pro", "algorithm": "token_bucket", "limit": 100, "per": "1m", "burst": 10}
		],
		"api_keys": [
			{"key_sha256": %q, "policy": "pro", "label": "acme-prod"}
		],
		"routes": [
			{"id": "items", "path_prefix": "/items", "pool": "app-pool", "policy": "pro"}
		]
	}`, failingBackend.URL, healthyBackend.URL, keyHash)

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	if err := os.WriteFile(routesPath, []byte(routesJSON), 0o600); err != nil {
		t.Fatalf("write routes: %v", err)
	}

	var logBuf bytes.Buffer
	logCfg := config.LogConfig{
		Level:                  "debug",
		Format:                 "json",
		AccessLogMode:          config.AccessLogModeAll,
		AccessLogSlowThreshold: 1 * time.Second,
		AccessLogSampleRate:    0,
		AccessLogMaxPerSecond:  50,
	}
	logger, err := logging.New(logCfg, &logBuf)
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve listen port: %v", err)
	}
	listenAddr := ln.Addr().String()
	_ = ln.Close()

	cfg := config.Config{
		AdminAddr:      "",
		RoutesFile:     routesPath,
		LimiterMaxKeys: 1000,
		LimiterBackend: config.LimiterBackendLocal,
		InstanceID:     "gw-log-test",
		Server: config.ServerConfig{
			ListenAddr:          listenAddr,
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
		Redis: config.RedisConfig{
			Password: "super-secret-password-value",
		},
	}

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	defer application.Close()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- application.Run(ctx) }()

	// Poll /healthz until the live listener is ready.
	baseURL := "http://" + listenAddr
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/healthz")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Send one routed request with API key against the live gateway HTTP server.
	req, err := http.NewRequest(http.MethodGet, baseURL+"/items/42?token=querysecret", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("X-API-Key", "1")
	req.Header.Set("X-Request-ID", "e2e-req-987")
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("client.Do: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("application.Run: %v", err)
	}

	raw := logBuf.String()
	if strings.Contains(raw, "super-secret-password-value") || strings.Contains(raw, "querysecret") {
		t.Fatalf("logs leaked secret material: %s", raw)
	}

	var foundStartup, foundAccess bool
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid json line %q: %v", line, err)
		}
		switch entry["msg"] {
		case "starting":
			foundStartup = true
			if entry["instance"] != "gw-log-test" {
				t.Errorf("starting instance = %v, want gw-log-test", entry["instance"])
			}
			if entry["version"] == "" || entry["version"] == nil {
				t.Errorf("starting missing version: %v", entry)
			}
			cfgMap, ok := entry["config"].(map[string]any)
			if !ok {
				t.Errorf("starting missing config object: %v", entry["config"])
			} else {
				redisMap, _ := cfgMap["redis"].(map[string]any)
				if redisMap["password"] != "[REDACTED]" {
					t.Errorf("redis password = %v, want [REDACTED]", redisMap["password"])
				}
			}
		case "request":
			if entry["path"] == "/healthz" {
				if _, ok := entry["route"]; ok {
					t.Errorf("/healthz should omit route field: %v", entry)
				}
				continue
			}
			foundAccess = true
			if entry["request_id"] != "e2e-req-987" || entry["instance"] != "gw-log-test" {
				t.Errorf("access log correlation fields missing: %v", entry)
			}
			if entry["api_key_label"] != "acme-prod" || entry["outcome"] != "proxied" {
				t.Errorf("unexpected access log metadata: %v", entry)
			}
		case "retrying request on alternate upstream instance":
			if entry["request_id"] != "e2e-req-987" || entry["instance"] != "gw-log-test" {
				t.Errorf("retry log correlation missing: %v", entry)
			}
		}
	}
	if !foundStartup || !foundAccess {
		t.Fatalf("missing startup (%v) or access (%v) log in:\n%s", foundStartup, foundAccess, raw)
	}
}
