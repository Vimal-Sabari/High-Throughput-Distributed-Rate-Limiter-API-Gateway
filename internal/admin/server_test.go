package admin_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/admin"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
)

func TestAdminServerEndpointsMethodsAndShutdown(t *testing.T) {
	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)

	reg := metrics.New(metrics.Options{Version: "test-v1"})
	reg.ObserveConfigReload(true, time.Now())

	srv, err := admin.New(admin.Config{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 2 * time.Second,
	}, reg.Gatherer(), logger)
	if err != nil {
		t.Fatalf("admin.New error: %v", err)
	}
	ln, err := srv.Listen()
	if err != nil {
		t.Fatalf("srv.Listen error: %v", err)
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	baseURL := "http://" + ln.Addr().String()
	client := &http.Client{Timeout: 3 * time.Second}

	// 1. GET /metrics serves Prometheus exposition format.
	resp, err := client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
	}
	ct := resp.Header.Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Fatalf("GET /metrics Content-Type = %q, expected Prometheus text format", ct)
	}
	if !strings.Contains(string(body), "gateway_build_info") {
		t.Fatalf("GET /metrics missing gateway_build_info:\n%s", string(body))
	}

	// 2. HEAD /metrics succeeds.
	headResp, err := client.Head(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("HEAD /metrics error: %v", err)
	}
	headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD /metrics status = %d, want 200", headResp.StatusCode)
	}

	// 3. POST /metrics returns 405 Method Not Allowed.
	postResp, err := client.Post(baseURL+"/metrics", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST /metrics error: %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics status = %d, want 405", postResp.StatusCode)
	}

	// 4. GET /healthz returns 200.
	hzResp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz error: %v", err)
	}
	hzBody, _ := io.ReadAll(hzResp.Body)
	hzResp.Body.Close()
	if hzResp.StatusCode != http.StatusOK || string(hzBody) != `{"status":"ok"}` {
		t.Fatalf("GET /healthz = %d %q, want 200 ok", hzResp.StatusCode, string(hzBody))
	}

	// 5. Unknown path returns 404.
	unknownResp, err := client.Get(baseURL + "/unknown")
	if err != nil {
		t.Fatalf("GET /unknown error: %v", err)
	}
	unknownResp.Body.Close()
	if unknownResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /unknown status = %d, want 404", unknownResp.StatusCode)
	}

	// 6. Graceful shutdown completes promptly.
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("srv.Shutdown error: %v", err)
	}
	if err := <-serveErr; err != nil {
		t.Fatalf("srv.Serve returned error: %v", err)
	}
}

func TestAdminServerAddrInUseFailsListen(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen error: %v", err)
	}
	defer occupied.Close()

	reg := metrics.New(metrics.Options{})
	srv, err := admin.New(admin.Config{Addr: occupied.Addr().String()}, reg.Gatherer(), nil)
	if err != nil {
		t.Fatalf("admin.New error: %v", err)
	}
	if _, err := srv.Listen(); err == nil {
		t.Fatal("expected admin srv.Listen to fail when address is already in use")
	}
}
