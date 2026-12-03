package admin_test

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/admin"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
)

func startAdminForPprofTest(t *testing.T, pprofEnabled bool) (*admin.Server, string) {
	t.Helper()
	var buf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
	reg := metrics.New(metrics.Options{Version: "pprof-test"})

	srv, err := admin.New(admin.Config{
		Addr:            "127.0.0.1:0",
		ShutdownTimeout: 2 * time.Second,
		PprofEnabled:    pprofEnabled,
	}, reg.Gatherer(), logger)
	if err != nil {
		t.Fatalf("admin.New error: %v", err)
	}
	ln, err := srv.Listen()
	if err != nil {
		t.Fatalf("srv.Listen error: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})
	return srv, "http://" + ln.Addr().String()
}

func TestAdminPprofDisabledReturns404AndKeepsWriteTimeout(t *testing.T) {
	srv, baseURL := startAdminForPprofTest(t, false)
	if srv.WriteTimeout() != admin.DefaultWriteTimeout {
		t.Fatalf("WriteTimeout = %s, want %s when pprof disabled", srv.WriteTimeout(), admin.DefaultWriteTimeout)
	}
	if srv.Handler() == http.DefaultServeMux {
		t.Fatal("admin handler must never be http.DefaultServeMux")
	}

	client := &http.Client{Timeout: 3 * time.Second}
	for _, ep := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/profile?seconds=1", "/debug/pprof/trace?seconds=1"} {
		resp, err := client.Get(baseURL + ep)
		if err != nil {
			t.Fatalf("GET %s error: %v", ep, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404 when pprof disabled", ep, resp.StatusCode)
		}
	}
}

func TestAdminPprofEnabledEndpointsBoundsAndConcurrency(t *testing.T) {
	srv, baseURL := startAdminForPprofTest(t, true)
	if srv.WriteTimeout() != admin.DefaultPprofWriteTimeout || srv.WriteTimeout() <= admin.MaxPprofSeconds*time.Second {
		t.Fatalf("WriteTimeout = %s, want %s (> %ds)", srv.WriteTimeout(), admin.DefaultPprofWriteTimeout, admin.MaxPprofSeconds)
	}
	if srv.Handler() == http.DefaultServeMux {
		t.Fatal("admin handler must never be http.DefaultServeMux")
	}

	client := &http.Client{Timeout: 10 * time.Second}

	// All explicit pprof endpoints must succeed on the admin port.
	for _, ep := range []string{
		"/debug/pprof/",
		"/debug/pprof/cmdline",
		"/debug/pprof/symbol",
		"/debug/pprof/heap",
		"/debug/pprof/allocs",
		"/debug/pprof/goroutine",
		"/debug/pprof/mutex",
		"/debug/pprof/block",
		"/debug/pprof/threadcreate",
		"/debug/pprof/trace?seconds=1",
	} {
		resp, err := client.Get(baseURL + ep)
		if err != nil {
			t.Fatalf("GET %s error: %v", ep, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s status = %d body=%q, want 200", ep, resp.StatusCode, string(body))
		}
	}

	// Seconds cap: <= 0, invalid, or > 60 must be rejected with 400.
	for _, bad := range []string{
		"/debug/pprof/profile?seconds=61",
		"/debug/pprof/trace?seconds=61",
		"/debug/pprof/heap?seconds=61",
		"/debug/pprof/profile?seconds=0",
		"/debug/pprof/profile?seconds=-1",
		"/debug/pprof/profile?seconds=notanumber",
	} {
		resp, err := client.Get(baseURL + bad)
		if err != nil {
			t.Fatalf("GET %s error: %v", bad, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("GET %s status = %d, want 400", bad, resp.StatusCode)
		}
	}

	// Concurrent profile/trace capture cap: only 1 allowed concurrently, others get 429.
	firstDone := make(chan int, 1)
	go func() {
		resp, err := client.Get(baseURL + "/debug/pprof/trace?seconds=2")
		if err != nil {
			firstDone <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		firstDone <- resp.StatusCode
	}()

	// Let the first trace capture connect and enter its 2s sleep before probing concurrency.
	time.Sleep(250 * time.Millisecond)
	var saw429 bool
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/debug/pprof/heap")
		if err != nil {
			t.Fatalf("concurrent GET /debug/pprof/heap error: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			saw429 = true
			if !strings.Contains(resp.Header.Get("Retry-After"), "5") {
				t.Errorf("expected Retry-After: 5 header on 429")
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("first capture status = %d, want 200", code)
	}
	if !saw429 {
		t.Fatal("expected second concurrent capture to receive 429 Too Many Requests")
	}

	// Once the first capture finishes, subsequent captures succeed again.
	afterResp, err := client.Get(baseURL + "/debug/pprof/heap")
	if err != nil {
		t.Fatalf("post-capture GET /debug/pprof/heap error: %v", err)
	}
	afterResp.Body.Close()
	if afterResp.StatusCode != http.StatusOK {
		t.Fatalf("post-capture GET /debug/pprof/heap status = %d, want 200", afterResp.StatusCode)
	}
}
