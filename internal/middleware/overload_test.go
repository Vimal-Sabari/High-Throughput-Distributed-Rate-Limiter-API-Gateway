package middleware_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func TestGlobalShedAndHealthzAndErrorPayload(t *testing.T) {
	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)

	globalLim, err := overload.New(overload.Config{MaxConcurrent: 1})
	if err != nil {
		t.Fatalf("overload.New error: %v", err)
	}

	entered := make(chan struct{})
	releaseUpstream := make(chan struct{})
	slowBackend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-releaseUpstream
		w.WriteHeader(http.StatusOK)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.Handle("/", middleware.BodyLimit(1024, logger)(middleware.GlobalShed(globalLim, logger)(slowBackend)))
	h := middleware.Recover(logger)(middleware.RequestID()(mux))

	inFlightDone := make(chan int, 1)
	go func() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/slow", nil))
		inFlightDone <- rec.Code
	}()
	<-entered

	// While global cap is saturated, /healthz still returns 200 immediately!
	recHealth := httptest.NewRecorder()
	h.ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "http://gw.local/healthz", nil))
	if recHealth.Code != http.StatusOK {
		t.Fatalf("/healthz under saturation = %d, want 200", recHealth.Code)
	}

	// Excess request sheds immediately (< 50ms vs blocked upstream) with 503 JSON + headers.
	start := time.Now()
	recShed := httptest.NewRecorder()
	h.ServeHTTP(recShed, httptest.NewRequest(http.MethodGet, "http://gw.local/slow", nil))
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("shed took too long: %v", time.Since(start))
	}
	if recShed.Code != http.StatusServiceUnavailable {
		t.Fatalf("shed status = %d, want 503", recShed.Code)
	}
	if recShed.Header().Get("Retry-After") != "1" || recShed.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing Retry-After or Cache-Control headers: %v", recShed.Header())
	}
	var payload map[string]string
	if err := json.Unmarshal(recShed.Body.Bytes(), &payload); err != nil || payload["error"] != "overloaded" {
		t.Fatalf("shed body = %q, want {\"error\":\"overloaded\"}", recShed.Body.String())
	}

	close(releaseUpstream)
	if code := <-inFlightDone; code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", code)
	}
	if st := globalLim.Stats(); st.InFlight != 0 {
		t.Fatalf("InFlight = %d, want 0", st.InFlight)
	}
}

func TestBodyLimitContentLengthAndStreamingChunked(t *testing.T) {
	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)

	var backendReadErr atomicBool
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			backendReadErr.store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstreamSrv.Close()

	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout: 1 * time.Second, TLSHandshakeTimeout: 2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second, IdleConnTimeout: 10 * time.Second,
		MaxIdleConns: 16, MaxIdleConnsPerHost: 16,
	})
	defer tr.CloseIdleConnections()
	rp, err := proxy.New(5*time.Second, tr, logger)
	if err != nil {
		t.Fatalf("proxy.New error: %v", err)
	}
	falseVal := false
	snap, err := router.BuildSnapshotWithBackend(config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:        "p",
			Instances:   []config.InstanceConfig{{URL: upstreamSrv.URL}},
			HealthCheck: &config.HealthCheckConfig{Enabled: &falseVal},
		}},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p"}},
	}, nil, logger, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 100})
	if err != nil {
		t.Fatalf("BuildSnapshotWithBackend error: %v", err)
	}

	h := middleware.Recover(logger)(middleware.RequestID()(
		middleware.BodyLimit(32, logger)(router.New(snap, rp)),
	))
	gw := httptest.NewServer(h)
	defer gw.Close()

	// 1. Known Content-Length > 32 -> immediate 413 without touching upstream.
	resp1, err := gw.Client().Post(gw.URL+"/upload", "text/plain", strings.NewReader(strings.Repeat("a", 64)))
	if err != nil {
		t.Fatalf("POST known oversized error: %v", err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(string(b1), `"request_too_large"`) {
		t.Fatalf("Content-Length > limit got %d %q, want 413 request_too_large", resp1.StatusCode, string(b1))
	}

	// 2. Chunked unknown Content-Length (-1) exceeding 32 bytes -> aborted mid-stream with 413.
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte(strings.Repeat("b", 128)))
		_ = pw.Close()
	}()
	req2, _ := http.NewRequest(http.MethodPost, gw.URL+"/stream-upload", pr)
	req2.ContentLength = -1
	resp2, err := gw.Client().Do(req2)
	if err != nil {
		t.Fatalf("chunked POST error: %v", err)
	}
	b2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(string(b2), `"request_too_large"`) {
		t.Fatalf("chunked > limit got %d %q, want 413 request_too_large", resp2.StatusCode, string(b2))
	}
	_ = backendReadErr
}

type atomicBool struct{ v int32 }

func (b *atomicBool) store(x bool) {
	if x {
		b.v = 1
	} else {
		b.v = 0
	}
}

func TestShedSlotReleaseAcrossAllExitPaths(t *testing.T) {
	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)

	globalLim, _ := overload.New(overload.Config{MaxConcurrent: 10})
	poolLim, _ := overload.New(overload.Config{MaxConcurrent: 10})

	// Test every exit outcome releases BOTH globalLim and poolLim back to 0:
	// 200, 429-style early return, 502-style error, client cancel, panic, http.ErrAbortHandler.
	runPath := func(name string, inner http.HandlerFunc) {
		t.Run(name, func(t *testing.T) {
			lookup := func(context.Context) (*overload.Limiter, string, bool) {
				return poolLim, "p1", true
			}
			h := middleware.Recover(logger)(middleware.RequestID()(
				middleware.GlobalShed(globalLim, logger)(
					middleware.PoolBulkhead(lookup, logger)(inner),
				),
			))

			defer func() {
				_ = recover() // catch expected re-panicked http.ErrAbortHandler
				if g := globalLim.Stats().InFlight; g != 0 {
					t.Fatalf("%s leaked global slot: InFlight=%d", name, g)
				}
				if p := poolLim.Stats().InFlight; p != 0 {
					t.Fatalf("%s leaked pool slot: InFlight=%d", name, p)
				}
			}()

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "http://gw.local/test", nil)
			if name == "client_cancel" {
				ctx, cancel := context.WithCancel(req.Context())
				cancel()
				req = req.WithContext(ctx)
			}
			h.ServeHTTP(rec, req)
		})
	}

	runPath("ok_200", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	runPath("ratelimit_429", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	})
	runPath("upstream_502", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	runPath("client_cancel", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	runPath("handler_panic", func(w http.ResponseWriter, r *http.Request) {
		panic("unexpected handler crash")
	})
	runPath("abort_handler", func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	})
}
