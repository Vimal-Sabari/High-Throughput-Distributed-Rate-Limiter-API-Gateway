package proxy_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func newTestProxyHandler(t *testing.T, upstreamRaw string, reqTimeout time.Duration, logBuf *bytes.Buffer) (http.Handler, *http.Transport) {
	t.Helper()
	logger, err := logging.New(config.LogConfig{Level: "debug", Format: "json"}, logBuf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}
	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout:           1 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout:       30 * time.Second,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
	})
	p, err := proxy.New(reqTimeout, tr, logger)
	if err != nil {
		t.Fatalf("proxy.New() error: %v", err)
	}
	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "default", Instances: []config.InstanceConfig{{URL: upstreamRaw}}},
		},
		Routes: []config.RouteConfig{
			{ID: "catchall", PathPrefix: "/", Pool: "default"},
		},
	})
	if err != nil {
		t.Fatalf("router.BuildSnapshot() error: %v", err)
	}
	rt := router.New(snap, p)
	h := middleware.Recover(logger)(middleware.RequestID()(middleware.AccessLog(logger)(rt)))
	return h, tr
}

func TestProxyForwardingAndStatusPassthrough(t *testing.T) {
	var seenMethod, seenPath, seenQuery, seenBody, seenHost string
	var seenHeader string

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		seenMethod = r.Method
		seenPath = r.URL.Path
		seenQuery = r.URL.RawQuery
		seenBody = string(bodyBytes)
		seenHost = r.Host
		seenHeader = r.Header.Get("X-Custom-In")

		w.Header().Set("X-Backend-Header", "preserved")
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("upstream-teapot"))
	}))
	defer backend.Close()

	var logBuf bytes.Buffer
	h, tr := newTestProxyHandler(t, backend.URL, 5*time.Second, &logBuf)
	defer tr.CloseIdleConnections()

	gw := httptest.NewServer(h)
	defer gw.Close()

	req, err := http.NewRequest(http.MethodPut, gw.URL+"/items/42?filter=active&sort=asc", strings.NewReader("payload-body"))
	if err != nil {
		t.Fatalf("NewRequest error: %v", err)
	}
	req.Host = "client.example.org"
	req.Header.Set("X-Custom-In", "abc")

	resp, err := gw.Client().Do(req)
	if err != nil {
		t.Fatalf("Do error: %v", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusTeapot)
	}
	if resp.Header.Get("X-Backend-Header") != "preserved" {
		t.Errorf("X-Backend-Header = %q, want preserved", resp.Header.Get("X-Backend-Header"))
	}
	if string(respBody) != "upstream-teapot" {
		t.Errorf("body = %q, want upstream-teapot", string(respBody))
	}
	if seenMethod != http.MethodPut || seenPath != "/items/42" || seenQuery != "filter=active&sort=asc" || seenBody != "payload-body" || seenHeader != "abc" {
		t.Errorf("unexpected forwarded request: method=%q path=%q query=%q body=%q header=%q", seenMethod, seenPath, seenQuery, seenBody, seenHeader)
	}

	backendURL, _ := url.Parse(backend.URL)
	if seenHost != backendURL.Host {
		t.Errorf("outbound Host = %q, want upstream host %q", seenHost, backendURL.Host)
	}
}

func TestProxyHopByHopAndForwardedHeaders(t *testing.T) {
	var gotHeaders http.Header
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	var logBuf bytes.Buffer
	h, tr := newTestProxyHandler(t, backend.URL, 5*time.Second, &logBuf)
	defer tr.CloseIdleConnections()

	gw := httptest.NewServer(h)
	defer gw.Close()

	req, err := http.NewRequest(http.MethodGet, gw.URL+"/headers", nil)
	if err != nil {
		t.Fatalf("NewRequest error: %v", err)
	}
	req.Host = "public.gateway.test"
	req.Header.Set("X-Forwarded-For", "198.51.100.99")
	req.Header.Set("X-Forwarded-Host", "evil.spoofed.test")
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set("Forwarded", "for=198.51.100.99")
	req.Header.Set("Connection", "X-Custom-Hop, Keep-Alive")
	req.Header.Set("X-Custom-Hop", "drop-me")
	req.Header.Set("Keep-Alive", "timeout=5")
	req.Header.Set("X-Request-ID", "trace-id-123")

	resp, err := gw.Client().Do(req)
	if err != nil {
		t.Fatalf("Do error: %v", err)
	}
	_ = resp.Body.Close()

	if xff := gotHeaders.Get("X-Forwarded-For"); xff == "" || strings.Contains(xff, "198.51.100.99") {
		t.Errorf("X-Forwarded-For = %q, must be populated from real client IP without spoofed value", xff)
	}
	if xfh := gotHeaders.Get("X-Forwarded-Host"); xfh != "public.gateway.test" {
		t.Errorf("X-Forwarded-Host = %q, want public.gateway.test", xfh)
	}
	if xfp := gotHeaders.Get("X-Forwarded-Proto"); xfp != "http" {
		t.Errorf("X-Forwarded-Proto = %q, want http", xfp)
	}
	if fwd := gotHeaders.Get("Forwarded"); fwd != "" {
		t.Errorf("Forwarded = %q, want empty", fwd)
	}
	if gotHeaders.Get("X-Custom-Hop") != "" || gotHeaders.Get("Keep-Alive") != "" {
		t.Errorf("hop-by-hop headers were not stripped: X-Custom-Hop=%q Keep-Alive=%q", gotHeaders.Get("X-Custom-Hop"), gotHeaders.Get("Keep-Alive"))
	}
	if gotHeaders.Get("X-Request-ID") != "trace-id-123" {
		t.Errorf("X-Request-ID = %q, want trace-id-123", gotHeaders.Get("X-Request-ID"))
	}
}

func TestProxyErrors502And504(t *testing.T) {
	t.Run("upstream closed returns 502 without internal error details", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen error: %v", err)
		}
		closedAddr := ln.Addr().String()
		_ = ln.Close()

		var logBuf bytes.Buffer
		h, tr := newTestProxyHandler(t, "http://"+closedAddr, 2*time.Second, &logBuf)
		defer tr.CloseIdleConnections()

		gw := httptest.NewServer(h)
		defer gw.Close()

		resp, err := gw.Client().Get(gw.URL + "/down")
		if err != nil {
			t.Fatalf("Get error: %v", err)
		}
		defer resp.Body.Close()

		bodyBytes, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("status = %d, want %d (body: %s)", resp.StatusCode, http.StatusBadGateway, bodyBytes)
		}
		if strings.Contains(string(bodyBytes), "dial tcp") || strings.Contains(string(bodyBytes), closedAddr) {
			t.Fatalf("502 response leaked internal error details: %s", bodyBytes)
		}

		var errJSON map[string]string
		if err := json.Unmarshal(bodyBytes, &errJSON); err != nil {
			t.Fatalf("invalid JSON error body: %v", err)
		}
		if errJSON["error"] != "bad gateway" || errJSON["request_id"] == "" {
			t.Fatalf("unexpected 502 payload: %+v", errJSON)
		}
	})

	t.Run("upstream slower than request timeout returns 504", func(t *testing.T) {
		backendDone := make(chan struct{})
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(backendDone)
			select {
			case <-time.After(500 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		}))
		defer backend.Close()

		var logBuf bytes.Buffer
		h, tr := newTestProxyHandler(t, backend.URL, 60*time.Millisecond, &logBuf)
		defer tr.CloseIdleConnections()

		gw := httptest.NewServer(h)
		defer gw.Close()

		resp, err := gw.Client().Get(gw.URL + "/slow")
		if err != nil {
			t.Fatalf("Get error: %v", err)
		}
		defer resp.Body.Close()

		bodyBytes, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want %d (body: %s)", resp.StatusCode, http.StatusGatewayTimeout, bodyBytes)
		}
		if strings.Contains(string(bodyBytes), "deadline") {
			t.Fatalf("504 response leaked internal error text: %s", bodyBytes)
		}
		var errJSON map[string]string
		if err := json.Unmarshal(bodyBytes, &errJSON); err != nil {
			t.Fatalf("invalid JSON error body: %v", err)
		}
		if errJSON["error"] != "gateway timeout" || errJSON["request_id"] == "" {
			t.Fatalf("unexpected 504 payload: %+v", errJSON)
		}

		select {
		case <-backendDone:
		case <-time.After(2 * time.Second):
			t.Fatal("backend handler did not exit after timeout")
		}
	})
}

func TestProxyClientCancellationPropagates(t *testing.T) {
	backendStarted := make(chan struct{})
	backendCanceled := make(chan struct{})

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(backendStarted)
		<-r.Context().Done()
		close(backendCanceled)
	}))
	defer backend.Close()

	var logBuf bytes.Buffer
	h, tr := newTestProxyHandler(t, backend.URL, 5*time.Second, &logBuf)
	defer tr.CloseIdleConnections()

	gw := httptest.NewServer(h)
	defer gw.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, gw.URL+"/wait", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext error: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		resp, err := gw.Client().Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		errCh <- err
	}()

	<-backendStarted
	cancel()

	<-errCh
	select {
	case <-backendCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("backend did not observe context cancellation")
	}
}

func TestProxyStreamingNotBuffered(t *testing.T) {
	releaseSecondChunk := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		_, _ = w.Write([]byte("chunk-1\n"))
		flusher.Flush()

		<-releaseSecondChunk
		_, _ = w.Write([]byte("chunk-2\n"))
		flusher.Flush()
	}))
	defer backend.Close()

	var logBuf bytes.Buffer
	h, tr := newTestProxyHandler(t, backend.URL, 5*time.Second, &logBuf)
	defer tr.CloseIdleConnections()

	gw := httptest.NewServer(h)
	defer gw.Close()

	resp, err := gw.Client().Get(gw.URL + "/stream")
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	firstLineCh := make(chan string, 1)
	go func() {
		line, _ := reader.ReadString('\n')
		firstLineCh <- line
	}()

	select {
	case line := <-firstLineCh:
		if line != "chunk-1\n" {
			close(releaseSecondChunk)
			t.Fatalf("first chunk = %q, want chunk-1\\n", line)
		}
	case <-time.After(2 * time.Second):
		close(releaseSecondChunk)
		t.Fatal("timed out waiting for first streamed chunk before backend finished")
	}

	close(releaseSecondChunk)
	secondLine, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("ReadString second chunk error: %v", err)
	}
	if secondLine != "chunk-2\n" {
		t.Fatalf("second chunk = %q, want chunk-2\\n", secondLine)
	}
}

func TestProxyConnectionReuseAndConcurrency(t *testing.T) {
	var openedConns atomic.Int64
	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	backend.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			openedConns.Add(1)
		}
	}
	backend.Start()
	defer backend.Close()

	var logBuf bytes.Buffer
	h, tr := newTestProxyHandler(t, backend.URL, 5*time.Second, &logBuf)
	defer tr.CloseIdleConnections()

	gw := httptest.NewServer(h)
	defer gw.Close()

	client := gw.Client()
	for i := 0; i < 200; i++ {
		resp, err := client.Get(gw.URL + "/reuse")
		if err != nil {
			t.Fatalf("sequential request %d failed: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	if conns := openedConns.Load(); conns > 5 {
		t.Fatalf("opened %d backend connections for 200 sequential requests, expected strong reuse (<= 5)", conns)
	}

	var wg sync.WaitGroup
	const totalRequests = 300
	const workers = 100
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

	errCh := make(chan error, totalRequests)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				resp, err := parallelClient.Get(gw.URL + "/parallel")
				if err != nil {
					errCh <- err
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("parallel request failed: %v", err)
	}
}

func TestProxyTwoRoutesAndCleanedPath(t *testing.T) {
	var usersPath, ordersPath string
	usersBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		usersPath = r.URL.Path
		_, _ = w.Write([]byte("users-backend"))
	}))
	defer usersBackend.Close()

	ordersBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ordersPath = r.URL.Path
		_, _ = w.Write([]byte("orders-backend"))
	}))
	defer ordersBackend.Close()

	var logBuf bytes.Buffer
	logger, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}
	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout:           1 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 2 * time.Second,
		IdleConnTimeout:       10 * time.Second,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   16,
	})
	defer tr.CloseIdleConnections()

	p, err := proxy.New(2*time.Second, tr, logger)
	if err != nil {
		t.Fatalf("proxy.New() error: %v", err)
	}

	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: usersBackend.URL}}},
			{Name: "orders", Instances: []config.InstanceConfig{{URL: ordersBackend.URL}}},
		},
		Routes: []config.RouteConfig{
			{ID: "users-route", PathPrefix: "/users", Pool: "users"},
			{ID: "orders-route", PathPrefix: "/orders", Pool: "orders"},
		},
	})
	if err != nil {
		t.Fatalf("BuildSnapshot error: %v", err)
	}

	rt := router.New(snap, p)
	gw := httptest.NewServer(middleware.Recover(logger)(middleware.RequestID()(middleware.AccessLog(logger)(rt))))
	defer gw.Close()

	// Disable client-side path cleaning by sending a raw request path or using /orders/../users/profile
	// Note: http.NewRequest preserves path; send directly with Raw TCP or URL.Opaque? Actually http.Client sends u.Path as-is when constructed via Request.
	req1, _ := http.NewRequest(http.MethodGet, gw.URL+"/orders/../users/profile", nil)
	resp1, err := gw.Client().Do(req1)
	if err != nil {
		t.Fatalf("Do req1 error: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	if string(body1) != "users-backend" {
		t.Fatalf("body1 = %q, want users-backend", body1)
	}
	if usersPath != "/users/profile" {
		t.Fatalf("usersBackend received path %q, want cleaned /users/profile", usersPath)
	}

	resp2, err := gw.Client().Get(gw.URL + "/orders//42/")
	if err != nil {
		t.Fatalf("Get req2 error: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()

	if string(body2) != "orders-backend" {
		t.Fatalf("body2 = %q, want orders-backend", body2)
	}
	if ordersPath != "/orders/42" {
		t.Fatalf("ordersBackend received path %q, want cleaned /orders/42", ordersPath)
	}
}

func TestProxyNoHealthyUpstreamReturns503(t *testing.T) {
	var logBuf bytes.Buffer
	logger, err := logging.New(config.LogConfig{Level: "warn", Format: "json"}, &logBuf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}
	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout:           1 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 2 * time.Second,
		IdleConnTimeout:       10 * time.Second,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
	})
	defer tr.CloseIdleConnections()

	p, err := proxy.New(2*time.Second, tr, logger)
	if err != nil {
		t.Fatalf("proxy.New() error: %v", err)
	}

	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}}},
		},
		Routes: []config.RouteConfig{
			{ID: "users-route", PathPrefix: "/users", Pool: "users"},
		},
	})
	if err != nil {
		t.Fatalf("BuildSnapshot error: %v", err)
	}
	snap.Pools["users"].Instances[0].SetHealthy(false)

	rt := router.New(snap, p)
	gw := httptest.NewServer(middleware.Recover(logger)(middleware.RequestID()(middleware.AccessLog(logger)(rt))))
	defer gw.Close()

	resp, err := gw.Client().Get(gw.URL + "/users/123")
	if err != nil {
		t.Fatalf("Get error: %v", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body: %s)", resp.StatusCode, bodyBytes)
	}
	if resp.Header.Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", resp.Header.Get("Retry-After"))
	}

	var errJSON map[string]string
	if err := json.Unmarshal(bodyBytes, &errJSON); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
	if errJSON["error"] != "no_healthy_upstream" || errJSON["request_id"] == "" {
		t.Fatalf("unexpected 503 payload: %+v", errJSON)
	}
}
