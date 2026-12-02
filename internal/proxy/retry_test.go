package proxy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func boolPtr(v bool) *bool        { return &v }
func intPtr(v int) *int           { return &v }
func int64Ptr(v int64) *int64     { return &v }
func floatPtr(v float64) *float64 { return &v }
func strPtr(v string) *string     { return &v }

func buildResilientGateway(
	t *testing.T,
	poolCfg config.PoolConfig,
	reqTimeout time.Duration,
	rt http.RoundTripper,
	retryOpts ...proxy.RetryOption,
) (http.Handler, *router.Snapshot, *http.Transport) {
	t.Helper()
	var logBuf bytes.Buffer
	logger, err := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)
	if err != nil {
		t.Fatalf("logging.New() error: %v", err)
	}
	var ownedTr *http.Transport
	if rt == nil {
		ownedTr = proxy.NewTransport(config.ProxyConfig{
			DialTimeout:           1 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 5 * time.Second,
			IdleConnTimeout:       30 * time.Second,
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   64,
		})
		rt = ownedTr
	}
	p, err := proxy.New(reqTimeout, rt, logger, retryOpts...)
	if err != nil {
		t.Fatalf("proxy.New() error: %v", err)
	}
	snap, err := router.BuildSnapshotWithConfig(config.RoutesConfig{
		Pools:  []config.PoolConfig{poolCfg},
		Routes: []config.RouteConfig{{ID: "api", PathPrefix: "/", Pool: poolCfg.Name}},
	}, nil, logger, 1024, nil)
	if err != nil {
		t.Fatalf("BuildSnapshotWithConfig() error: %v", err)
	}
	rtr := router.New(snap, p)
	h := middleware.Recover(logger)(middleware.RequestID()(rtr))
	return h, snap, ownedTr
}

func TestRetryGETSuccessOnAlternateInstanceAndPOSTNotRetried(t *testing.T) {
	var hits0, hits1 atomic.Int64
	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits0.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("inst0-503"))
	}))
	defer srv0.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("inst1-ok"))
	}))
	defer srv1.Close()

	poolCfg := config.PoolConfig{
		Name: "api",
		Instances: []config.InstanceConfig{
			{URL: srv0.URL},
			{URL: srv1.URL},
		},
		HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(2),
			BackoffBase:        strPtr("1ms"),
			BackoffMax:         strPtr("2ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(100),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	h, _, tr := buildResilientGateway(t, poolCfg, 5*time.Second, nil)
	defer tr.CloseIdleConnections()
	gw := httptest.NewServer(h)
	defer gw.Close()

	// Pick #1 goes to srv0 -> 503 -> retried onto srv1 -> 200.
	resp, err := gw.Client().Get(gw.URL + "/items")
	if err != nil {
		t.Fatalf("GET error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "inst1-ok" {
		t.Fatalf("GET got %d %q, want 200 inst1-ok", resp.StatusCode, string(body))
	}
	if hits0.Load() != 1 || hits1.Load() != 1 {
		t.Fatalf("GET hits got (%d, %d), want (1, 1)", hits0.Load(), hits1.Load())
	}

	// GET #1 consumed index 0 (srv0) and index 1 (srv1) on retry, so RR next points to srv0 again.
	// Send POST (hits srv0 -> 503 and NOT retried).
	postResp, err := gw.Client().Post(gw.URL+"/items", "text/plain", strings.NewReader("create"))
	if err != nil {
		t.Fatalf("POST error: %v", err)
	}
	postBody, _ := io.ReadAll(postResp.Body)
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusServiceUnavailable || string(postBody) != "inst0-503" {
		t.Fatalf("POST got %d %q, want 503 inst0-503 (no retry)", postResp.StatusCode, string(postBody))
	}
	if hits0.Load() != 2 || hits1.Load() != 1 {
		t.Fatalf("after POST hits got (%d, %d), want (2, 1)", hits0.Load(), hits1.Load())
	}
}

func TestRetryBodyBufferingAndChunked(t *testing.T) {
	var hits0, hits1 atomic.Int64
	var gotBody1 string
	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		hits0.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("from-srv0"))
	}))
	defer srv0.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotBody1 = string(b)
		hits1.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("from-srv1"))
	}))
	defer srv1.Close()

	makeGW := func(maxRetryBodyBytes int64) (*httptest.Server, *http.Transport) {
		poolCfg := config.PoolConfig{
			Name:           "api",
			Instances:      []config.InstanceConfig{{URL: srv0.URL}, {URL: srv1.URL}},
			HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
			CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
			Retry: &config.RetryConfig{
				Enabled:            boolPtr(true),
				MaxAttempts:        intPtr(2),
				BackoffBase:        strPtr("1ms"),
				BackoffMax:         strPtr("2ms"),
				BudgetRatio:        floatPtr(1.0),
				BudgetMinPerSecond: intPtr(100),
				Methods:            []string{"PUT"},
				Statuses:           []int{503},
				MaxRetryBodyBytes:  int64Ptr(maxRetryBodyBytes),
			},
		}
		h, _, tr := buildResilientGateway(t, poolCfg, 5*time.Second, nil)
		return httptest.NewServer(h), tr
	}

	// 1. max_retry_body_bytes = 0 disables body buffering -> PUT with body is NOT retried.
	gw0, tr0 := makeGW(0)
	req1, _ := http.NewRequest(http.MethodPut, gw0.URL+"/doc", strings.NewReader("hello"))
	resp1, err := gw0.Client().Do(req1)
	if err != nil {
		t.Fatalf("PUT 1 error: %v", err)
	}
	resp1.Body.Close()
	gw0.Close()
	tr0.CloseIdleConnections()
	if resp1.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("max_retry_body_bytes=0: got status %d, want 503", resp1.StatusCode)
	}
	if hits0.Load() != 1 || hits1.Load() != 0 {
		t.Fatalf("max_retry_body_bytes=0: hits (%d,%d), want (1,0)", hits0.Load(), hits1.Load())
	}

	// 2. max_retry_body_bytes = 16 buffers small body and replays identically on srv1.
	hits0.Store(0)
	hits1.Store(0)
	gotBody1 = ""
	gw16, tr16 := makeGW(16)
	defer gw16.Close()
	defer tr16.CloseIdleConnections()

	req2, _ := http.NewRequest(http.MethodPut, gw16.URL+"/doc", strings.NewReader("small-body"))
	resp2, err := gw16.Client().Do(req2)
	if err != nil {
		t.Fatalf("PUT 2 error: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || gotBody1 != "small-body" {
		t.Fatalf("buffered PUT got status=%d body=%q, want 200 small-body", resp2.StatusCode, gotBody1)
	}

	// Advance RR past srv1 so next request starts on srv0 again.
	reqAdvance, _ := http.NewRequest(http.MethodPut, gw16.URL+"/doc", nil)
	ra, _ := gw16.Client().Do(reqAdvance)
	ra.Body.Close()

	// 3. Body > 16 bytes is streamed untouched without buffering -> NOT retried.
	before0 := hits0.Load()
	before1 := hits1.Load()
	req3, _ := http.NewRequest(http.MethodPut, gw16.URL+"/doc", strings.NewReader("this-body-exceeds-16-bytes"))
	resp3, err := gw16.Client().Do(req3)
	if err != nil {
		t.Fatalf("PUT 3 error: %v", err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("over-limit PUT got %d, want 503", resp3.StatusCode)
	}
	if hits0.Load() != before0+1 || hits1.Load() != before1 {
		t.Fatalf("over-limit PUT retried unexpectedly: before (%d,%d), after (%d,%d)", before0, before1, hits0.Load(), hits1.Load())
	}

	// Advance RR past srv1 again so next starts on srv0.
	reqAdvance2, _ := http.NewRequest(http.MethodPut, gw16.URL+"/doc", nil)
	ra2, _ := gw16.Client().Do(reqAdvance2)
	ra2.Body.Close()

	// 4. Chunked / unknown ContentLength (-1) is streamed untouched -> NOT retried.
	before0 = hits0.Load()
	before1 = hits1.Load()
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte("chunk"))
		_ = pw.Close()
	}()
	req4, _ := http.NewRequest(http.MethodPut, gw16.URL+"/doc", pr)
	req4.ContentLength = -1
	resp4, err := gw16.Client().Do(req4)
	if err != nil {
		t.Fatalf("PUT 4 error: %v", err)
	}
	resp4.Body.Close()
	if resp4.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("chunked PUT got %d, want 503", resp4.StatusCode)
	}
	if hits0.Load() != before0+1 || hits1.Load() != before1 {
		t.Fatalf("chunked PUT retried unexpectedly: before (%d,%d), after (%d,%d)", before0, before1, hits0.Load(), hits1.Load())
	}
}

func TestRetryMaxAttemptsCapAndDeterministicBackoffAndCancel(t *testing.T) {
	var totalHits atomic.Int64
	makeFailing := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			totalHits.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
	}
	s0, s1, s2 := makeFailing(), makeFailing(), makeFailing()
	defer s0.Close()
	defer s1.Close()
	defer s2.Close()

	var sleeps []time.Duration
	var randArgs []int64
	poolCfg := config.PoolConfig{
		Name:           "api",
		Instances:      []config.InstanceConfig{{URL: s0.URL}, {URL: s1.URL}, {URL: s2.URL}},
		HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(3),
			BackoffBase:        strPtr("20ms"),
			BackoffMax:         strPtr("50ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(100),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	h, _, tr := buildResilientGateway(
		t,
		poolCfg,
		5*time.Second,
		nil,
		proxy.WithRetryRand(func(n int64) int64 {
			randArgs = append(randArgs, n)
			return n - 1
		}),
		proxy.WithRetrySleep(func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		}),
	)
	defer tr.CloseIdleConnections()
	gw := httptest.NewServer(h)
	defer gw.Close()

	resp, err := gw.Client().Get(gw.URL + "/x")
	if err != nil {
		t.Fatalf("GET error: %v", err)
	}
	resp.Body.Close()

	if totalHits.Load() != 3 {
		t.Fatalf("totalHits = %d, want 3 (1 initial + 2 retries)", totalHits.Load())
	}
	if len(sleeps) != 2 {
		t.Fatalf("len(sleeps) = %d, want 2", len(sleeps))
	}
	if len(randArgs) != 2 || randArgs[0] != int64(20*time.Millisecond)+1 || randArgs[1] != int64(40*time.Millisecond)+1 {
		t.Fatalf("unexpected backoff caps sent to randFn: %v", randArgs)
	}

	// Cancel during real backoff sleep aborts promptly and stops retrying.
	totalHits.Store(0)
	poolCfg.Retry.BackoffBase = strPtr("2s")
	poolCfg.Retry.BackoffMax = strPtr("4s")
	hCancel, _, trCancel := buildResilientGateway(
		t,
		poolCfg,
		5*time.Second,
		nil,
		proxy.WithRetryRand(func(n int64) int64 { return n - 1 }),
	)
	defer trCancel.CloseIdleConnections()

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(40*time.Millisecond, cancel)
	defer cancel()
	req := httptest.NewRequest(http.MethodGet, "http://gateway.local/x", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	start := time.Now()
	hCancel.ServeHTTP(rec, req)
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("canceled backoff took %v, expected prompt abort", elapsed)
	}
	if totalHits.Load() != 1 {
		t.Fatalf("canceled backoff still ran extra attempts: hits=%d, want 1", totalHits.Load())
	}
}

func TestRetryDrainsBodyAndReusesConnection(t *testing.T) {
	payload := strings.Repeat("fail-payload-", 400) // ~5.2KB response body on failed attempt
	var hits0, hits1 atomic.Int64
	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits0.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(payload))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("srv0-recovered"))
	}))
	defer srv0.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("srv1-ok"))
	}))
	defer srv1.Close()

	poolCfg := config.PoolConfig{
		Name:           "api",
		Instances:      []config.InstanceConfig{{URL: srv0.URL}, {URL: srv1.URL}},
		HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(2),
			BackoffBase:        strPtr("1ms"),
			BackoffMax:         strPtr("2ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(100),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	h, _, tr := buildResilientGateway(t, poolCfg, 5*time.Second, nil)
	defer tr.CloseIdleConnections()
	gw := httptest.NewServer(h)
	defer gw.Close()

	// Request 1 hits srv0 (503 + 5KB body), drains it, retries on srv1 -> 200.
	r1, err := gw.Client().Get(gw.URL + "/a")
	if err != nil {
		t.Fatalf("req1 err: %v", err)
	}
	r1.Body.Close()

	// Request 2 consumes srv1 on RR.
	r2, err := gw.Client().Get(gw.URL + "/b")
	if err != nil {
		t.Fatalf("req2 err: %v", err)
	}
	r2.Body.Close()

	// Request 3 hits srv0 again; verify via ClientTrace on gateway's outbound request context
	// that the TCP connection to srv0 was reused (only possible because the 5KB 503 body was drained).
	var reused atomic.Bool
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				reused.Store(true)
			}
		},
	}
	req3 := httptest.NewRequest(http.MethodGet, "http://gw.local/c", nil)
	req3 = req3.WithContext(httptrace.WithClientTrace(req3.Context(), trace))
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("req3 status = %d, want 200", rec3.Code)
	}
	if !reused.Load() {
		t.Fatalf("expected outbound connection to srv0 to be reused after draining 503 body")
	}
}

func TestRetrySkipsWhenNoAlternateInstance(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("single-503"))
	}))
	defer srv.Close()

	poolCfg := config.PoolConfig{
		Name:           "api",
		Instances:      []config.InstanceConfig{{URL: srv.URL}},
		HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(3),
			BackoffBase:        strPtr("1ms"),
			BackoffMax:         strPtr("2ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(100),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	h, _, tr := buildResilientGateway(t, poolCfg, 5*time.Second, nil)
	defer tr.CloseIdleConnections()
	gw := httptest.NewServer(h)
	defer gw.Close()

	resp, err := gw.Client().Get(gw.URL + "/only")
	if err != nil {
		t.Fatalf("GET error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1 (no alternate instance)", hits.Load())
	}
	if resp.StatusCode != http.StatusServiceUnavailable || string(body) != "single-503" {
		t.Fatalf("got %d %q, want 503 single-503", resp.StatusCode, string(body))
	}
}

type failingBodyReader struct {
	sent bool
}

func (f *failingBodyReader) Read(p []byte) (int, error) {
	if !f.sent {
		f.sent = true
		copy(p, "partial-")
		return len("partial-"), nil
	}
	return 0, errors.New("stream reset mid-body")
}
func (f *failingBodyReader) Close() error { return nil }

type streamErrorTransport struct {
	calls atomic.Int64
}

func (s *streamErrorTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	s.calls.Add(1)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       &failingBodyReader{},
		Request:    r,
	}, nil
}

func TestRetryNoRetryAfterHeadersCommitted(t *testing.T) {
	poolCfg := config.PoolConfig{
		Name:           "api",
		Instances:      []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}, {URL: "http://127.0.0.1:9002"}},
		HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(2),
			BackoffBase:        strPtr("1ms"),
			BackoffMax:         strPtr("2ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(100),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	st := &streamErrorTransport{}
	h, _, _ := buildResilientGateway(t, poolCfg, 5*time.Second, st)

	req := httptest.NewRequest(http.MethodGet, "http://gw.local/stream", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if st.calls.Load() != 1 {
		t.Fatalf("RoundTrip calls = %d, want 1 (must not retry after response headers committed)", st.calls.Load())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
}

func TestRetryStormPreventionBudget(t *testing.T) {
	runStorm := func(budgetRatio float64, budgetMin int) int64 {
		var attempts atomic.Int64
		failHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		s0 := httptest.NewServer(failHandler)
		s1 := httptest.NewServer(failHandler)
		s2 := httptest.NewServer(failHandler)
		defer s0.Close()
		defer s1.Close()
		defer s2.Close()

		poolCfg := config.PoolConfig{
			Name:           "api",
			Instances:      []config.InstanceConfig{{URL: s0.URL}, {URL: s1.URL}, {URL: s2.URL}},
			HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
			CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
			Retry: &config.RetryConfig{
				Enabled:            boolPtr(true),
				MaxAttempts:        intPtr(2),
				BackoffBase:        strPtr("1ms"),
				BackoffMax:         strPtr("2ms"),
				BudgetRatio:        floatPtr(budgetRatio),
				BudgetMinPerSecond: intPtr(budgetMin),
				Methods:            []string{"GET"},
				Statuses:           []int{503},
			},
		}

		fixedTime := time.Unix(1700000000, 0)
		h, _, tr := buildResilientGateway(
			t,
			poolCfg,
			5*time.Second,
			nil,
			proxy.WithRetryClock(func() time.Time { return fixedTime }),
			proxy.WithRetrySleep(func(context.Context, time.Duration) error { return nil }),
		)
		defer tr.CloseIdleConnections()

		const N = 1000
		for i := 0; i < N; i++ {
			req := httptest.NewRequest(http.MethodGet, "http://gw.local/storm", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
		}
		return attempts.Load()
	}

	guarded := runStorm(0.1, 1)
	if guarded > 1110 {
		t.Fatalf("budget-guarded total attempts = %d, want <= 1110 (1000 + 10%% + 10 floor)", guarded)
	}
	unboundedControl := runStorm(1.0, 1000)
	if unboundedControl <= 1800 {
		t.Fatalf("high-budget control total attempts = %d, expected ~2000", unboundedControl)
	}
	t.Logf("storm attempts: guarded(ratio=0.1,min=1)=%d vs high-budget control=%d", guarded, unboundedControl)
}

func TestBreakerAndRetryE2E(t *testing.T) {
	var fail0, fail1 atomic.Bool
	var hits0, hits1 atomic.Int64
	fail0.Store(true)

	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits0.Add(1)
		if fail0.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv0.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits1.Add(1)
		if fail1.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv1.Close()

	poolCfg := config.PoolConfig{
		Name:        "api",
		Instances:   []config.InstanceConfig{{URL: srv0.URL}, {URL: srv1.URL}},
		HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
		CircuitBreaker: &config.CircuitBreakerConfig{
			Enabled:             boolPtr(true),
			Window:              strPtr("10s"),
			MinRequests:         intPtr(6),
			FailureRatio:        floatPtr(0.5),
			OpenTimeout:         strPtr("120ms"),
			MaxOpenTimeout:      strPtr("500ms"),
			HalfOpenMaxRequests: intPtr(1),
			HalfOpenSuccesses:   intPtr(2),
			FailureStatuses:     []int{502, 503, 504},
		},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(2),
			BackoffBase:        strPtr("1ms"),
			BackoffMax:         strPtr("2ms"),
			BudgetRatio:        floatPtr(1.0),
			BudgetMinPerSecond: intPtr(1000),
			Methods:            []string{"GET"},
			Statuses:           []int{503},
		},
	}

	h, snap, tr := buildResilientGateway(
		t,
		poolCfg,
		2*time.Second,
		nil,
		proxy.WithRetrySleep(func(context.Context, time.Duration) error { return nil }),
	)
	defer tr.CloseIdleConnections()

	pool := snap.Pools["api"]
	br0 := pool.Instances[0].Breaker
	br1 := pool.Instances[1].Breaker

	// Phase A: srv0 returns 503, srv1 returns 200 -> retry masks every failure while srv0 trips.
	for i := 0; i < 16; i++ {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/e2e", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Phase A req %d got %d, want 200 via retry", i, rec.Code)
		}
	}
	if br0.State() != breaker.StateOpen {
		t.Fatalf("Phase A: br0 state = %s, want open", br0.State())
	}
	if br1.State() != breaker.StateClosed {
		t.Fatalf("Phase A: br1 state = %s, want closed", br1.State())
	}

	// While srv0 is Open, zero requests reach srv0 (until open_timeout elapses).
	hits0AfterTrip := hits0.Load()
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/e2e", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Phase A-open req %d got %d, want 200", i, rec.Code)
		}
	}
	if hits0.Load() != hits0AfterTrip {
		t.Fatalf("srv0 received %d extra requests while Open, want 0", hits0.Load()-hits0AfterTrip)
	}

	// Phase B: srv0 recovers, wait > open_timeout, send requests -> probes HalfOpen -> Closed.
	fail0.Store(false)
	time.Sleep(150 * time.Millisecond)
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/e2e", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Phase B req %d got %d, want 200", i, rec.Code)
		}
	}
	if br0.State() != breaker.StateClosed {
		t.Fatalf("Phase B: br0 state = %s, want closed after recovery", br0.State())
	}

	// Phase C: 300 parallel requests with dynamic failures under -race -> verify recovery without leaked permits.
	fail0.Store(true)
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if id == 0 && j == 15 {
					fail0.Store(false)
				}
				req := httptest.NewRequest(http.MethodGet, "http://gw.local/conc", nil)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
			}
		}(g)
	}
	wg.Wait()

	// Ensure srv0 is healthy, wait out open_timeout if tripped, and verify it closes cleanly (no leaked permits).
	fail0.Store(false)
	time.Sleep(550 * time.Millisecond)
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/heal", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Phase C heal req %d got %d, want 200", i, rec.Code)
		}
	}
	if br0.State() != breaker.StateClosed || br1.State() != breaker.StateClosed {
		t.Fatalf("after recovery: br0=%s br1=%s, want both closed (zero leaked permits)", br0.State(), br1.State())
	}

	// Phase D: Both instances fail until they exceed the rolling window failure ratio and trip open.
	fail0.Store(true)
	fail1.Store(true)
	for i := 0; i < 400 && (br0.State() != breaker.StateOpen || br1.State() != breaker.StateOpen); i++ {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/allfail", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
	}
	if br0.State() != breaker.StateOpen || br1.State() != breaker.StateOpen {
		t.Fatalf("Phase D: br0=%s br1=%s, want both open", br0.State(), br1.State())
	}

	start := time.Now()
	reqOpen := httptest.NewRequest(http.MethodGet, "http://gw.local/fastfail", nil)
	recOpen := httptest.NewRecorder()
	h.ServeHTTP(recOpen, reqOpen)
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("fast-fail circuit_open took %v", time.Since(start))
	}
	if recOpen.Code != http.StatusServiceUnavailable {
		t.Fatalf("circuit_open status = %d, want 503", recOpen.Code)
	}
	if ra := recOpen.Header().Get("Retry-After"); ra == "" {
		t.Fatalf("expected non-empty Retry-After header on circuit_open 503")
	}
	var errBody map[string]string
	if err := json.Unmarshal(recOpen.Body.Bytes(), &errBody); err != nil || errBody["error"] != "circuit_open" {
		t.Fatalf("circuit_open body = %q, want {\"error\":\"circuit_open\"}", recOpen.Body.String())
	}
}
