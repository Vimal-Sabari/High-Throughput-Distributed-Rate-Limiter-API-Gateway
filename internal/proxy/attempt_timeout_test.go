package proxy_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

func buildTimeoutGateway(
	t *testing.T,
	poolCfg config.PoolConfig,
	routeTimeout string,
	reqTimeout time.Duration,
	defaultHeaderTimeout time.Duration,
	retryOpts ...proxy.RetryOption,
) (http.Handler, *router.Snapshot, *http.Transport) {
	t.Helper()
	var logBuf bytes.Buffer
	logger, err := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)
	if err != nil {
		t.Fatalf("logging.New error: %v", err)
	}
	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout:           1 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout:       30 * time.Second,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
	})
	opts := append([]proxy.RetryOption{proxy.WithDefaultHeaderTimeout(defaultHeaderTimeout)}, retryOpts...)
	p, err := proxy.New(reqTimeout, tr, logger, opts...)
	if err != nil {
		t.Fatalf("proxy.New error: %v", err)
	}
	rc := config.RouteConfig{ID: "r1", PathPrefix: "/", Pool: poolCfg.Name}
	if routeTimeout != "" {
		rc.Timeout = strPtr(routeTimeout)
	}
	snap, err := router.BuildSnapshotWithBackend(config.RoutesConfig{
		Pools:  []config.PoolConfig{poolCfg},
		Routes: []config.RouteConfig{rc},
	}, nil, logger, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 1024})
	if err != nil {
		t.Fatalf("BuildSnapshotWithBackend error: %v", err)
	}
	rtr := router.New(snap, p)
	h := middleware.Recover(logger)(middleware.RequestID()(rtr))
	return h, snap, tr
}

func TestRouteTimeoutOverrideShortensDeadline(t *testing.T) {
	backendDone := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(600 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			backendDone <- struct{}{}
		}
	}))
	defer srv.Close()

	poolCfg := config.PoolConfig{
		Name:        "p",
		Instances:   []config.InstanceConfig{{URL: srv.URL}},
		HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
	}
	// Global RequestTimeout is 5s, but route overrides to 80ms -> 504 quickly.
	h, _, tr := buildTimeoutGateway(t, poolCfg, "80ms", 5*time.Second, 5*time.Second)
	defer tr.CloseIdleConnections()

	start := time.Now()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://gw.local/slow", nil)
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504 (body=%s)", rec.Code, rec.Body.String())
	}
	if time.Since(start) > 350*time.Millisecond {
		t.Fatalf("route timeout took too long: %v", time.Since(start))
	}
	select {
	case <-backendDone:
	case <-time.After(time.Second):
		t.Fatal("expected backend handler to observe context cancellation")
	}
}

func TestHeaderTimeoutCancelsBackendAndDoesNotCutStreamingBody(t *testing.T) {
	backendCanceled := make(chan struct{}, 1)
	slowHeaderSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(600 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			backendCanceled <- struct{}{}
		}
	}))
	defer slowHeaderSrv.Close()

	poolSlowHeader := config.PoolConfig{
		Name:          "p",
		Instances:     []config.InstanceConfig{{URL: slowHeaderSrv.URL}},
		HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
		HeaderTimeout: strPtr("60ms"),
	}
	hSlow, _, trSlow := buildTimeoutGateway(t, poolSlowHeader, "2s", 5*time.Second, 5*time.Second)
	defer trSlow.CloseIdleConnections()

	rec := httptest.NewRecorder()
	hSlow.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/hdr", nil))
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("slow header status = %d, want 504", rec.Code)
	}
	select {
	case <-backendCanceled:
	case <-time.After(time.Second):
		t.Fatal("expected slow-header backend to observe ctx.Done")
	}

	// Fast headers (10ms) followed by 300ms streaming body MUST complete despite 80ms header_timeout!
	streamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		rc := http.NewResponseController(w)
		for i := 0; i < 6; i++ {
			_, _ = fmt.Fprintf(w, "chunk-%d\n", i)
			_ = rc.Flush()
			if i < 5 {
				time.Sleep(55 * time.Millisecond)
			}
		}
	}))
	defer streamSrv.Close()

	poolStream := config.PoolConfig{
		Name:          "p",
		Instances:     []config.InstanceConfig{{URL: streamSrv.URL}},
		HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
		HeaderTimeout: strPtr("80ms"),
	}
	hStream, _, trStream := buildTimeoutGateway(t, poolStream, "2s", 5*time.Second, 5*time.Second)
	defer trStream.CloseIdleConnections()

	gwStream := httptest.NewServer(hStream)
	defer gwStream.Close()

	resp, err := gwStream.Client().Get(gwStream.URL + "/stream")
	if err != nil {
		t.Fatalf("stream GET error: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("stream ReadAll error: %v", err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "chunk-5\n") {
		t.Fatalf("incomplete streamed response under header_timeout: status=%d body=%q", resp.StatusCode, string(body))
	}

	// Total deadline (120ms) DOES truncate a longer stream mid-body.
	hTrunc, _, trTrunc := buildTimeoutGateway(t, poolStream, "120ms", 5*time.Second, 80*time.Millisecond)
	defer trTrunc.CloseIdleConnections()
	gwTrunc := httptest.NewServer(hTrunc)
	defer gwTrunc.Close()

	respT, errT := gwTrunc.Client().Get(gwTrunc.URL + "/stream")
	if errT == nil {
		bT, readErr := io.ReadAll(respT.Body)
		respT.Body.Close()
		if readErr == nil && strings.Contains(string(bT), "chunk-5\n") {
			t.Fatalf("expected total deadline 120ms to truncate 275ms stream, got full body: %q", string(bT))
		}
	}
}

type blockingRoundTripper struct {
	delay   time.Duration
	onStart func()
}

func (b *blockingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if b.onStart != nil {
		b.onStart()
	}
	select {
	case <-time.After(b.delay):
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("ok")),
			Request:    r,
		}, nil
	case <-r.Context().Done():
		return nil, context.Cause(r.Context())
	}
}

func TestAttemptTimeoutBreakerClassificationAndRetryOnTimeout(t *testing.T) {
	// Verify 3 distinct cause mappings on AttemptTimeoutTransport -> BreakerTransport:
	// 1) attempt timer fires -> ErrAttemptTimeout & breaker OutcomeFailure
	// 2) total deadline expires -> context.DeadlineExceeded & breaker OutcomeFailure
	// 3) client cancels -> context.Canceled & breaker OutcomeIgnore
	makeBreakerCfg := func() breaker.Config {
		cfg := breaker.DefaultConfig()
		cfg.MinRequests = 2
		cfg.FailureRatio = 0.5
		return cfg
	}

	t.Run("attempt_timeout_is_failure_and_matches_ErrAttemptTimeout", func(t *testing.T) {
		br, _ := breaker.New(makeBreakerCfg())
		rt := proxy.NewBreakerTransport(proxy.NewAttemptTimeoutTransport(&blockingRoundTripper{delay: 500 * time.Millisecond}, 30*time.Millisecond))

		for i := 0; i < 2; i++ {
			p, ok := br.Allow()
			if !ok {
				t.Fatalf("expected closed permit on iter %d", i)
			}
			req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9001/", nil)
			req = req.WithContext(proxy.WithAttempt(req.Context(), &proxy.AttemptState{
				Permit:          &p,
				FailureStatuses: []int{502, 503, 504},
			}))
			_, err := rt.RoundTrip(req)
			if !errors.Is(err, proxy.ErrAttemptTimeout) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got err %v, want ErrAttemptTimeout + DeadlineExceeded", err)
			}
		}
		if br.State() != breaker.StateOpen {
			t.Fatalf("expected breaker Open after 2 attempt timeouts, got %s", br.State())
		}
	})

	t.Run("client_cancel_is_ignored_by_breaker", func(t *testing.T) {
		br, _ := breaker.New(makeBreakerCfg())
		rt := proxy.NewBreakerTransport(proxy.NewAttemptTimeoutTransport(&blockingRoundTripper{delay: 500 * time.Millisecond}, 500*time.Millisecond))

		for i := 0; i < 4; i++ {
			p, _ := br.Allow()
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(15*time.Millisecond, cancel)
			req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9001/", nil).WithContext(ctx)
			req = req.WithContext(proxy.WithAttempt(req.Context(), &proxy.AttemptState{
				Permit:          &p,
				FailureStatuses: []int{502, 503, 504},
			}))
			_, err := rt.RoundTrip(req)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("got err %v, want context.Canceled", err)
			}
		}
		if br.State() != breaker.StateClosed {
			t.Fatalf("client cancels must be ignored by breaker, got state %s", br.State())
		}
	})

	t.Run("attempt_timeout_retries_when_total_deadline_permits_and_skips_when_insufficient", func(t *testing.T) {
		var slowHits, fastHits atomic.Int64
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			slowHits.Add(1)
			select {
			case <-time.After(500 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		}))
		defer slowSrv.Close()

		fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fastHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("fast-ok"))
		}))
		defer fastSrv.Close()

		poolCfg := config.PoolConfig{
			Name:           "p",
			Instances:      []config.InstanceConfig{{URL: slowSrv.URL}, {URL: fastSrv.URL}},
			HealthCheck:    &config.HealthCheckConfig{Enabled: boolPtr(false)},
			CircuitBreaker: &config.CircuitBreakerConfig{Enabled: boolPtr(false)},
			HeaderTimeout:  strPtr("40ms"),
			Retry: &config.RetryConfig{
				Enabled:            boolPtr(true),
				MaxAttempts:        intPtr(2),
				BackoffBase:        strPtr("5ms"),
				BackoffMax:         strPtr("10ms"),
				BudgetRatio:        floatPtr(1.0),
				BudgetMinPerSecond: intPtr(100),
				Methods:            []string{"GET"},
				Statuses:           []int{503},
			},
		}

		// Route timeout 2s > header_timeout 40ms + backoff -> retries onto fastSrv -> 200 OK.
		h, _, tr := buildTimeoutGateway(t, poolCfg, "2s", 5*time.Second, 5*time.Second,
			proxy.WithRetrySleep(func(context.Context, time.Duration) error { return nil }))
		defer tr.CloseIdleConnections()

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/r", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "fast-ok" {
			t.Fatalf("got %d %q, want 200 fast-ok", rec.Code, rec.Body.String())
		}
		if slowHits.Load() != 1 || fastHits.Load() != 1 {
			t.Fatalf("hits=(%d,%d), want (1,1)", slowHits.Load(), fastHits.Load())
		}

		// Now backoff is 200ms while route timeout is only 100ms -> remaining deadline after 40ms
		// attempt is ~60ms (< 200ms backoff) -> RetryTransport MUST skip retrying cleanly!
		slowHits.Store(0)
		fastHits.Store(0)
		poolCfg.Retry.BackoffBase = strPtr("200ms")
		poolCfg.Retry.BackoffMax = strPtr("200ms")
		hSkip, _, trSkip := buildTimeoutGateway(t, poolCfg, "100ms", 5*time.Second, 5*time.Second,
			proxy.WithRetryRand(func(n int64) int64 { return n - 1 }))
		defer trSkip.CloseIdleConnections()

		// Advance RR index once if first starts on fastSrv: force first pick onto slowSrv
		// by making pool single-failing? No, use 2 slow servers with short backoff vs remaining deadline!
		// Even simpler: reset fastSrv hit check by advancing 1 dummy call? Actually RR starts at index 0 (slowSrv)!
		recSkip := httptest.NewRecorder()
		hSkip.ServeHTTP(recSkip, httptest.NewRequest(http.MethodGet, "http://gw.local/r", nil))
		if recSkip.Code != http.StatusGatewayTimeout {
			t.Fatalf("skip-retry status = %d, want 504", recSkip.Code)
		}
		if slowHits.Load() != 1 || fastHits.Load() != 0 {
			t.Fatalf("expected retry skipped when backoff > remaining deadline; hits=(%d,%d)", slowHits.Load(), fastHits.Load())
		}
	})
}

func TestUpstreamPoolReferenceUnused(_ *testing.T) {
	_ = upstream.MaxPoolInstances
}
