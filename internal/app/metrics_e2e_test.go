package app_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func gatherMetricFamilies(t *testing.T, reg *metrics.Registry) map[string]*dto.MetricFamily {
	t.Helper()
	fams, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(fams))
	for _, mf := range fams {
		out[mf.GetName()] = mf
	}
	return out
}

func sumCounter(mf *dto.MetricFamily) float64 {
	if mf == nil {
		return 0
	}
	var sum float64
	for _, m := range mf.GetMetric() {
		if m.Counter != nil {
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

func sumHistogramCount(mf *dto.MetricFamily) uint64 {
	if mf == nil {
		return 0
	}
	var sum uint64
	for _, m := range mf.GetMetric() {
		if m.Histogram != nil {
			sum += m.GetHistogram().GetSampleCount()
		}
	}
	return sum
}

func findOutcomeCount(mf *dto.MetricFamily, route, outcome string) float64 {
	if mf == nil {
		return 0
	}
	for _, m := range mf.GetMetric() {
		var r, o string
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "route" {
				r = lp.GetValue()
			}
			if lp.GetName() == "outcome" {
				o = lp.GetValue()
			}
		}
		if r == route && o == outcome {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func TestOutcomeCoverageEndToEndAndGroundTruth(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	boolPtr := func(b bool) *bool { return &b }
	floatPtr := func(f float64) *float64 { return &f }

	releaseHold := make(chan struct{})
	defer close(releaseHold)
	holdEntered := make(chan struct{}, 4)

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/ok/404"):
			w.WriteHeader(http.StatusNotFound)
		case strings.HasPrefix(r.URL.Path, "/ok/500"):
			w.WriteHeader(http.StatusInternalServerError)
		case strings.HasPrefix(r.URL.Path, "/slow-hdr") || strings.HasPrefix(r.URL.Path, "/slow-tot"):
			select {
			case <-time.After(400 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		case strings.HasPrefix(r.URL.Path, "/qhold"):
			holdEntered <- struct{}{}
			select {
			case <-time.After(200 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		case strings.HasPrefix(r.URL.Path, "/hold"):
			holdEntered <- struct{}{}
			select {
			case <-releaseHold:
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}
	}))
	defer backend.Close()

	// Dead backend for 502 and tripping circuit breaker.
	deadLn, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := "http://" + deadLn.Addr().String()
	_ = deadLn.Close()

	// Unhealthy backend for no_healthy_upstream.
	unhealthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unhealthySrv.Close()

	buildHarness := func(t *testing.T, globalCap, globalQueue int, queueTO time.Duration, panicTrigger string) (http.Handler, *metrics.Registry, func()) {
		t.Helper()
		reg := metrics.New(metrics.Options{Version: "e2e"})
		globalLim, _ := overload.New(overload.Config{
			MaxConcurrent: globalCap,
			QueueSize:     globalQueue,
			QueueTimeout:  queueTO,
		})
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		tr := proxy.NewTransport(config.ProxyConfig{
			DialTimeout:           200 * time.Millisecond,
			TLSHandshakeTimeout:   time.Second,
			ResponseHeaderTimeout: 5 * time.Second,
			IdleConnTimeout:       10 * time.Second,
			MaxIdleConns:          32,
			MaxIdleConnsPerHost:   16,
		})
		rp, err := proxy.New(
			5*time.Second,
			tr,
			logger,
			proxy.WithDefaultHeaderTimeout(5*time.Second),
			proxy.WithUpstreamObserver(reg),
		)
		if err != nil {
			t.Fatalf("proxy.New error: %v", err)
		}

		// Policy: limit=1, burst=1, per=1m so 2nd request gets 429; key hash is for "valid-key".
		routesCfg := config.RoutesConfig{
			Pools: []config.PoolConfig{
				{
					Name:        "okpool",
					Instances:   []config.InstanceConfig{{URL: backend.URL}},
					HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
				},
				{
					Name:          "hdrtimeoutpool",
					Instances:     []config.InstanceConfig{{URL: backend.URL}},
					HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
					HeaderTimeout: strPtr("40ms"),
				},
				{
					Name:        "deadpool",
					Instances:   []config.InstanceConfig{{URL: deadAddr}},
					HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
					CircuitBreaker: &config.CircuitBreakerConfig{
						Enabled:      boolPtr(true),
						MinRequests:  intPtr(2),
						FailureRatio: floatPtr(0.5),
						OpenTimeout:  strPtr("10s"),
					},
				},
				{
					Name:        "downpool",
					Instances:   []config.InstanceConfig{{URL: unhealthySrv.URL}},
					HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
				},
				{
					Name:          "smallpool",
					Instances:     []config.InstanceConfig{{URL: backend.URL}},
					HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
					MaxConcurrent: intPtr(1),
				},
				{
					Name:          "qpool",
					Instances:     []config.InstanceConfig{{URL: backend.URL}},
					HealthCheck:   &config.HealthCheckConfig{Enabled: boolPtr(false)},
					MaxConcurrent: intPtr(1),
					QueueSize:     intPtr(1),
					QueueTimeout:  strPtr("30ms"),
				},
			},
			Policies: []config.PolicyConfig{
				{ID: "tight", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 1},
			},
			Routes: []config.RouteConfig{
				{ID: "r-ok", PathPrefix: "/ok", Pool: "okpool"},
				{ID: "r-rl", PathPrefix: "/rl", Pool: "okpool", Policy: "tight"},
				{ID: "r-hdr", PathPrefix: "/slow-hdr", Pool: "hdrtimeoutpool", Timeout: strPtr("500ms")},
				{ID: "r-tot", PathPrefix: "/slow-tot", Pool: "okpool", Timeout: strPtr("40ms")},
				{ID: "r-dead", PathPrefix: "/dead", Pool: "deadpool"},
				{ID: "r-down", PathPrefix: "/down", Pool: "downpool"},
				{ID: "r-small", PathPrefix: "/hold", Pool: "smallpool"},
				{ID: "r-q", PathPrefix: "/qhold", Pool: "qpool"},
			},
		}

		snap, err := router.BuildSnapshotWithLimits(routesCfg, nil, logger, policy.BuildOptions{
			Backend: config.LimiterBackendLocal, MaxKeys: 100,
		}, config.RouteValidationLimits{})
		if err != nil {
			t.Fatalf("BuildSnapshotWithLimits error: %v", err)
		}
		// Mark downpool instance unhealthy explicitly.
		snap.Pools["downpool"].Instances[0].SetHealthy(false)

		inner := middleware.RateLimitWithObserver(func(ctx context.Context) (middleware.RoutePolicyContext, bool) {
			m, ok := router.FromContext(ctx)
			if !ok {
				return middleware.RoutePolicyContext{}, false
			}
			return middleware.RoutePolicyContext{RouteID: m.RouteID, DefaultPolicy: m.DefaultPolicy, Registry: m.Registry}, true
		}, nil, reg, nil, logger)(
			middleware.PoolBulkhead(func(ctx context.Context) (*overload.Limiter, string, bool) {
				m, ok := router.FromContext(ctx)
				if !ok || m.Pool == nil {
					return nil, "", false
				}
				return m.Pool.Bulkhead, m.Pool.Name, true
			}, logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if panicTrigger != "" && r.URL.Path == panicTrigger {
					panic("boom")
				}
				rp.ServeHTTP(w, r)
			})),
		)

		rtr := router.New(snap, inner)
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
		mux.Handle("/", middleware.Metrics(reg)(
			middleware.BodyLimit(64, logger)(
				middleware.GlobalShed(globalLim, logger)(rtr),
			),
		))
		h := middleware.RecoverWithHook(logger, reg.IncPanic)(middleware.RequestID()(middleware.AccessLog(logger)(mux)))
		return h, reg, func() {
			snap.CloseAllLimiters()
			tr.CloseIdleConnections()
		}
	}

	h, reg, cleanup := buildHarness(t, 100, 0, 0, "/ok/panic")
	defer cleanup()

	doReq := func(method, target, apiKey, body string, ctx context.Context) int {
		var bodyR io.Reader
		if body != "" {
			bodyR = strings.NewReader(body)
		}
		req := httptest.NewRequest(method, "http://gw.local"+target, bodyR)
		if ctx != nil {
			req = req.WithContext(ctx)
		}
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	// 1. /healthz must NOT be counted at all.
	if st := doReq("GET", "/healthz", "", "", nil); st != 200 {
		t.Fatalf("/healthz=%d", st)
	}
	if sumCounter(gatherMetricFamilies(t, reg)["gateway_http_requests_total"]) != 0 {
		t.Fatal("/healthz incremented gateway_http_requests_total")
	}

	// Enumerate outcomes:
	expected := 0
	assertCase := func(route, wantOutcome string, fn func() int, wantStatus int) {
		t.Helper()
		mfBefore := gatherMetricFamilies(t, reg)
		before := findOutcomeCount(mfBefore["gateway_request_outcomes_total"], route, wantOutcome)
		gotStatus := fn()
		expected++
		if gotStatus != wantStatus {
			t.Fatalf("case (%s, %s): status=%d, want %d", route, wantOutcome, gotStatus, wantStatus)
		}
		mfAfter := gatherMetricFamilies(t, reg)
		after := findOutcomeCount(mfAfter["gateway_request_outcomes_total"], route, wantOutcome)
		if after != before+1 {
			t.Fatalf("case (%s, %s): outcome count delta=%v, want 1", route, wantOutcome, after-before)
		}
		if unknown := findOutcomeCount(mfAfter["gateway_request_outcomes_total"], route, string(reqinfo.OutcomeUnknown)); unknown != 0 {
			t.Fatalf("case (%s, %s): produced unexpected 'unknown' outcome", route, wantOutcome)
		}
	}

	assertCase("unmatched", "no_route", func() int { return doReq("GET", "/nope", "", "", nil) }, 404)
	assertCase("r-ok", "unauthorized", func() int { return doReq("GET", "/ok", "invalid-key", "", nil) }, 401)
	assertCase("r-rl", "proxied", func() int { return doReq("GET", "/rl", "", "", nil) }, 200)
	assertCase("r-rl", "rate_limited", func() int { return doReq("GET", "/rl", "", "", nil) }, 429)
	assertCase("r-ok", "proxied", func() int { return doReq("GET", "/ok", "", "", nil) }, 200)
	assertCase("r-ok", "proxied", func() int { return doReq("GET", "/ok/404", "", "", nil) }, 404)
	assertCase("r-ok", "proxied", func() int { return doReq("GET", "/ok/500", "", "", nil) }, 500)
	assertCase("r-hdr", "upstream_timeout", func() int { return doReq("GET", "/slow-hdr", "", "", nil) }, 504)
	assertCase("r-tot", "deadline_exceeded", func() int { return doReq("GET", "/slow-tot", "", "", nil) }, 504)
	assertCase("r-down", "no_healthy_upstream", func() int { return doReq("GET", "/down", "", "", nil) }, 503)
	assertCase("r-dead", "upstream_error", func() int { return doReq("GET", "/dead", "", "", nil) }, 502)
	assertCase("r-dead", "upstream_error", func() int { return doReq("GET", "/dead", "", "", nil) }, 502) // trips circuit (MinRequests=2)
	assertCase("r-dead", "circuit_open", func() int { return doReq("GET", "/dead", "", "", nil) }, 503)
	assertCase("unmatched", "request_too_large", func() int { return doReq("POST", "/ok", "", strings.Repeat("x", 100), nil) }, 413)
	assertCase("r-ok", "panic", func() int { return doReq("GET", "/ok/panic", "", "", nil) }, 500)

	// Cancel mid-request while waiting on /hold -> client_canceled.
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	go func() {
		<-holdEntered
		cancelFn()
	}()
	assertCase("r-small", "client_canceled", func() int {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/hold", nil).WithContext(cancelCtx)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return 0
	}, 0)

	// Pool bulkhead saturation -> shed_pool_overloaded.
	var (
		_ = strings.Contains
	)
	qDone := make(chan struct{})
	go func() {
		_ = doReq("GET", "/qhold", "", "", nil)
		close(qDone)
	}()
	<-holdEntered
	// While 1 slot is occupied on qpool (cap=1, queue=1, queue_timeout=30ms):
	// First waiter enters queue and times out after 30ms -> shed_queue_timeout!
	assertCase("r-q", "shed_queue_timeout", func() int { return doReq("GET", "/qhold", "", "", nil) }, 503)
	<-qDone

	// Check ground-truth totals (exact match between requests_total, duration _count, outcomes_total, in_flight=0).
	fams := gatherMetricFamilies(t, reg)
	gotReqs := sumCounter(fams["gateway_http_requests_total"])
	if int(gotReqs) != expected+1 { // +1 for the goroutine /qhold helper request above
		t.Fatalf("requests_total = %v, want %d", gotReqs, expected+1)
	}
	if gotReqs != float64(sumHistogramCount(fams["gateway_http_request_duration_seconds"])) {
		t.Fatalf("requests_total (%v) != duration _count (%d)",
			gotReqs, sumHistogramCount(fams["gateway_http_request_duration_seconds"]))
	}
	if gotReqs != sumCounter(fams["gateway_request_outcomes_total"]) {
		t.Fatalf("requests_total (%v) != outcomes_total (%v)",
			gotReqs, sumCounter(fams["gateway_request_outcomes_total"]))
	}
	if inF := fams["gateway_http_in_flight_requests"].GetMetric()[0].GetGauge().GetValue(); inF != 0 {
		t.Fatalf("in_flight_requests = %v, want 0", inF)
	}
	if sumCounter(fams["gateway_panics_total"]) != 1 {
		t.Fatalf("panics_total = %v, want 1", sumCounter(fams["gateway_panics_total"]))
	}

	// Verify global shed_overloaded (cap=1), shed_pool_overloaded, and limiter_unavailable explicitly.
	hGlobal, regGlobal, cleanGlobal := buildHarness(t, 1, 0, 0, "")
	defer cleanGlobal()
	gDone := make(chan struct{})
	go func() {
		rec := httptest.NewRecorder()
		hGlobal.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/qhold", nil))
		close(gDone)
	}()
	<-holdEntered
	recShed := httptest.NewRecorder()
	hGlobal.ServeHTTP(recShed, httptest.NewRequest(http.MethodGet, "http://gw.local/ok", nil))
	<-gDone
	if recShed.Code != 503 {
		t.Fatalf("global shed status = %d, want 503", recShed.Code)
	}
	if c := findOutcomeCount(gatherMetricFamilies(t, regGlobal)["gateway_request_outcomes_total"], "unmatched", "shed_overloaded"); c != 1 {
		t.Fatalf("shed_overloaded count = %v, want 1", c)
	}

	// Pool shed_pool_overloaded on smallpool (cap=1, queue=0) hitting slow backend:
	hPool, regPool, cleanPool := buildHarness(t, 10, 0, 0, "")
	defer cleanPool()
	pDone := make(chan struct{})
	go func() {
		rec := httptest.NewRecorder()
		hPool.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://gw.local/hold", nil))
		close(pDone)
	}()
	<-holdEntered
	recPool := httptest.NewRecorder()
	hPool.ServeHTTP(recPool, httptest.NewRequest(http.MethodGet, "http://gw.local/hold", nil))
	if recPool.Code != 503 {
		t.Fatalf("pool shed status = %d, want 503", recPool.Code)
	}
	if c := findOutcomeCount(gatherMetricFamilies(t, regPool)["gateway_request_outcomes_total"], "r-small", "shed_pool_overloaded"); c != 1 {
		t.Fatalf("shed_pool_overloaded count = %v, want 1", c)
	}
	// Note: releaseHold closes on defer; close explicit or wait after!
	_ = pDone

	// Limiter unavailable via fail_closed Redis guard pointing at closed TCP port:
	closedLn, _ := net.Listen("tcp", "127.0.0.1:0")
	closedAddr := closedLn.Addr().String()
	_ = closedLn.Close()
	rlPath := filepath.Join(t.TempDir(), "rl_routes.json")
	_ = os.WriteFile(rlPath, []byte(fmt.Sprintf(`{
		"pools":[{"name":"p","instances":[{"url":%q}],"health_check":{"enabled":false}}],
		"policies":[{"id":"failp","algorithm":"token_bucket","limit":10,"per":"1s","burst":10,"failure_mode":"fail_closed"}],
		"routes":[{"id":"r-failp","path_prefix":"/fp","pool":"p","policy":"failp"}]
	}`, backend.URL)), 0o600)
	rlCfg := baseAppConfig(rlPath)
	rlCfg.LimiterBackend = config.LimiterBackendRedis
	rlCfg.AdminAddr = "127.0.0.1:0"
	rlCfg.Redis = config.RedisConfig{
		Addr: closedAddr, KeyPrefix: "e2erl", PoolSize: 2,
		DialTimeout: 30 * time.Millisecond, ReadTimeout: 30 * time.Millisecond,
		WriteTimeout: 30 * time.Millisecond, PoolTimeout: 30 * time.Millisecond, OpTimeout: 30 * time.Millisecond,
	}
	rlApp, err := app.New(rlCfg, nil)
	if err != nil {
		t.Fatalf("rlApp app.New error: %v", err)
	}
	defer rlApp.Close()
	rlHandler := middleware.Metrics(rlApp.MetricsRegistry())(rlApp.Router())
	recRL := httptest.NewRecorder()
	rlHandler.ServeHTTP(recRL, httptest.NewRequest(http.MethodGet, "http://gw.local/fp", nil))
	if recRL.Code != 503 {
		t.Fatalf("fail_closed redis status = %d, want 503", recRL.Code)
	}
	if c := findOutcomeCount(gatherMetricFamilies(t, rlApp.MetricsRegistry())["gateway_request_outcomes_total"], "r-failp", "limiter_unavailable"); c != 1 {
		t.Fatalf("limiter_unavailable count = %v, want 1", c)
	}
}

func osWriteFileHelper(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o600)
}

func TestCardinalityBound10kRandomRequestsAndForbiddenLabels(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	boolPtr := func(b bool) *bool { return &b }
	routesPath := filepath.Join(t.TempDir(), "routes.json")
	routesJSON := fmt.Sprintf(`{
		"pools": [{"name":"p","instances":[{"url":%q}],"health_check":{"enabled":false}}],
		"routes": [{"id":"r-users","path_prefix":"/users","pool":"p"}]
	}`, backend.URL)
	if err := osWriteFileHelper(routesPath, routesJSON); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		RoutesFile:     routesPath,
		AdminAddr:      "127.0.0.1:0",
		LimiterBackend: config.LimiterBackendLocal,
		LimiterMaxKeys: 100_000,
		Server: config.ServerConfig{
			ListenAddr:        "127.0.0.1:0",
			ShutdownTimeout:   2 * time.Second,
			ReadHeaderTimeout: time.Second,
			ReadTimeout:       2 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       10 * time.Second,
			RequestTimeout:    2 * time.Second,
			MaxHeaderBytes:    65536,
		},
		Proxy: config.ProxyConfig{
			DialTimeout: time.Second, TLSHandshakeTimeout: time.Second,
			ResponseHeaderTimeout: 2 * time.Second, IdleConnTimeout: 10 * time.Second,
			MaxIdleConns: 32, MaxIdleConnsPerHost: 16,
		},
		Log: config.LogConfig{Level: "error", Format: "json"},
	}
	_ = boolPtr

	application, err := app.New(cfg, nil)
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	defer application.Close()

	// Build exact handler stack matching app via server Handler? Better yet, run application on real ports
	// and hit public port directly so we also prove public /metrics is NOT Prometheus and admin IS!
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- application.Run(ctx) }()

	// Poll until AdminBoundAddr() is set.
	var adminAddr string
	for i := 0; i < 60; i++ {
		if a := application.AdminBoundAddr(); a != "" {
			adminAddr = a
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if adminAddr == "" {
		t.Fatal("admin server did not start")
	}

	// Exercise 10,000 randomized requests through the real Metrics -> Router stack and verify bounded cardinality.
	reg := application.MetricsRegistry()
	rng := rand.New(rand.NewSource(42))
	methods := []string{"GET", "POST", "CUSTOMVERB", "PURGE"}
	recReg := metrics.New(metrics.Options{})
	rtr := application.Router()
	h := middleware.RecoverWithHook(nil, recReg.IncPanic)(
		middleware.RequestID()(
			middleware.AccessLog(nil)(
				middleware.Metrics(recReg)(rtr),
			),
		),
	)
	for i := 0; i < 10_000; i++ {
		m := methods[rng.Intn(len(methods))]
		path := fmt.Sprintf("/users/item-%d?secret=key-%d", rng.Intn(10000), i)
		if i%3 == 0 {
			path = fmt.Sprintf("/random-%d?x=%d", i, rng.Int())
		}
		req := httptest.NewRequest(m, "http://gw.local"+path, nil)
		req.RemoteAddr = fmt.Sprintf("192.168.%d.%d:5000", i%250, (i/250)%250)
		req.Header.Set("User-Agent", fmt.Sprintf("random-ua-%d", i))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
	}

	fams := gatherMetricFamilies(t, recReg)
	reqMF := fams["gateway_http_requests_total"]
	if sumCounter(reqMF) != 10_000 {
		t.Fatalf("sum(requests_total) = %v, want 10000", sumCounter(reqMF))
	}
	if sumHistogramCount(fams["gateway_http_request_duration_seconds"]) != 10_000 {
		t.Fatalf("duration _count = %d, want 10000", sumHistogramCount(fams["gateway_http_request_duration_seconds"]))
	}
	// Bounded series count: <= 2 routes ("r-users", "unmatched") * 3 normalized methods ("GET","POST","OTHER") * 2 code_classes ("2xx","4xx") = at most 12!
	if gotSeries := len(reqMF.GetMetric()); gotSeries > 12 {
		t.Fatalf("cardinality leaked! got %d series after 10k requests, want <= 12", gotSeries)
	}
	for _, m := range reqMF.GetMetric() {
		for _, lp := range m.GetLabel() {
			val := lp.GetValue()
			if strings.Contains(val, "secret") || strings.Contains(val, "192.168") || strings.Contains(val, "ua-") || strings.Contains(val, "CUSTOMVERB") {
				t.Fatalf("client input leaked into metric label %s=%q", lp.GetName(), val)
			}
		}
	}

	// Admin port serves /metrics 200; GatherAndLint is clean.
	resp, err := http.Get("http://" + adminAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET admin /metrics failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(bodyBytes), "gateway_build_info") {
		t.Fatalf("admin /metrics unexpected: status=%d", resp.StatusCode)
	}
	if probs, err := testutil.GatherAndLint(reg.Gatherer()); err != nil || len(probs) > 0 {
		t.Fatalf("app GatherAndLint failed: err=%v probs=%v", err, probs)
	}

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("App.Run shutdown error: %v", err)
	}
	_ = bytes.Buffer{}
	_ = errors.New("")
}

func TestAdminAddrInUseStartupFailsAndDisabledNoop(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	_ = osWriteFileHelper(routesPath, fmt.Sprintf(`{"pools":[{"name":"p","instances":[{"url":%q}],"health_check":{"enabled":false}}],"routes":[{"id":"r","path_prefix":"/","pool":"p"}]}`, backend.URL))

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	cfg := baseAppConfig(routesPath)
	cfg.AdminAddr = occupied.Addr().String()
	cfg.Server.ListenAddr = "127.0.0.1:0"

	a, err := app.New(cfg, nil)
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	if err := a.Run(context.Background()); err == nil {
		t.Fatal("expected App.Run to fail with error when AdminAddr is already in use")
	}

	// Disabled admin leaves MetricsRegistry nil and gateway still serves normally.
	cfg.AdminAddr = ""
	aDisabled, err := app.New(cfg, nil)
	if err != nil {
		t.Fatalf("app.New disabled admin error: %v", err)
	}
	defer aDisabled.Close()
	if aDisabled.MetricsRegistry() != nil {
		t.Fatal("expected nil MetricsRegistry when AdminAddr is empty")
	}
}

func TestPublicMetricsIsRoutedNotExposed(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream-response"))
	}))
	defer backend.Close()

	pubLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pubAddr := pubLn.Addr().String()
	_ = pubLn.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	_ = osWriteFileHelper(routesPath, fmt.Sprintf(`{"pools":[{"name":"p","instances":[{"url":%q}],"health_check":{"enabled":false}}],"routes":[{"id":"r","path_prefix":"/api","pool":"p"}]}`, backend.URL))

	cfg := baseAppConfig(routesPath)
	cfg.Server.ListenAddr = pubAddr
	cfg.AdminAddr = "127.0.0.1:0"

	a, err := app.New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	// Wait until /healthz answers on public listener.
	for i := 0; i < 60; i++ {
		if resp, err := http.Get("http://" + pubAddr + "/healthz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	// GET http://pubAddr/metrics goes to router -> 404 no_route, NOT Prometheus exposition!
	pubResp, err := http.Get("http://" + pubAddr + "/metrics")
	if err != nil {
		t.Fatalf("GET public /metrics error: %v", err)
	}
	pubBody, _ := io.ReadAll(pubResp.Body)
	pubResp.Body.Close()
	if pubResp.StatusCode != http.StatusNotFound || strings.Contains(string(pubBody), "gateway_build_info") {
		t.Fatalf("public /metrics leaked metrics or wrong status: status=%d body=%s", pubResp.StatusCode, string(pubBody))
	}

	cancel()
	<-done
}

func TestAppReloadRemovesUpstreamSeriesFromAdminMetrics(t *testing.T) {
	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer b1.Close()
	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer b2.Close()

	routesPath := filepath.Join(t.TempDir(), "routes.json")
	_ = osWriteFileHelper(routesPath, fmt.Sprintf(`{"pools":[{"name":"p","instances":[{"url":%q},{"url":%q}],"health_check":{"enabled":false}}],"routes":[{"id":"r","path_prefix":"/","pool":"p"}]}`, b1.URL, b2.URL))

	cfg := baseAppConfig(routesPath)
	cfg.Server.ListenAddr = "127.0.0.1:0"
	cfg.AdminAddr = "127.0.0.1:0"

	a, err := app.New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()

	var adminAddr string
	for i := 0; i < 60; i++ {
		if addr := a.AdminBoundAddr(); addr != "" {
			adminAddr = addr
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if adminAddr == "" {
		t.Fatal("admin server did not start")
	}

	scrape := func() string {
		resp, err := http.Get("http://" + adminAddr + "/metrics")
		if err != nil {
			t.Fatalf("GET admin /metrics failed: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	before := scrape()
	if !strings.Contains(before, b1.URL) || !strings.Contains(before, b2.URL) {
		t.Fatalf("expected both %s and %s in initial /metrics", b1.URL, b2.URL)
	}

	// Reload removing b2.
	_ = osWriteFileHelper(routesPath, fmt.Sprintf(`{"pools":[{"name":"p","instances":[{"url":%q}],"health_check":{"enabled":false}}],"routes":[{"id":"r","path_prefix":"/","pool":"p"}]}`, b1.URL))
	if err := a.Reload(context.Background()); err != nil {
		t.Fatalf("Reload error: %v", err)
	}

	after := scrape()
	if !strings.Contains(after, b1.URL) {
		t.Fatalf("missing remaining upstream %s after reload", b1.URL)
	}
	if strings.Contains(after, b2.URL) {
		t.Fatalf("removed upstream %s still present in admin /metrics after reload", b2.URL)
	}
	if !strings.Contains(after, `gateway_config_reload_total{result="success"} 1`) {
		t.Fatalf("expected gateway_config_reload_total{result=\"success\"} 1 in /metrics")
	}

	cancel()
	<-done
}
