package middleware_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

func decodeJSONLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid JSON log line %q: %v", line, err)
		}
		entries = append(entries, m)
	}
	return entries
}

func TestAccessLogSchemaAndOmissions(t *testing.T) {
	tests := []struct {
		name           string
		target         string
		populate       func(ctx *reqinfo.Info, w http.ResponseWriter)
		wantLevel      string
		wantPath       string
		wantTruncated  bool
		wantStatus     float64
		wantPresent    []string
		wantAbsent     []string
		wantExactField map[string]any
	}{
		{
			name:   "proxied api key request omits empty fields",
			target: "/api/../api/users?token=secret999",
			populate: func(info *reqinfo.Info, w http.ResponseWriter) {
				info.SetRoutePool("users-route", "users-pool")
				info.SetUpstream("http://10.0.0.1:9000")
				info.SetRateLimit("pro", "key", "acme-prod", "allowed", "redis")
				info.RecordAttemptStart(time.Now())
				info.AddUpstreamTime(12 * time.Millisecond)
				info.SetOutcome(reqinfo.OutcomeProxied)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			},
			wantLevel:  "INFO",
			wantPath:   "/api/users",
			wantStatus: 200,
			wantPresent: []string{
				"time", "level", "instance", "request_id", "method", "path",
				"status", "bytes", "duration_ms", "route", "pool", "upstream",
				"outcome", "policy", "client_type", "api_key_label",
				"ratelimit", "ratelimit_source", "attempts", "upstream_duration_ms",
				"remote_addr",
			},
			wantAbsent: []string{"path_truncated", "suppressed"},
			wantExactField: map[string]any{
				"msg":              "request",
				"instance":         "gw-test",
				"route":            "users-route",
				"pool":             "users-pool",
				"upstream":         "http://10.0.0.1:9000",
				"outcome":          "proxied",
				"policy":           "pro",
				"client_type":      "key",
				"api_key_label":    "acme-prod",
				"ratelimit":        "allowed",
				"ratelimit_source": "redis",
				"attempts":         float64(1),
			},
		},
		{
			name:   "proxied ip client omits api_key_label",
			target: "/public/items",
			populate: func(info *reqinfo.Info, w http.ResponseWriter) {
				info.SetRoutePool("public", "pub-pool")
				info.SetUpstream("http://10.0.0.2:9000")
				info.SetRateLimit("free", "ip", "should-not-emit", "allowed", "local")
				info.RecordAttemptStart(time.Now())
				info.AddUpstreamTime(5 * time.Millisecond)
				info.SetOutcome(reqinfo.OutcomeProxied)
				w.WriteHeader(http.StatusOK)
			},
			wantLevel:   "INFO",
			wantPath:    "/public/items",
			wantStatus:  200,
			wantPresent: []string{"client_type", "policy", "ratelimit"},
			wantAbsent:  []string{"api_key_label", "path_truncated", "suppressed"},
			wantExactField: map[string]any{
				"client_type": "ip",
				"outcome":     "proxied",
			},
		},
		{
			name:   "rate limited 429 uses INFO and omits upstream fields",
			target: "/api/users",
			populate: func(info *reqinfo.Info, w http.ResponseWriter) {
				info.SetRoutePool("users-route", "users-pool")
				info.SetRateLimit("free", "ip", "", "denied", "redis")
				info.SetOutcome(reqinfo.OutcomeRateLimited)
				w.WriteHeader(http.StatusTooManyRequests)
			},
			wantLevel:   "INFO",
			wantPath:    "/api/users",
			wantStatus:  429,
			wantPresent: []string{"route", "pool", "outcome", "policy", "ratelimit", "ratelimit_source"},
			wantAbsent:  []string{"upstream", "attempts", "upstream_duration_ms", "api_key_label"},
			wantExactField: map[string]any{
				"outcome":   "rate_limited",
				"ratelimit": "denied",
			},
		},
		{
			name:   "5xx response logs at WARN level",
			target: "/api/orders",
			populate: func(info *reqinfo.Info, w http.ResponseWriter) {
				info.SetRoutePool("orders", "orders-pool")
				info.SetOutcome(reqinfo.OutcomeCircuitOpen)
				w.WriteHeader(http.StatusServiceUnavailable)
			},
			wantLevel:   "WARN",
			wantPath:    "/api/orders",
			wantStatus:  503,
			wantPresent: []string{"route", "pool", "outcome"},
			wantAbsent:  []string{"upstream", "attempts", "upstream_duration_ms"},
			wantExactField: map[string]any{
				"outcome": "circuit_open",
			},
		},
		{
			name:   "healthz omits pipeline fields",
			target: "/healthz",
			populate: func(_ *reqinfo.Info, w http.ResponseWriter) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"status":"ok"}`))
			},
			wantLevel:  "INFO",
			wantPath:   "/healthz",
			wantStatus: 200,
			wantAbsent: []string{
				"route", "pool", "upstream", "outcome", "policy",
				"client_type", "api_key_label", "ratelimit", "ratelimit_source",
				"attempts", "upstream_duration_ms",
			},
		},
		{
			name:   "long path is truncated to 512 bytes with path_truncated=true",
			target: "/" + strings.Repeat("a", 600) + "?secret=leaked",
			populate: func(info *reqinfo.Info, w http.ResponseWriter) {
				info.SetOutcome(reqinfo.OutcomeNoRoute)
				w.WriteHeader(http.StatusNotFound)
			},
			wantLevel:     "INFO",
			wantPath:      "/" + strings.Repeat("a", 511),
			wantTruncated: true,
			wantStatus:    404,
			wantPresent:   []string{"path_truncated", "outcome"},
			wantAbsent:    []string{"route", "pool", "upstream"},
			wantExactField: map[string]any{
				"outcome":        "no_route",
				"path_truncated": true,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			base, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
			if err != nil {
				t.Fatalf("logging.New() error: %v", err)
			}
			logger := base.With(slog.String("instance", "gw-test"))

			h := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
				Config: config.LogConfig{AccessLogMode: config.AccessLogModeAll, AccessLogMaxPerSecond: 0},
			})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tc.populate(reqinfo.FromContext(r.Context()), w)
			})))

			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			req.RemoteAddr = "192.0.2.50:1234"
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			raw := buf.String()
			if strings.Contains(raw, "secret999") || strings.Contains(raw, "leaked") || strings.Contains(raw, "should-not-emit") {
				t.Fatalf("sensitive value leaked in access log: %s", raw)
			}

			entries := decodeJSONLines(t, raw)
			if len(entries) != 1 {
				t.Fatalf("expected 1 log line, got %d: %s", len(entries), raw)
			}
			entry := entries[0]

			if entry["level"] != tc.wantLevel {
				t.Errorf("level = %v, want %v", entry["level"], tc.wantLevel)
			}
			if entry["path"] != tc.wantPath {
				t.Errorf("path len=%d (%v), want len=%d", len(fmt.Sprint(entry["path"])), entry["path"], len(tc.wantPath))
			}
			if entry["status"] != tc.wantStatus {
				t.Errorf("status = %v, want %v", entry["status"], tc.wantStatus)
			}
			if _, ok := entry["duration_ms"].(float64); !ok {
				t.Errorf("duration_ms = %T (%v), want float64", entry["duration_ms"], entry["duration_ms"])
			}

			for _, k := range tc.wantPresent {
				v, ok := entry[k]
				if !ok || v == "" {
					t.Errorf("expected non-empty field %q, got %v (present=%v)", k, v, ok)
				}
			}
			for _, k := range tc.wantAbsent {
				if v, ok := entry[k]; ok {
					t.Errorf("expected omitted field %q, got %v", k, v)
				}
			}
			for k, wantV := range tc.wantExactField {
				if entry[k] != wantV {
					t.Errorf("field %q = %v (%T), want %v (%T)", k, entry[k], entry[k], wantV, wantV)
				}
			}
		})
	}
}

func TestAccessLogModesAndDeterministicSampling(t *testing.T) {
	t.Run("off mode suppresses all access logs", func(t *testing.T) {
		var buf bytes.Buffer
		logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
		h := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
			Config: config.LogConfig{AccessLogMode: config.AccessLogModeOff},
		})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})))

		for i := 0; i < 10; i++ {
			h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/err", nil))
		}
		if buf.Len() != 0 {
			t.Fatalf("expected zero logs in off mode, got: %s", buf.String())
		}
	})

	t.Run("errors_and_slow filters fast 2xx, keeps slow and >=400, samples by request_id", func(t *testing.T) {
		var buf bytes.Buffer
		logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)

		var tick atomic.Int64
		nowFn := func() time.Time {
			return time.Unix(1700000000, tick.Load())
		}

		// With sample rate 0: fast 200 dropped, slow 200 logged, 4xx logged.
		hNoSample := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
			Config: config.LogConfig{
				AccessLogMode:          config.AccessLogModeErrorsAndSlow,
				AccessLogSlowThreshold: 100 * time.Millisecond,
				AccessLogSampleRate:    0,
				AccessLogMaxPerSecond:  0,
			},
			Now: nowFn,
		})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/fast":
				tick.Add(int64(5 * time.Millisecond))
				w.WriteHeader(http.StatusOK)
			case "/slow":
				tick.Add(int64(150 * time.Millisecond))
				w.WriteHeader(http.StatusOK)
			case "/denied":
				tick.Add(int64(5 * time.Millisecond))
				reqinfo.FromContext(r.Context()).SetOutcome(reqinfo.OutcomeRateLimited)
				w.WriteHeader(http.StatusTooManyRequests)
			}
		})))

		hNoSample.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/fast", nil))
		hNoSample.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/slow", nil))
		hNoSample.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/denied", nil))

		entries := decodeJSONLines(t, buf.String())
		if len(entries) != 2 {
			t.Fatalf("expected 2 entries (slow + denied), got %d: %s", len(entries), buf.String())
		}
		if entries[0]["path"] != "/slow" || entries[1]["path"] != "/denied" {
			t.Fatalf("unexpected filtered paths: %v", entries)
		}

		// With sample rate 0.5 on 500 fast requests, approx half are logged.
		buf.Reset()
		hHalfSample := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
			Config: config.LogConfig{
				AccessLogMode:          config.AccessLogModeErrorsAndSlow,
				AccessLogSlowThreshold: 10 * time.Second,
				AccessLogSampleRate:    0.5,
			},
		})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})))
		for i := 0; i < 600; i++ {
			req := httptest.NewRequest(http.MethodGet, "/fast", nil)
			req.Header.Set(middleware.RequestIDHeader, fmt.Sprintf("sample-id-%05d", i))
			hHalfSample.ServeHTTP(httptest.NewRecorder(), req)
		}
		sampled := len(decodeJSONLines(t, buf.String()))
		if sampled < 250 || sampled > 350 {
			t.Fatalf("sample rate 0.5 logged %d/600 fast requests, want within [250, 350]", sampled)
		}
	})
}

func TestAccessLogVolumeCapAndMetric(t *testing.T) {
	var buf bytes.Buffer
	base, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
	logger := base.With(slog.String("instance", "gw-1"))
	reg := metrics.New(metrics.Options{})

	var curNs atomic.Int64
	curNs.Store(time.Unix(1700000000, 0).UnixNano())

	h := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
		Config: config.LogConfig{
			AccessLogMode:         config.AccessLogModeAll,
			AccessLogMaxPerSecond: 50,
		},
		Observer: reg,
		Now:      func() time.Time { return time.Unix(0, curNs.Load()) },
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/limited":
			reqinfo.FromContext(r.Context()).SetOutcome(reqinfo.OutcomeRateLimited)
			w.WriteHeader(http.StatusTooManyRequests)
		case "/badgw":
			reqinfo.FromContext(r.Context()).SetOutcome(reqinfo.OutcomeUpstreamError)
			w.WriteHeader(http.StatusBadGateway)
		}
	})))

	// Burst 1000 rate_limited responses within a single 1s window.
	for i := 0; i < 1000; i++ {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/limited", nil))
	}
	entries := decodeJSONLines(t, buf.String())
	if len(entries) != 50 {
		t.Fatalf("emitted %d rate_limited logs in 1s, want 50", len(entries))
	}

	// Verify metric recorded all 950 suppressed lines.
	fams, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather() error: %v", err)
	}
	var suppressedMetric float64
	for _, mf := range fams {
		if mf.GetName() != "gateway_access_log_suppressed_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "outcome" && lp.GetValue() == "rate_limited" {
					suppressedMetric = m.GetCounter().GetValue()
				}
			}
		}
	}
	if suppressedMetric != 950 {
		t.Fatalf("gateway_access_log_suppressed_total{outcome=rate_limited} = %v, want 950", suppressedMetric)
	}

	// Different outcome (upstream_error) in the SAME window is NOT suppressed.
	buf.Reset()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/badgw", nil))
	if entries := decodeJSONLines(t, buf.String()); len(entries) != 1 || entries[0]["outcome"] != "upstream_error" {
		t.Fatalf("expected independent upstream_error log, got %s", buf.String())
	}

	// Advance clock by 1.1s and send another rate_limited request: suppressed=950 appears.
	buf.Reset()
	curNs.Add(int64(1100 * time.Millisecond))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/limited", nil))
	after := decodeJSONLines(t, buf.String())
	if len(after) != 1 {
		t.Fatalf("expected 1 log after window advance, got %d", len(after))
	}
	if after[0]["suppressed"] != float64(950) {
		t.Fatalf("suppressed = %v, want 950", after[0]["suppressed"])
	}
}

func TestPanicAndContextCorrelationLogs(t *testing.T) {
	var buf bytes.Buffer
	base, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &buf)
	logger := base.With(slog.String("instance", "gw-corr"))

	h := middleware.Recover(logger)(middleware.RequestIDWithLogger(logger)(middleware.AccessLog(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Component log deep inside handler uses logging.FromContext cleanly.
		logging.FromContext(r.Context(), logger).ErrorContext(r.Context(), "component failure", slog.Any("error", errors.New("boom-err")))
		if r.URL.Path == "/panic" {
			panic("handler-exploded")
		}
		w.WriteHeader(http.StatusBadGateway)
	}))))

	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	req.Header.Set(middleware.RequestIDHeader, "corr-req-123")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}

	entries := decodeJSONLines(t, buf.String())
	if len(entries) < 3 {
		t.Fatalf("expected component + access + panic logs, got %d:\n%s", len(entries), buf.String())
	}
	for i, e := range entries {
		if e["instance"] != "gw-corr" {
			t.Errorf("line %d missing instance=gw-corr: %v", i, e)
		}
		if e["request_id"] != "corr-req-123" {
			t.Errorf("line %d missing request_id=corr-req-123: %v", i, e)
		}
	}
}

func BenchmarkAccessLogAll(b *testing.B) {
	benchmarkAccessLogMode(b, config.AccessLogModeAll)
}

func BenchmarkAccessLogErrorsAndSlowFastPath(b *testing.B) {
	benchmarkAccessLogMode(b, config.AccessLogModeErrorsAndSlow)
}

func BenchmarkAccessLogOff(b *testing.B) {
	benchmarkAccessLogMode(b, config.AccessLogModeOff)
}

func benchmarkAccessLogMode(b *testing.B, mode string) {
	logger, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, io.Discard)
	if err != nil {
		b.Fatal(err)
	}
	logger = logger.With(slog.String("instance", "bench-gw"))
	h := middleware.RequestIDWithLogger(logger)(middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
		Config: config.LogConfig{
			AccessLogMode:          mode,
			AccessLogSlowThreshold: 1 * time.Second,
			AccessLogMaxPerSecond:  50,
		},
	})(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info := reqinfo.FromContext(r.Context())
		info.SetRoutePool("users", "users-pool")
		info.SetUpstream("http://127.0.0.1:9001")
		info.SetRateLimit("pro", "key", "acme", "allowed", "local")
		info.RecordAttemptStart(time.Now())
		info.AddUpstreamTime(time.Millisecond)
		info.SetOutcome(reqinfo.OutcomeProxied)
		w.WriteHeader(http.StatusOK)
	})))

	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req.Header.Set(middleware.RequestIDHeader, "bench-req-001")
	rec := httptest.NewRecorder()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.Body.Reset()
		h.ServeHTTP(rec, req)
	}
}
