package bench

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

// TestGatewayFullAllocsPerRun guards the synthetic Full gateway hot path against
// accidental allocation regressions. Standard library internals (such as net/http,
// net/textproto, and context) may shift allocs/op slightly across Go toolchain minor/major
// upgrades; if a Go upgrade shifts the baseline cleanly, re-verify with pprof and update
// maxAllowedAllocs with the new measured baseline + documented slack.
func TestGatewayFullAllocsPerRun(t *testing.T) {
	v := benchVariant{
		name:          "Full",
		enablePolicy:  true,
		distinctKeys:  1,
		enableMetrics: true,
		enableLog:     true,
		enableResil:   true,
		enableLimits:  true,
	}
	routesPath := writeVariantRoutes(t, "http://127.0.0.1:9000", v)
	cfg := buildBenchConfig(t, routesPath, v)
	logger, err := logging.New(cfg.Log, io.Discard)
	if err != nil {
		t.Fatalf("logging.New: %v", err)
	}
	handler, cleanup, err := app.BuildHandler(cfg, app.HandlerDeps{
		Logger:          logger,
		Transport:       syntheticTransport{},
		EnableMetrics:   v.enableMetrics,
		DisableCheckers: true,
	})
	if err != nil {
		t.Fatalf("BuildHandler: %v", err)
	}
	t.Cleanup(cleanup)

	req := httptest.NewRequest(http.MethodGet, "http://gateway.local/api/items", nil)
	req.RemoteAddr = "192.0.2.10:12345"
	req.Header.Set("X-API-Key", benchKeys[0])
	w := &discardResponseWriter{header: make(http.Header, 8)}

	// Warm up one-time lazy initializations and token bucket entry creation.
	for i := 0; i < 10; i++ {
		w.reset()
		handler.ServeHTTP(w, req)
		if w.status != http.StatusOK {
			t.Fatalf("warmup status = %d, want 200", w.status)
		}
	}

	// Non-race measured baseline after D1-D5 on Go 1.26.0 is 76.0 allocs/op; under -race it
	// is 82.0 allocs/op due to race instrumentation disabling certain stack promotions.
	maxAllowedAllocs := 80.0
	if raceDetectorEnabled {
		maxAllowedAllocs = 88.0
	}
	avg := testing.AllocsPerRun(100, func() {
		w.reset()
		handler.ServeHTTP(w, req)
		if w.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", w.status)
		}
	})
	t.Logf("Synthetic Full allocs/op = %.1f (guard ceiling = %.0f, race=%v)", avg, maxAllowedAllocs, raceDetectorEnabled)
	if avg > maxAllowedAllocs {
		t.Fatalf("Synthetic Full allocs/op regression: got %.1f, want <= %.0f", avg, maxAllowedAllocs)
	}
}
