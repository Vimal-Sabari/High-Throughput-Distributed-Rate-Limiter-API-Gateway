package app_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

type fakeOKTransport struct{}

func (fakeOKTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("ok")),
		Request:    r,
	}, nil
}

func runRequestChainBenchmark(b *testing.B, withMetrics bool) {
	var (
		reg    *metrics.Registry
		httpOb middleware.HTTPObserver      = middleware.NoopHTTPObserver{}
		rlOb   middleware.RateLimitObserver = middleware.NoopRateLimitObserver{}
		upOb   proxy.UpstreamObserver       = proxy.NoopUpstreamObserver{}
	)
	if withMetrics {
		reg = metrics.New(metrics.Options{})
		httpOb = reg
		rlOb = reg
		upOb = reg
	}

	boolPtr := func(v bool) *bool { return &v }
	snap, err := router.BuildSnapshotWithLimits(config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:        "p",
			Instances:   []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
			HealthCheck: &config.HealthCheckConfig{Enabled: boolPtr(false)},
		}},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/api", Pool: "p"}},
	}, nil, nil, policy.BuildOptions{Backend: config.LimiterBackendLocal, MaxKeys: 1000}, config.RouteValidationLimits{})
	if err != nil {
		b.Fatal(err)
	}
	defer snap.CloseAllLimiters()

	rp, err := proxy.New(5*time.Second, fakeOKTransport{}, nil, proxy.WithUpstreamObserver(upOb))
	if err != nil {
		b.Fatal(err)
	}
	rtr := router.New(snap, middleware.RateLimitWithObserver(func(ctx context.Context) (middleware.RoutePolicyContext, bool) {
		m, ok := router.FromContext(ctx)
		if !ok {
			return middleware.RoutePolicyContext{}, false
		}
		return middleware.RoutePolicyContext{RouteID: m.RouteID, DefaultPolicy: m.DefaultPolicy, Registry: m.Registry}, true
	}, nil, rlOb, nil, nil)(rp))

	h := middleware.Metrics(httpOb)(middleware.BodyLimit(1024*1024, nil)(rtr))

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest(http.MethodGet, "http://gw.local/api/items", nil)
		for pb.Next() {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("status=%d", rec.Code)
			}
		}
	})
}

func BenchmarkRequestChainNoopObservers(b *testing.B) {
	runRequestChainBenchmark(b, false)
}

func BenchmarkRequestChainPrometheusObservers(b *testing.B) {
	runRequestChainBenchmark(b, true)
}
