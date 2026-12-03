package metrics_test

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

func TestGatherAndLintAllMetricsAndReservedLabels(t *testing.T) {
	snapVal := metrics.SnapshotView{
		RouteCount: 2,
		PoolCount:  1,
		Pools: []metrics.PoolView{
			{
				Name: "users",
				Instances: []metrics.InstanceView{
					{URL: "http://127.0.0.1:9001", Healthy: true, BreakerState: 0, BreakerTrips: 1, BreakerRejections: 2, BreakerHalfOpenProbes: 3},
					{URL: "http://127.0.0.1:9002", Healthy: false, BreakerState: 1},
				},
				HasBulkhead: true,
				Bulkhead: metrics.OverloadView{
					InFlight: 3, Queued: 1, Shed: 4, QueueTimeouts: 2, CanceledInQueue: 1, Limit: 20,
				},
			},
		},
	}

	reg := metrics.New(metrics.Options{
		Version: "1.0.0-test",
		SnapshotFn: func() metrics.SnapshotView {
			return snapVal
		},
		GlobalOverloadFn: func() metrics.OverloadView {
			return metrics.OverloadView{InFlight: 5, Queued: 0, Shed: 2, QueueTimeouts: 1, CanceledInQueue: 1, Limit: 100}
		},
		ConnectionsFn: func() (int64, int) { return 7, 1000 },
		RedisEnabled:  true,
		DetectorFn: func() metrics.DetectorView {
			return metrics.DetectorView{
				Healthy: true, ConsecutiveFailures: 0, TransitionsToDegraded: 1, TransitionsToHealthy: 1,
				ProbesSucceeded: 1, ProbesFailed: 2,
			}
		},
		RedisPoolFn: func() metrics.RedisPoolView {
			return metrics.RedisPoolView{Hits: 10, Misses: 2, Timeouts: 1, TotalConns: 5, IdleConns: 3}
		},
	})

	// Emit one sample for every direct metric vector so all families appear in GatherAndLint.
	reg.IncInFlight()
	reg.DecInFlight()
	reg.IncPanic()
	reg.ObserveHTTPRequest("users-api", "GET", 200, 12*time.Millisecond, reqinfo.OutcomeProxied, true, 2*time.Millisecond)
	reg.ObserveUpstreamAttempt("users", "2xx", true, 10*time.Millisecond)
	reg.IncUpstreamRetry("users")
	reg.IncRetryBudgetExhausted("users")
	reg.ObserveRateLimit("pro", "allowed", "redis", 500*time.Microsecond)
	reg.ObserveRedisOp("tb", "success", 400*time.Microsecond)
	reg.ObserveConfigReload(true, time.Now())
	reg.IncAccessLogSuppressed(reqinfo.OutcomeRateLimited)

	problems, err := testutil.GatherAndLint(reg.Gatherer())
	if err != nil {
		t.Fatalf("GatherAndLint failed: %v", err)
	}
	if len(problems) > 0 {
		for _, p := range problems {
			t.Errorf("promlint problem: %s: %s", p.Metric, p.Text)
		}
		t.FailNow()
	}

	// Enforce reserved label policy across every gathered gateway_ metric family.
	fams, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather error: %v", err)
	}
	for _, mf := range fams {
		if !strings.HasPrefix(mf.GetName(), "gateway_") {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "instance", "job", "le", "quantile":
					t.Fatalf("metric %s uses forbidden label name %q", mf.GetName(), lp.GetName())
				}
			}
		}
	}
}

func TestCollectorsSnapshotReloadRemovesSeriesAndRedisGating(t *testing.T) {
	// 1. RedisEnabled=false must NOT register Redis metric families.
	regNoRedis := metrics.New(metrics.Options{RedisEnabled: false})
	famsNoRedis, err := regNoRedis.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather error: %v", err)
	}
	for _, mf := range famsNoRedis {
		if strings.HasPrefix(mf.GetName(), "gateway_redis_") {
			t.Fatalf("found unexpected Redis metric %q when RedisEnabled=false", mf.GetName())
		}
	}

	// 2. Scrape-time collector loads snapshot once per Gather and drops removed upstreams on reload.
	var snapAtomic atomic.Value
	snapAtomic.Store(metrics.SnapshotView{
		RouteCount: 1,
		PoolCount:  1,
		Pools: []metrics.PoolView{{
			Name: "p1",
			Instances: []metrics.InstanceView{
				{URL: "http://127.0.0.1:9001", Healthy: true},
				{URL: "http://127.0.0.1:9002", Healthy: false},
			},
		}},
	})
	var calls atomic.Int64
	reg := metrics.New(metrics.Options{
		SnapshotFn: func() metrics.SnapshotView {
			calls.Add(1)
			return snapAtomic.Load().(metrics.SnapshotView)
		},
	})

	hasUpstreamMetric := func(targetURL string) bool {
		fams, err := reg.Gatherer().Gather()
		if err != nil {
			t.Fatalf("Gather error: %v", err)
		}
		for _, mf := range fams {
			if mf.GetName() != "gateway_upstream_healthy" {
				continue
			}
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "upstream" && lp.GetValue() == targetURL {
						return true
					}
				}
			}
		}
		return false
	}

	if !hasUpstreamMetric("http://127.0.0.1:9001") || !hasUpstreamMetric("http://127.0.0.1:9002") {
		t.Fatal("expected both initial upstreams in gateway_upstream_healthy")
	}

	// Simulate reload removing :9002.
	snapAtomic.Store(metrics.SnapshotView{
		RouteCount: 1,
		PoolCount:  1,
		Pools: []metrics.PoolView{{
			Name: "p1",
			Instances: []metrics.InstanceView{
				{URL: "http://127.0.0.1:9001", Healthy: true},
			},
		}},
	})

	if !hasUpstreamMetric("http://127.0.0.1:9001") {
		t.Fatal("expected remaining upstream :9001 after reload")
	}
	if hasUpstreamMetric("http://127.0.0.1:9002") {
		t.Fatal("removed upstream :9002 should vanish on next Gather")
	}
}

func TestConfigReloadCountersAndLastSuccessTimestampOnlyMovesOnSuccess(t *testing.T) {
	reg := metrics.New(metrics.Options{})

	getLastSuccess := func() float64 {
		fams, err := reg.Gatherer().Gather()
		if err != nil {
			t.Fatalf("Gather error: %v", err)
		}
		for _, mf := range fams {
			if mf.GetName() == "gateway_config_last_success_timestamp_seconds" {
				return mf.GetMetric()[0].GetGauge().GetValue()
			}
		}
		t.Fatal("missing gateway_config_last_success_timestamp_seconds")
		return 0
	}

	t1 := time.Unix(1700000100, 0)
	reg.ObserveConfigReload(true, t1)
	if got := getLastSuccess(); got != float64(t1.Unix()) {
		t.Fatalf("after success lastSuccess = %v, want %v", got, t1.Unix())
	}

	// Failed reload increments failure counter without changing timestamp.
	t2 := time.Unix(1700000999, 0)
	reg.ObserveConfigReload(false, t2)
	if got := getLastSuccess(); got != float64(t1.Unix()) {
		t.Fatalf("failed reload changed lastSuccess to %v, want preserved %v", got, t1.Unix())
	}

	// Verify reload_total labels via gathered families.
	fams, _ := reg.Gatherer().Gather()
	var succ, fail float64
	for _, mf := range fams {
		if mf.GetName() != "gateway_config_reload_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetValue() == "success" {
					succ = m.GetCounter().GetValue()
				}
				if lp.GetValue() == "failure" {
					fail = m.GetCounter().GetValue()
				}
			}
		}
	}
	if succ != 1 || fail != 1 {
		t.Fatalf("reload_total success=%v failure=%v, want 1 and 1", succ, fail)
	}
}

func TestNormalizationHelpers(t *testing.T) {
	for _, m := range []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		if got := metrics.NormalizeMethod(m); got != m {
			t.Errorf("NormalizeMethod(%q) = %q", m, got)
		}
	}
	for _, bad := range []string{"TRACE", "CONNECT", "BREW", "get", "", "CUSTOM"} {
		if got := metrics.NormalizeMethod(bad); got != "OTHER" {
			t.Errorf("NormalizeMethod(%q) = %q, want OTHER", bad, got)
		}
	}

	classTests := []struct {
		code int
		want string
	}{
		{0, "none"},
		{101, "1xx"},
		{200, "2xx"},
		{304, "3xx"},
		{429, "4xx"},
		{503, "5xx"},
		{999, "other"},
	}
	for _, tc := range classTests {
		if got := metrics.NormalizeCodeClass(tc.code); got != tc.want {
			t.Errorf("NormalizeCodeClass(%d) = %q, want %q", tc.code, got, tc.want)
		}
	}

	if got := metrics.NormalizeRoute(""); got != "unmatched" {
		t.Fatalf("NormalizeRoute(\"\") = %q, want unmatched", got)
	}
	_ = fmt.Sprintf("")
}
