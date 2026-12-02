//go:build integration

package integration_test

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/faultproxy"
)

func startClusterBehindFaultProxy(
	t *testing.T,
	numReplicas int,
	extraEnv []string,
	makeRoutes func(backendURL string) config.RoutesConfig,
) (*clusterHarness, *faultproxy.Proxy) {
	t.Helper()
	realAddr, _ := skipOrRequireEnv(t)
	px, err := faultproxy.New(realAddr)
	if err != nil {
		t.Fatalf("faultproxy.New: %v", err)
	}
	t.Cleanup(func() { _ = px.Close() })

	baseEnv := []string{
		"GATEWAY_REDIS_FAILURE_THRESHOLD=3",
		"GATEWAY_REDIS_PROBE_INTERVAL=250ms",
		"GATEWAY_REDIS_PROBE_MAX_INTERVAL=1s",
		"GATEWAY_REDIS_DIAL_TIMEOUT=80ms",
		"GATEWAY_REDIS_READ_TIMEOUT=80ms",
		"GATEWAY_REDIS_WRITE_TIMEOUT=80ms",
		"GATEWAY_REDIS_POOL_TIMEOUT=60ms",
		"GATEWAY_REDIS_OP_TIMEOUT=80ms",
	}
	h := startClusterWithEnv(t, numReplicas, config.LimiterBackendRedis, px.Addr(), append(baseEnv, extraEnv...), makeRoutes)
	return h, px
}

func TestFailureMode_FailClosed_3Replicas(t *testing.T) {
	const rawKey = "fail-closed-key"
	h, px := startClusterBehindFaultProxy(t, 3, nil, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "fc_pol", Algorithm: "token_bucket", Limit: 40, Per: "1s", Burst: 20, FailureMode: config.FailureModeFailClosed},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "fc_pol", Label: "fc"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	// Phase A: Healthy -> global bound holds.
	repA, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 40, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil || repA.Verdict != "PASS" {
		t.Fatalf("Phase A healthy failed: (%+v, %v)", repA, err)
	}
	logJSONReport(t, "FailClosed/PhaseA", repA)

	// Phase B: Blackhole -> trips quickly, then every request gets 503 with zero admissions.
	px.SetMode(faultproxy.Blackhole)
	// Warm up past FailureThreshold=3 so Phase B measures steady-state degraded fast 503s.
	client := &http.Client{Timeout: time.Second}
	for _, rp := range h.replicas {
		for i := 0; i < 4; i++ {
			req, _ := http.NewRequest(http.MethodGet, rp.baseURL+"/api/u", nil)
			req.Header.Set("X-API-Key", rawKey)
			resp, err := client.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
		}
	}

	repB, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 40, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9, AllowOther: true,
	})
	if err != nil {
		t.Fatalf("Phase B run error: %v", err)
	}
	logJSONReport(t, "FailClosed/PhaseB", repB)
	if repB.Admitted != 0 || repB.StatusCounts[http.StatusServiceUnavailable] == 0 {
		t.Fatalf("Phase B expected 0 admitted and 503s, got %+v", repB)
	}

	// Phase C: Pass -> recovers within probe interval and enforces global bound again.
	px.SetMode(faultproxy.Pass)
	time.Sleep(1500 * time.Millisecond)

	repC, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 40, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil || repC.Verdict != "PASS" {
		t.Fatalf("Phase C recovery failed: (%+v, %v)", repC, err)
	}
	logJSONReport(t, "FailClosed/PhaseC", repC)
}

func TestFailureMode_FailOpen_3Replicas(t *testing.T) {
	const rawKey = "fail-open-key"
	h, px := startClusterBehindFaultProxy(t, 3, nil, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "fo_pol", Algorithm: "token_bucket", Limit: 20, Per: "1s", Burst: 10, FailureMode: config.FailureModeFailOpen},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "fo_pol", Label: "fo"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	px.SetMode(faultproxy.Blackhole)
	repOutage, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 10, Rate: 20, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil {
		t.Fatalf("fail_open outage Run: %v", err)
	}
	logJSONReport(t, "FailOpen/Outage", repOutage)
	if repOutage.Admitted <= repOutage.Bound || repOutage.Denied != 0 {
		t.Fatalf("fail_open during outage must admit > bound with 0 denied, got %+v", repOutage)
	}

	px.SetMode(faultproxy.Pass)
	time.Sleep(1500 * time.Millisecond)

	repRecov, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 10, Rate: 20, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil || repRecov.Verdict != "PASS" {
		t.Fatalf("fail_open recovery failed: (%+v, %v)", repRecov, err)
	}
	logJSONReport(t, "FailOpen/Recovery", repRecov)
}

func TestFailureMode_BoundedLocal_3Replicas(t *testing.T) {
	const rawKey = "bounded-local-key"
	h, px := startClusterBehindFaultProxy(t, 3, []string{
		"GATEWAY_EXPECTED_REPLICAS=3",
		"GATEWAY_FALLBACK_SAFETY_PERCENT=80",
	}, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "bl_pol", Algorithm: "token_bucket", Limit: 60, Per: "1s", Burst: 30, FailureMode: config.FailureModeBoundedLocal},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "bl_pol", Label: "bl"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	localParams, err := fallback.ComputeLocalTokenBucket(60, time.Second, 30, 3, 80)
	if err != nil {
		t.Fatalf("ComputeLocalTokenBucket: %v", err)
	}

	px.SetMode(faultproxy.Blackhole)
	time.Sleep(400 * time.Millisecond)

	repOutage, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 30, Rate: 60, Per: time.Second,
		Duration: 3 * time.Second, Concurrency: 9,
	})
	if err != nil {
		t.Fatalf("bounded_local outage Run: %v", err)
	}
	logJSONReport(t, "BoundedLocal/Outage", repOutage)

	span, _ := time.ParseDuration(repOutage.Span)
	fbBound := quotacheck.FallbackTokenBucketBound(3, localParams.Burst, localParams.Rate, localParams.Per, span)
	if repOutage.Admitted > fbBound || repOutage.Admitted > repOutage.Bound {
		t.Fatalf("bounded_local overshoot: admitted=%d fallbackBound=%d globalBound=%d", repOutage.Admitted, fbBound, repOutage.Bound)
	}

	px.SetMode(faultproxy.Pass)
	time.Sleep(1500 * time.Millisecond)
	repRecov, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 30, Rate: 60, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil || repRecov.Verdict != "PASS" {
		t.Fatalf("bounded_local recovery failed: (%+v, %v)", repRecov, err)
	}
	logJSONReport(t, "BoundedLocal/Recovery", repRecov)
}

func TestFailureMode_BoundedLocal_NegativeControl(t *testing.T) {
	const rawKey = "bl-neg-key"
	// Misconfigure EXPECTED_REPLICAS=1 when 3 replicas actually serve traffic.
	h, px := startClusterBehindFaultProxy(t, 3, []string{
		"GATEWAY_EXPECTED_REPLICAS=1",
		"GATEWAY_FALLBACK_SAFETY_PERCENT=80",
	}, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "bl_neg", Algorithm: "token_bucket", Limit: 60, Per: "1s", Burst: 30, FailureMode: config.FailureModeBoundedLocal},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "bl_neg", Label: "blneg"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	px.SetMode(faultproxy.Blackhole)
	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 30, Rate: 60, Per: time.Second,
		Duration: 3 * time.Second, Concurrency: 12,
	})
	if err != nil {
		t.Fatalf("bounded_local neg Run: %v", err)
	}
	logJSONReport(t, "BoundedLocal/NegativeControl", rep)

	// Not flaky: with E=1, each of 3 replicas allocates 80% of the FULL global budget (2.4x total),
	// well above 1.5x * correctlySizedBound (~0.8x global) under sustained round-robin load.
	correctLocal, _ := fallback.ComputeLocalTokenBucket(60, time.Second, 30, 3, 80)
	span, _ := time.ParseDuration(rep.Span)
	correctBound := quotacheck.FallbackTokenBucketBound(3, correctLocal.Burst, correctLocal.Rate, correctLocal.Per, span)
	if rep.Admitted < int(1.5*float64(correctBound)) {
		t.Fatalf("expected >=1.5x overshoot with wrong E=1: admitted=%d correctBound=%d", rep.Admitted, correctBound)
	}
}

func TestFailureMode_Flapping(t *testing.T) {
	const rawKey = "flap-key"
	h, px := startClusterBehindFaultProxy(t, 3, []string{
		"GATEWAY_EXPECTED_REPLICAS=3",
		"GATEWAY_FALLBACK_SAFETY_PERCENT=80",
	}, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "flap_pol", Algorithm: "token_bucket", Limit: 50, Per: "1s", Burst: 20, FailureMode: config.FailureModeBoundedLocal},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "flap_pol", Label: "flap"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 16; i++ {
			if i%2 == 0 {
				px.SetMode(faultproxy.Blackhole)
			} else {
				px.SetMode(faultproxy.Pass)
			}
			time.Sleep(500 * time.Millisecond)
		}
		px.SetMode(faultproxy.Pass)
	}()

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 50, Per: time.Second,
		Duration: 8500 * time.Millisecond, Concurrency: 9, AllowOther: true,
	})
	wg.Wait()
	if err != nil {
		t.Fatalf("flapping Run: %v", err)
	}
	logJSONReport(t, "Flapping/Storm", rep)

	for _, rp := range h.replicas {
		if !checkHTTPHealth(rp.baseURL + "/healthz") {
			t.Fatalf("replica %s unhealthy after flapping storm", rp.id)
		}
	}

	// Settle back in Pass and verify global enforcement recovers cleanly.
	time.Sleep(1500 * time.Millisecond)
	repSteady, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 50, Per: time.Second,
		Duration: 2 * time.Second, Concurrency: 9,
	})
	if err != nil || repSteady.Verdict != "PASS" {
		t.Fatalf("post-flap recovery failed: (%+v, %v)", repSteady, err)
	}
	logJSONReport(t, "Flapping/Recovered", repSteady)
}

func TestFailureMode_ReloadWhileDegraded(t *testing.T) {
	const rawKey = "reload-deg-key"
	h, px := startClusterBehindFaultProxy(t, 3, nil, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "rel_deg", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 10, FailureMode: config.FailureModeFailClosed},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_deg", Label: "reldeg"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	px.SetMode(faultproxy.Blackhole)
	client := &http.Client{Timeout: time.Second}
	send := func(url string) int {
		req, _ := http.NewRequest(http.MethodGet, url+"/api/u", nil)
		req.Header.Set("X-API-Key", rawKey)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	for _, rp := range h.replicas {
		var lastCode int
		for i := 0; i < 4; i++ {
			lastCode = send(rp.baseURL)
		}
		if lastCode != http.StatusServiceUnavailable {
			t.Fatalf("replica %s expected 503 under fail_closed Blackhole, got %d", rp.id, lastCode)
		}
	}

	// Reload to fail_open while still Degraded.
	openCfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: h.backendURL}}}},
		Policies: []config.PolicyConfig{
			{ID: "rel_deg", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 10, FailureMode: config.FailureModeFailOpen},
		},
		APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_deg", Label: "reldeg"}},
		Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
	}
	for _, rp := range h.replicas {
		writeRoutesFile(t, rp.routesPath, openCfg)
		if err := sendSIGHUP(rp.cmd.Process); err != nil {
			t.Fatalf("sendSIGHUP: %v", err)
		}
	}
	time.Sleep(400 * time.Millisecond)

	for _, rp := range h.replicas {
		if code := send(rp.baseURL); code != http.StatusOK {
			t.Fatalf("replica %s after SIGHUP to fail_open got %d, want 200", rp.id, code)
		}
	}
}

func TestFailureMode_RedisStateLossAcceptedLimitation(t *testing.T) {
	const rawKey = "stateloss-key"
	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "sl_pol", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 5},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "sl_pol", Label: "sl"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	client := &http.Client{Timeout: time.Second}
	send := func(url string) int {
		req, _ := http.NewRequest(http.MethodGet, url+"/api/u", nil)
		req.Header.Set("X-API-Key", rawKey)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	for i := 0; i < 5; i++ {
		if code := send(h.replicas[i%3].baseURL); code != http.StatusOK {
			t.Fatalf("drain %d got %d", i, code)
		}
	}
	if code := send(h.replicas[0].baseURL); code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after burst exhausted, got %d", code)
	}

	// Simulate Redis restart without persistence by flushing all test-prefix keys.
	cleanupRedisPrefix(context.Background(), h.redisClient, h.redisPrefix)

	for i := 0; i < 5; i++ {
		if code := send(h.replicas[i%3].baseURL); code != http.StatusOK {
			t.Fatalf("post-state-loss allow %d got %d, want 200", i, code)
		}
	}
}

func TestFailureMode_Lease_3Replicas(t *testing.T) {
	const rawKey = "lease-integ-key"
	h, px := startClusterBehindFaultProxy(t, 3, []string{
		"GATEWAY_EXPECTED_REPLICAS=3",
		"GATEWAY_FALLBACK_SAFETY_PERCENT=80",
		"GATEWAY_LEASE_TTL=500ms",
	}, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "u", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "lease_pol", Algorithm: "token_bucket", Limit: 50, Per: "1s", Burst: 20, FailureMode: config.FailureModeLease},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "lease_pol", Label: "lease"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "u"}},
		}
	})

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 50, Per: time.Second,
		Duration: 3 * time.Second, Concurrency: 9,
	})
	if err != nil {
		t.Fatalf("Lease healthy Run: %v", err)
	}
	logJSONReport(t, "Lease/Healthy", rep)

	sized, _ := fallback.ComputeLocalTokenBucket(50, time.Second, 20, 3, 80)
	span, _ := time.ParseDuration(rep.Span)
	leaseBound := quotacheck.LeaseTokenBucketBound(3, 20, 50, time.Second, span, sized.Burst)
	if rep.Admitted > leaseBound || rep.Admitted < 20 {
		t.Fatalf("Lease healthy admitted=%d out of [20, %d]", rep.Admitted, leaseBound)
	}

	// Outage past LeaseTTL drains cached chunks and returns 503.
	px.SetMode(faultproxy.Blackhole)
	time.Sleep(700 * time.Millisecond)

	repOutage, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets: h.targets(), Path: "/api/u", APIKey: rawKey,
		Algo: quotacheck.AlgoTokenBucket, Burst: 20, Rate: 50, Per: time.Second,
		Duration: 1500 * time.Millisecond, Concurrency: 6, AllowOther: true,
	})
	if err != nil {
		t.Fatalf("Lease outage Run: %v", err)
	}
	logJSONReport(t, "Lease/Outage", repOutage)
	if repOutage.Admitted != 0 || repOutage.StatusCounts[http.StatusServiceUnavailable] == 0 {
		t.Fatalf("Lease after LeaseTTL outage expected 0 admitted and 503s, got %+v", repOutage)
	}
}
