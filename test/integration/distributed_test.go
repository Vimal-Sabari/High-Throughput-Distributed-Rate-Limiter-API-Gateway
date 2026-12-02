//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
)

func TestTokenBucket_3Replicas(t *testing.T) {
	const rawKey = "integ-tb-key-1"
	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "tb_pol", Algorithm: "token_bucket", Limit: 50, Per: "1s", Burst: 20},
			},
			APIKeys: []config.APIKeyConfig{
				{KeySHA256: sha256Hex(rawKey), Policy: "tb_pol", Label: "integ-tb"},
			},
			Routes: []config.RouteConfig{
				{ID: "api", PathPrefix: "/api", Pool: "users"},
			},
		}
	})

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     h.targets(),
		Path:        "/api/users",
		APIKey:      rawKey,
		Algo:        quotacheck.AlgoTokenBucket,
		Burst:       20,
		Rate:        50,
		Per:         time.Second,
		Duration:    5 * time.Second,
		Concurrency: 12,
	})
	if err != nil {
		t.Fatalf("quotacheck.Run: %v", err)
	}
	logJSONReport(t, "TestTokenBucket_3Replicas", rep)
	if rep.Verdict != "PASS" {
		t.Fatalf("expected PASS, got %s: %v", rep.Verdict, rep.Reasons)
	}
}

func TestSlidingWindow_3Replicas(t *testing.T) {
	const rawKey = "integ-swl-key-1"
	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "swl_pol", Algorithm: "sliding_window", Limit: 100, Window: "1s"},
			},
			APIKeys: []config.APIKeyConfig{
				{KeySHA256: sha256Hex(rawKey), Policy: "swl_pol", Label: "integ-swl"},
			},
			Routes: []config.RouteConfig{
				{ID: "api", PathPrefix: "/api", Pool: "users"},
			},
		}
	})

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     h.targets(),
		Path:        "/api/users",
		APIKey:      rawKey,
		Algo:        quotacheck.AlgoSlidingWindow,
		Limit:       100,
		Window:      time.Second,
		Duration:    5 * time.Second,
		Concurrency: 12,
	})
	if err != nil {
		t.Fatalf("quotacheck.Run: %v", err)
	}
	logJSONReport(t, "TestSlidingWindow_3Replicas", rep)
	if rep.Verdict != "PASS" {
		t.Fatalf("expected PASS, got %s: %v", rep.Verdict, rep.Reasons)
	}
}

func TestNegativeControl_LocalBackend(t *testing.T) {
	const rawKey = "integ-local-neg-key"
	h := startCluster(t, 3, config.LimiterBackendLocal, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "tb_pol", Algorithm: "token_bucket", Limit: 50, Per: "1s", Burst: 20},
			},
			APIKeys: []config.APIKeyConfig{
				{KeySHA256: sha256Hex(rawKey), Policy: "tb_pol", Label: "integ-local"},
			},
			Routes: []config.RouteConfig{
				{ID: "api", PathPrefix: "/api", Pool: "users"},
			},
		}
	})

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     h.targets(),
		Path:        "/api/users",
		APIKey:      rawKey,
		Algo:        quotacheck.AlgoTokenBucket,
		Burst:       20,
		Rate:        50,
		Per:         time.Second,
		Duration:    5 * time.Second,
		Concurrency: 12,
	})
	if err != nil {
		t.Fatalf("quotacheck.Run: %v", err)
	}
	logJSONReport(t, "TestNegativeControl_LocalBackend", rep)

	// Not flaky: with backend=local, all 3 gateway processes hold independent in-memory
	// token buckets and round-robin load reaches ~3x the single global quota (~810 vs ~270),
	// far exceeding the 1.5x margin above Bound.
	minViolation := int(1.5 * float64(rep.Bound))
	if rep.Verdict != "FAIL" || rep.Admitted < minViolation {
		t.Fatalf("negative control should violate global bound by >=1.5x: admitted=%d bound=%d minViolation=%d verdict=%s",
			rep.Admitted, rep.Bound, minViolation, rep.Verdict)
	}
}

func TestManyKeys_Isolation(t *testing.T) {
	hotKey := "many-hot-key"
	lightKeys := make([]string, 9)
	for i := range lightKeys {
		lightKeys[i] = fmt.Sprintf("many-light-key-%d", i)
	}

	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		keys := make([]config.APIKeyConfig, 0, 10)
		keys = append(keys, config.APIKeyConfig{KeySHA256: sha256Hex(hotKey), Policy: "hot_pol", Label: "hot"})
		for i, k := range lightKeys {
			keys = append(keys, config.APIKeyConfig{
				KeySHA256: sha256Hex(k),
				Policy:    fmt.Sprintf("light_pol_%d", i),
				Label:     fmt.Sprintf("light-%d", i),
			})
		}

		policies := make([]config.PolicyConfig, 0, 10)
		policies = append(policies, config.PolicyConfig{ID: "hot_pol", Algorithm: "token_bucket", Limit: 30, Per: "1s", Burst: 20})
		for i := range lightKeys {
			policies = append(policies, config.PolicyConfig{
				ID:        fmt.Sprintf("light_pol_%d", i),
				Algorithm: "token_bucket",
				Limit:     10,
				Per:       "1s",
				Burst:     10,
			})
		}

		return config.RoutesConfig{
			Pools:    []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: policies,
			APIKeys:  keys,
			Routes:   []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
		}
	})

	targets := h.targets()
	var wg sync.WaitGroup
	var hotRep quotacheck.Report
	var hotErr error

	wg.Add(1)
	go func() {
		defer wg.Done()
		hotRep, hotErr = quotacheck.Run(context.Background(), quotacheck.Config{
			Targets:     targets,
			Path:        "/api/users",
			APIKey:      hotKey,
			Algo:        quotacheck.AlgoTokenBucket,
			Burst:       20,
			Rate:        30,
			Per:         time.Second,
			Duration:    5 * time.Second,
			Concurrency: 12,
		})
	}()

	// Send light traffic (5 requests per light key, well below Burst=10) during the hot-key flood.
	time.Sleep(500 * time.Millisecond)
	client := &http.Client{Timeout: 2 * time.Second}
	for i, k := range lightKeys {
		for reqIdx := 0; reqIdx < 5; reqIdx++ {
			url := targets[(i+reqIdx)%len(targets)] + "/api/users"
			req, err := http.NewRequest(http.MethodGet, url, nil)
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			req.Header.Set("X-API-Key", k)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("light key %s request %d error: %v", k, reqIdx, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("light key %s cross-key interference: status=%d, want 200", k, resp.StatusCode)
			}
		}
	}

	wg.Wait()
	if hotErr != nil {
		t.Fatalf("hot key quotacheck.Run: %v", hotErr)
	}
	logJSONReport(t, "TestManyKeys_Isolation/hot", hotRep)
	if hotRep.Verdict != "PASS" {
		t.Fatalf("hot key failed bound check: %s %v", hotRep.Verdict, hotRep.Reasons)
	}
}

func TestReplicaCrash(t *testing.T) {
	const rawKey = "integ-crash-key"
	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "crash_pol", Algorithm: "token_bucket", Limit: 40, Per: "1s", Burst: 20},
			},
			APIKeys: []config.APIKeyConfig{
				{KeySHA256: sha256Hex(rawKey), Policy: "crash_pol", Label: "crash"},
			},
			Routes: []config.RouteConfig{
				{ID: "api", PathPrefix: "/api", Pool: "users"},
			},
		}
	})

	// Handling rule: mid-experiment SIGKILL of replica index 1 causes transport/connection failures
	// recorded exclusively as "other" for PerReplica[1]; AllowOther=true allows surviving replicas
	// (0 and 2) to continue under the same global upper bound over the entire experiment span.
	go func() {
		time.Sleep(2 * time.Second)
		rp := h.replicas[1]
		rp.killed = true
		_ = rp.cmd.Process.Kill()
		_, _ = rp.cmd.Process.Wait()
	}()

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     h.targets(),
		Path:        "/api/users",
		APIKey:      rawKey,
		Algo:        quotacheck.AlgoTokenBucket,
		Burst:       20,
		Rate:        40,
		Per:         time.Second,
		Duration:    6 * time.Second,
		Concurrency: 9,
		AllowOther:  true,
	})
	if err != nil {
		t.Fatalf("quotacheck.Run: %v", err)
	}
	logJSONReport(t, "TestReplicaCrash", rep)
	if rep.Verdict != "PASS" {
		t.Fatalf("expected PASS during replica crash with AllowOther=true, got %s: %v", rep.Verdict, rep.Reasons)
	}
	if rep.PerReplica[0].Other != 0 || rep.PerReplica[2].Other != 0 {
		t.Fatalf("surviving replicas had unexpected Other responses: %+v", rep.PerReplica)
	}
	if rep.PerReplica[1].Other == 0 {
		t.Fatalf("expected killed replica %s to record transport errors as Other, got 0", rep.PerReplica[1].Target)
	}
}

func TestReloadKeepsState(t *testing.T) {
	const rawKey = "integ-reload-key"
	sendOne := func(t *testing.T, url string) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, url+"/api/users", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("X-API-Key", rawKey)
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("Do(%s): %v", url, err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	t.Run("redis_keeps_state_on_same_policy_id", func(t *testing.T) {
		h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
			return config.RoutesConfig{
				Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
				Policies: []config.PolicyConfig{
					{ID: "rel_pol", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 10},
				},
				APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_pol", Label: "rel"}},
				Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
			}
		})

		// Drain all 10 tokens across replicas.
		for i := 0; i < 10; i++ {
			if code := sendOne(t, h.replicas[i%len(h.replicas)].baseURL); code != http.StatusOK {
				t.Fatalf("drain req %d got %d, want 200", i, code)
			}
		}
		if code := sendOne(t, h.replicas[0].baseURL); code != http.StatusTooManyRequests {
			t.Fatalf("11th req got %d, want 429", code)
		}

		// Reload every replica with SAME policy ID and Burst=5 -> counters remain exhausted.
		newCfg := config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: h.backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "rel_pol", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 5},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_pol", Label: "rel"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
		}
		for _, rp := range h.replicas {
			writeRoutesFile(t, rp.routesPath, newCfg)
			if err := sendSIGHUP(rp.cmd.Process); err != nil {
				t.Fatalf("sendSIGHUP(%s): %v", rp.id, err)
			}
		}
		time.Sleep(400 * time.Millisecond)

		for _, rp := range h.replicas {
			if code := sendOne(t, rp.baseURL); code != http.StatusTooManyRequests {
				t.Fatalf("after Redis SIGHUP replica %s got %d, want 429 (state must carry over)", rp.id, code)
			}
		}
	})

	t.Run("local_resets_state_on_same_policy_id", func(t *testing.T) {
		h := startCluster(t, 1, config.LimiterBackendLocal, func(backendURL string) config.RoutesConfig {
			return config.RoutesConfig{
				Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
				Policies: []config.PolicyConfig{
					{ID: "rel_pol", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 10},
				},
				APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_pol", Label: "rel"}},
				Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
			}
		})

		rp := h.replicas[0]
		for i := 0; i < 10; i++ {
			if code := sendOne(t, rp.baseURL); code != http.StatusOK {
				t.Fatalf("local drain %d got %d, want 200", i, code)
			}
		}
		if code := sendOne(t, rp.baseURL); code != http.StatusTooManyRequests {
			t.Fatalf("local 11th req got %d, want 429", code)
		}

		newCfg := config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: h.backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "rel_pol", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 5},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "rel_pol", Label: "rel"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
		}
		writeRoutesFile(t, rp.routesPath, newCfg)
		if err := sendSIGHUP(rp.cmd.Process); err != nil {
			t.Fatalf("sendSIGHUP: %v", err)
		}
		time.Sleep(400 * time.Millisecond)

		if code := sendOne(t, rp.baseURL); code != http.StatusOK {
			t.Fatalf("after local SIGHUP with changed Burst got %d, want 200 (reset counters)", code)
		}
	})
}

func TestInvalidPolicyReloadRejected(t *testing.T) {
	const rawKey = "integ-badreload-key"
	h := startCluster(t, 3, config.LimiterBackendRedis, func(backendURL string) config.RoutesConfig {
		return config.RoutesConfig{
			Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: backendURL}}}},
			Policies: []config.PolicyConfig{
				{ID: "safe_pol", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 10},
			},
			APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "safe_pol", Label: "badrel"}},
			Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
		}
	})

	// Write reload violating Redis 2^52 precision bound.
	badCfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "users", Instances: []config.InstanceConfig{{URL: h.backendURL}}}},
		Policies: []config.PolicyConfig{
			{ID: "safe_pol", Algorithm: "token_bucket", Limit: 4_503_600, Per: "1s", Burst: 4_503_600},
		},
		APIKeys: []config.APIKeyConfig{{KeySHA256: sha256Hex(rawKey), Policy: "safe_pol", Label: "badrel"}},
		Routes:  []config.RouteConfig{{ID: "api", PathPrefix: "/api", Pool: "users"}},
	}
	for _, rp := range h.replicas {
		writeRoutesFile(t, rp.routesPath, badCfg)
		if err := sendSIGHUP(rp.cmd.Process); err != nil {
			t.Fatalf("sendSIGHUP(%s): %v", rp.id, err)
		}
	}
	time.Sleep(400 * time.Millisecond)

	// Replicas must keep serving with the old valid snapshot and log the rejected reload.
	client := &http.Client{Timeout: 2 * time.Second}
	for _, rp := range h.replicas {
		req, _ := http.NewRequest(http.MethodGet, rp.baseURL+"/api/users", nil)
		req.Header.Set("X-API-Key", rawKey)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("replica %s failed after rejected reload: %v", rp.id, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("replica %s status = %d, want 200 under preserved old config", rp.id, resp.StatusCode)
		}

		logBytes, err := os.ReadFile(rp.logPath)
		if err != nil {
			t.Fatalf("read log %s: %v", rp.logPath, err)
		}
		if !strings.Contains(string(logBytes), "routes reload validation failed") {
			t.Fatalf("replica %s log missing rejected-reload entry:\n%s", rp.id, string(logBytes))
		}
	}
}
