package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

func TestLoadRoutesFile(t *testing.T) {
	t.Run("loads valid routes file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "routes.json")
		content := `{
  "pools": [
    {"name": "users", "instances": [{"url": "http://localhost:9001"}]}
  ],
  "routes": [
    {"id": "users-api", "host": "api.example.com", "path_prefix": "/users", "pool": "users"}
  ]
}`
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("WriteFile error: %v", err)
		}

		cfg, err := config.LoadRoutesFile(path)
		if err != nil {
			t.Fatalf("LoadRoutesFile unexpected error: %v", err)
		}
		if len(cfg.Pools) != 1 || cfg.Pools[0].Name != "users" {
			t.Fatalf("unexpected pools: %+v", cfg.Pools)
		}
		if len(cfg.Routes) != 1 || cfg.Routes[0].ID != "users-api" {
			t.Fatalf("unexpected routes: %+v", cfg.Routes)
		}
	})

	t.Run("missing file returns error", func(t *testing.T) {
		_, err := config.LoadRoutesFile(filepath.Join(t.TempDir(), "does-not-exist.json"))
		if err == nil {
			t.Fatal("expected error for missing file, got nil")
		}
	})

	t.Run("unknown field rejected", func(t *testing.T) {
		_, err := config.DecodeRoutes(strings.NewReader(`{
  "pools": [],
  "routes": [],
  "typo_field": true
}`))
		if err == nil {
			t.Fatal("expected error for unknown field, got nil")
		}
	})

	t.Run("trailing json object rejected", func(t *testing.T) {
		_, err := config.DecodeRoutes(strings.NewReader(`{"pools":[],"routes":[]} {"extra":1}`))
		if err == nil {
			t.Fatal("expected error for trailing JSON object, got nil")
		}
	})

	t.Run("trailing garbage rejected", func(t *testing.T) {
		_, err := config.DecodeRoutes(strings.NewReader(`{"pools":[],"routes":[]} garbage`))
		if err == nil {
			t.Fatal("expected error for trailing garbage, got nil")
		}
	})
}

func TestValidateRoutesConfig(t *testing.T) {
	validPool := config.PoolConfig{
		Name:      "users",
		Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}},
	}

	t.Run("valid configuration", func(t *testing.T) {
		cfg := config.RoutesConfig{
			Pools: []config.PoolConfig{
				{
					Name: "users",
					Instances: []config.InstanceConfig{
						{URL: "http://localhost:9001"},
						{URL: "https://users-2.internal:8443"},
					},
				},
			},
			Routes: []config.RouteConfig{
				{ID: "users-host", Host: "api.example.com", PathPrefix: "/users", Pool: "users"},
				{ID: "users-any", PathPrefix: "/users", Pool: "users"},
			},
		}
		if err := config.Validate(cfg); err != nil {
			t.Fatalf("Validate unexpected error: %v", err)
		}
	})

	tests := []struct {
		name        string
		cfg         config.RoutesConfig
		wantSubstrs []string
	}{
		{
			name: "empty pool name",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{{Name: "", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
			},
			wantSubstrs: []string{"pool[0]"},
		},
		{
			name: "duplicate pool name",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{
					validPool,
					{Name: "users", Instances: []config.InstanceConfig{{URL: "http://localhost:9002"}}},
				},
			},
			wantSubstrs: []string{"users", "duplicate"},
		},
		{
			name: "pool with zero instances",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{{Name: "empty-pool", Instances: nil}},
			},
			wantSubstrs: []string{"empty-pool", "at least 1"},
		},
		{
			name: "instance url with path query fragment or userinfo",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{
					{
						Name: "bad-urls",
						Instances: []config.InstanceConfig{
							{URL: "http://localhost:9001/sub"},
							{URL: "http://localhost:9002?a=1"},
							{URL: "http://localhost:9003#frag"},
							{URL: "http://user:pass@localhost:9004"},
						},
					},
				},
			},
			wantSubstrs: []string{"bad-urls", "path", "query", "fragment", "userinfo"},
		},
		{
			name: "duplicate instance url in pool",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{
					{
						Name: "dup-inst",
						Instances: []config.InstanceConfig{
							{URL: "http://localhost:9001"},
							{URL: "HTTP://LOCALHOST:9001"},
						},
					},
				},
			},
			wantSubstrs: []string{"dup-inst", "duplicate"},
		},
		{
			name: "duplicate route id",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "r1", PathPrefix: "/a", Pool: "users"},
					{ID: "r1", PathPrefix: "/b", Pool: "users"},
				},
			},
			wantSubstrs: []string{"r1", "duplicate"},
		},
		{
			name: "empty route id",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "", PathPrefix: "/a", Pool: "users"},
				},
			},
			wantSubstrs: []string{"route[0]"},
		},
		{
			name: "path prefix missing leading slash",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "bad-prefix", PathPrefix: "users", Pool: "users"},
				},
			},
			wantSubstrs: []string{"bad-prefix", "path_prefix"},
		},
		{
			name: "path prefix forbidden sequences",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "r-dotdot", PathPrefix: "/a/../b", Pool: "users"},
					{ID: "r-doubleslash", PathPrefix: "/a//b", Pool: "users"},
					{ID: "r-query", PathPrefix: "/a?x=1", Pool: "users"},
					{ID: "r-hash", PathPrefix: "/a#frag", Pool: "users"},
				},
			},
			wantSubstrs: []string{"r-dotdot", "r-doubleslash", "r-query", "r-hash"},
		},
		{
			name: "invalid route hosts",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "r-upper", Host: "API.example.com", PathPrefix: "/a", Pool: "users"},
					{ID: "r-port", Host: "api.example.com:8080", PathPrefix: "/b", Pool: "users"},
					{ID: "r-scheme", Host: "http://api.example.com", PathPrefix: "/c", Pool: "users"},
				},
			},
			wantSubstrs: []string{"r-upper", "r-port", "r-scheme"},
		},
		{
			name: "unknown pool reference",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "missing-pool", PathPrefix: "/a", Pool: "orders"},
				},
			},
			wantSubstrs: []string{"missing-pool", "orders"},
		},
		{
			name: "conflicting host and path prefix",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "r1", Host: "api.example.com", PathPrefix: "/users", Pool: "users"},
					{ID: "r2", Host: "api.example.com", PathPrefix: "/users", Pool: "users"},
				},
			},
			wantSubstrs: []string{"r1", "r2", "conflicts"},
		},
		{
			name: "multiple errors aggregated together",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{
					{Name: "p1", Instances: nil},
				},
				Routes: []config.RouteConfig{
					{ID: "bad-r", Host: "BAD.HOST:80", PathPrefix: "no-slash", Pool: "ghost"},
				},
			},
			wantSubstrs: []string{"p1", "bad-r", "ghost", "no-slash", "BAD.HOST:80"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := config.Validate(tc.cfg)
			if err == nil {
				t.Fatal("Validate() expected error, got nil")
			}
			msg := err.Error()
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing %q", msg, sub)
				}
			}
		})
	}
}

func TestPoliciesAndAPIKeysValidation(t *testing.T) {
	validHashA := strings.Repeat("a", 64)
	validHashB := strings.Repeat("b", 64)
	validPool := config.PoolConfig{
		Name:      "users",
		Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}},
	}

	t.Run("valid policies api keys and routes", func(t *testing.T) {
		cfg := config.RoutesConfig{
			Pools: []config.PoolConfig{validPool},
			Policies: []config.PolicyConfig{
				{ID: "free", Algorithm: "token_bucket", Limit: 100, Per: "1m", Burst: 20},
				{ID: "pro", Algorithm: "sliding_window", Limit: 1000, Window: "1m"},
			},
			APIKeys: []config.APIKeyConfig{
				{KeySHA256: validHashA, Policy: "pro", Label: "acme-prod"},
			},
			Routes: []config.RouteConfig{
				{ID: "r-limited", PathPrefix: "/users", Pool: "users", Policy: "free"},
				{ID: "r-open", PathPrefix: "/open", Pool: "users"},
			},
		}
		if err := config.Validate(cfg); err != nil {
			t.Fatalf("Validate unexpected error: %v", err)
		}
	})

	badCases := []struct {
		name          string
		cfg           config.RoutesConfig
		wantSubstrs   []string
		forbidSubstrs []string
	}{
		{
			name: "duplicate policy id and unsupported algorithm",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Policies: []config.PolicyConfig{
					{ID: "p1", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 1},
					{ID: "p1", Algorithm: "leaky_bucket", Limit: 10},
				},
			},
			wantSubstrs: []string{"p1", "duplicate", "leaky_bucket"},
		},
		{
			name: "token_bucket missing or invalid fields",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Policies: []config.PolicyConfig{
					{ID: "tb-bad", Algorithm: "token_bucket", Limit: 0, Per: "-1s", Burst: 0},
				},
			},
			wantSubstrs: []string{"tb-bad", "limit", "per", "burst"},
		},
		{
			name: "sliding_window missing or invalid fields",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Policies: []config.PolicyConfig{
					{ID: "sw-bad", Algorithm: "sliding_window", Limit: 0, Window: "0s"},
				},
			},
			wantSubstrs: []string{"sw-bad", "limit", "window"},
		},
		{
			name: "api key bad hash unknown policy and duplicate label without leaking hash",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Policies: []config.PolicyConfig{
					{ID: "free", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5},
				},
				APIKeys: []config.APIKeyConfig{
					{KeySHA256: validHashA, Policy: "free", Label: "client-1"},
					{KeySHA256: strings.ToUpper(validHashA), Policy: "missing-pol", Label: "client-1"},
					{KeySHA256: "short-or-bad-hex", Policy: "free", Label: ""},
					{KeySHA256: strings.Repeat("z", 64), Policy: "free", Label: "bad-hex"},
				},
			},
			wantSubstrs:   []string{"client-1", "duplicate", "missing-pol", "bad-hex", "valid hex", "label must not be empty"},
			forbidSubstrs: []string{validHashA, strings.ToUpper(validHashA)},
		},
		{
			name: "route references unknown policy",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Routes: []config.RouteConfig{
					{ID: "r1", PathPrefix: "/users", Pool: "users", Policy: "unknown-pol"},
				},
			},
			wantSubstrs: []string{"r1", "unknown-pol"},
		},
		{
			name: "unknown field in policy rejected by decoder",
			cfg: config.RoutesConfig{
				Pools: []config.PoolConfig{validPool},
				Policies: []config.PolicyConfig{
					{ID: "p1", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 1, Window: "1m"},
				},
			},
			wantSubstrs: []string{"p1", "window"},
		},
	}

	_ = validHashB
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			err := config.Validate(tc.cfg)
			if err == nil {
				t.Fatal("Validate() expected error, got nil")
			}
			msg := err.Error()
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q missing %q", msg, sub)
				}
			}
			for _, forbid := range tc.forbidSubstrs {
				if strings.Contains(msg, forbid) {
					t.Errorf("error %q leaked forbidden hash %q", msg, forbid)
				}
			}
		})
	}
}

func TestHealthCheckDecodeAndValidation(t *testing.T) {
	t.Run("omitted health_check uses defaults and enabled=true", func(t *testing.T) {
		res, err := config.ResolveHealthCheck(nil)
		if err != nil {
			t.Fatalf("ResolveHealthCheck(nil) error: %v", err)
		}
		if res != upstream.DefaultHealthCheckConfig() {
			t.Fatalf("got %+v, want %+v", res, upstream.DefaultHealthCheckConfig())
		}
	})

	t.Run("health_check object without enabled defaults enabled=true", func(t *testing.T) {
		cfg, err := config.DecodeRoutes(strings.NewReader(`{
  "pools": [{
    "name": "users",
    "instances": [{"url": "http://localhost:9001"}],
    "health_check": {"path": "/ready", "interval": "10s", "timeout": "3s", "unhealthy_threshold": 4, "healthy_threshold": 1}
  }],
  "routes": []
}`))
		if err != nil {
			t.Fatalf("DecodeRoutes error: %v", err)
		}
		res, err := config.ResolveHealthCheck(cfg.Pools[0].HealthCheck)
		if err != nil {
			t.Fatalf("ResolveHealthCheck error: %v", err)
		}
		if !res.Enabled || res.Path != "/ready" || res.Interval != 10*time.Second || res.Timeout != 3*time.Second || res.UnhealthyThreshold != 4 || res.HealthyThreshold != 1 {
			t.Fatalf("unexpected resolved health_check: %+v", res)
		}
	})

	t.Run("enabled=false disables health check", func(t *testing.T) {
		cfg, err := config.DecodeRoutes(strings.NewReader(`{
  "pools": [{
    "name": "users",
    "instances": [{"url": "http://localhost:9001"}],
    "health_check": {"enabled": false}
  }],
  "routes": []
}`))
		if err != nil {
			t.Fatalf("DecodeRoutes error: %v", err)
		}
		res, err := config.ResolveHealthCheck(cfg.Pools[0].HealthCheck)
		if err != nil {
			t.Fatalf("ResolveHealthCheck error: %v", err)
		}
		if res.Enabled {
			t.Fatal("expected Enabled=false")
		}
	})

	t.Run("unknown field inside health_check rejected", func(t *testing.T) {
		_, err := config.DecodeRoutes(strings.NewReader(`{
  "pools": [{
    "name": "users",
    "instances": [{"url": "http://localhost:9001"}],
    "health_check": {"unknown_key": 1}
  }],
  "routes": []
}`))
		if err == nil {
			t.Fatal("expected error for unknown field in health_check")
		}
	})

	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }

	badCases := []struct {
		name        string
		hc          *config.HealthCheckConfig
		wantSubstrs []string
	}{
		{
			name:        "bad path without leading slash",
			hc:          &config.HealthCheckConfig{Path: strPtr("healthz")},
			wantSubstrs: []string{"path"},
		},
		{
			name:        "zero interval",
			hc:          &config.HealthCheckConfig{Interval: strPtr("0s")},
			wantSubstrs: []string{"interval"},
		},
		{
			name:        "negative interval",
			hc:          &config.HealthCheckConfig{Interval: strPtr("-5s")},
			wantSubstrs: []string{"interval"},
		},
		{
			name:        "invalid interval syntax",
			hc:          &config.HealthCheckConfig{Interval: strPtr("soon")},
			wantSubstrs: []string{"interval"},
		},
		{
			name:        "zero timeout",
			hc:          &config.HealthCheckConfig{Timeout: strPtr("0s")},
			wantSubstrs: []string{"timeout"},
		},
		{
			name:        "timeout equal to interval",
			hc:          &config.HealthCheckConfig{Interval: strPtr("5s"), Timeout: strPtr("5s")},
			wantSubstrs: []string{"timeout", "interval"},
		},
		{
			name:        "timeout greater than interval",
			hc:          &config.HealthCheckConfig{Interval: strPtr("2s"), Timeout: strPtr("3s")},
			wantSubstrs: []string{"timeout", "interval"},
		},
		{
			name:        "unhealthy_threshold below 1",
			hc:          &config.HealthCheckConfig{UnhealthyThreshold: intPtr(0)},
			wantSubstrs: []string{"unhealthy_threshold"},
		},
		{
			name:        "healthy_threshold below 1",
			hc:          &config.HealthCheckConfig{HealthyThreshold: intPtr(-1)},
			wantSubstrs: []string{"healthy_threshold"},
		},
		{
			name: "multiple health_check errors aggregated",
			hc: &config.HealthCheckConfig{
				Path:               strPtr("bad"),
				Interval:           strPtr("0s"),
				Timeout:            strPtr("-1s"),
				UnhealthyThreshold: intPtr(0),
				HealthyThreshold:   intPtr(0),
			},
			wantSubstrs: []string{"path", "interval", "timeout", "unhealthy_threshold", "healthy_threshold"},
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.RoutesConfig{
				Pools: []config.PoolConfig{
					{
						Name:        "users",
						Instances:   []config.InstanceConfig{{URL: "http://localhost:9001"}},
						HealthCheck: tc.hc,
					},
				},
			}
			err := config.Validate(cfg)
			if err == nil {
				t.Fatal("Validate() expected error, got nil")
			}
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error %q missing %q", err.Error(), sub)
				}
			}
		})
	}
}

func TestPolicyIDFormatValidation(t *testing.T) {
	validIDs := []string{"a", "free", "pro_tier-1", strings.Repeat("a", 64)}
	for _, id := range validIDs {
		t.Run("valid_"+id, func(t *testing.T) {
			cfg := config.RoutesConfig{
				Policies: []config.PolicyConfig{
					{
						ID:        id,
						Algorithm: "sliding_window",
						Limit:     10,
						Window:    "1m",
					},
				},
			}
			if err := config.Validate(cfg); err != nil {
				t.Fatalf("Validate() unexpected error for id %q: %v", id, err)
			}
		})
	}

	invalidIDs := []string{"Upper", "-leading", "_leading", "bad:char", "has space", strings.Repeat("a", 65)}
	for _, id := range invalidIDs {
		t.Run("invalid_"+id, func(t *testing.T) {
			cfg := config.RoutesConfig{
				Policies: []config.PolicyConfig{
					{
						ID:        id,
						Algorithm: "sliding_window",
						Limit:     10,
						Window:    "1m",
					},
				},
			}
			err := config.Validate(cfg)
			if err == nil {
				t.Fatalf("Validate() expected error for id %q, got nil", id)
			}
			if !strings.Contains(err.Error(), "id") {
				t.Errorf("error %q should mention id", err.Error())
			}
		})
	}
}

func TestPolicyFailureModeValidation(t *testing.T) {
	validCases := []config.PolicyConfig{
		{ID: "p1", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: ""},
		{ID: "p2", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeFailClosed},
		{ID: "p3", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeFailOpen},
		{ID: "p4", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeBoundedLocal},
		{ID: "p5", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeLease},
		{ID: "p6", Algorithm: "sliding_window", Limit: 10, Window: "1s", FailureMode: config.FailureModeBoundedLocal},
	}
	for _, pol := range validCases {
		if err := config.Validate(config.RoutesConfig{Policies: []config.PolicyConfig{pol}}); err != nil {
			t.Fatalf("unexpected error for %+v: %v", pol, err)
		}
	}

	// Unknown mode rejected; lease on sliding_window rejected.
	for _, bad := range []config.PolicyConfig{
		{ID: "bad1", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: "ignore"},
		{ID: "bad2", Algorithm: "sliding_window", Limit: 10, Window: "1s", FailureMode: config.FailureModeLease},
	} {
		err := config.Validate(config.RoutesConfig{Policies: []config.PolicyConfig{bad}})
		if err == nil || !strings.Contains(err.Error(), "failure_mode") {
			t.Fatalf("expected failure_mode error for %+v, got %v", bad, err)
		}
	}
}

func TestPoolCircuitBreakerAndRetryValidation(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	floatPtr := func(f float64) *float64 { return &f }
	int64Ptr := func(i int64) *int64 { return &i }
	boolPtr := func(b bool) *bool { return &b }

	// Valid pool with custom breaker + retry succeeds.
	validPool := config.PoolConfig{
		Name:      "p1",
		Instances: []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
		CircuitBreaker: &config.CircuitBreakerConfig{
			Enabled:             boolPtr(true),
			Window:              strPtr("5s"),
			MinRequests:         intPtr(10),
			FailureRatio:        floatPtr(0.5),
			OpenTimeout:         strPtr("2s"),
			MaxOpenTimeout:      strPtr("10s"),
			HalfOpenMaxRequests: intPtr(2),
			HalfOpenSuccesses:   intPtr(3),
			FailureStatuses:     []int{500, 502, 503},
		},
		Retry: &config.RetryConfig{
			Enabled:            boolPtr(true),
			MaxAttempts:        intPtr(3),
			BackoffBase:        strPtr("10ms"),
			BackoffMax:         strPtr("100ms"),
			BudgetRatio:        floatPtr(0.2),
			BudgetMinPerSecond: intPtr(2),
			Methods:            []string{"GET", "HEAD", "OPTIONS", "PUT", "DELETE"},
			Statuses:           []int{502, 503},
			MaxRetryBodyBytes:  int64Ptr(4096),
		},
	}
	if err := config.Validate(config.RoutesConfig{Pools: []config.PoolConfig{validPool}}); err != nil {
		t.Fatalf("valid resilience pool failed validation: %v", err)
	}

	// POST and PATCH must be rejected with an explanation.
	for _, m := range []string{"POST", "PATCH"} {
		bad := validPool
		bad.Retry = &config.RetryConfig{Methods: []string{m}}
		err := config.Validate(config.RoutesConfig{Pools: []config.PoolConfig{bad}})
		if err == nil || !strings.Contains(err.Error(), m) || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("method %s expected explanatory rejection, got %v", m, err)
		}
	}

	// Pool > 64 instances rejected (uint64 exclusion bitmask limit).
	manyInst := make([]config.InstanceConfig, 65)
	for i := range manyInst {
		manyInst[i] = config.InstanceConfig{URL: fmt.Sprintf("http://127.0.0.1:%d", 9000+i)}
	}
	errTooMany := config.Validate(config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "big", Instances: manyInst}},
	})
	if errTooMany == nil || !strings.Contains(errTooMany.Error(), "64") {
		t.Fatalf("expected 64-instance cap error, got %v", errTooMany)
	}

	// Numeric bounds check.
	badCases := []struct {
		name string
		cb   *config.CircuitBreakerConfig
		rt   *config.RetryConfig
	}{
		{"cb_min_req_0", &config.CircuitBreakerConfig{MinRequests: intPtr(0)}, nil},
		{"cb_ratio_gt_1", &config.CircuitBreakerConfig{FailureRatio: floatPtr(1.5)}, nil},
		{"cb_open_gt_max", &config.CircuitBreakerConfig{OpenTimeout: strPtr("20s"), MaxOpenTimeout: strPtr("5s")}, nil},
		{"cb_bad_status", &config.CircuitBreakerConfig{FailureStatuses: []int{999}}, nil},
		{"retry_max_attempts_5", nil, &config.RetryConfig{MaxAttempts: intPtr(5)}},
		{"retry_backoff_inverted", nil, &config.RetryConfig{BackoffBase: strPtr("50ms"), BackoffMax: strPtr("10ms")}},
		{"retry_budget_gt_1", nil, &config.RetryConfig{BudgetRatio: floatPtr(1.2)}},
		{"retry_lowercase_method", nil, &config.RetryConfig{Methods: []string{"get"}}},
		{"retry_body_gt_1mib", nil, &config.RetryConfig{MaxRetryBodyBytes: int64Ptr((1 << 20) + 1)}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPool
			p.CircuitBreaker = tc.cb
			p.Retry = tc.rt
			if err := config.Validate(config.RoutesConfig{Pools: []config.PoolConfig{p}}); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidateRoutesOverloadAndTimeoutsCrossCheck(t *testing.T) {
	strPtr := func(s string) *string { return &s }
	intPtr := func(i int) *int { return &i }
	raw := `{
		"pools": [{
			"name": "p1",
			"instances": [{"url": "http://127.0.0.1:9001"}],
			"header_timeout": "4s",
			"max_concurrent": 50,
			"queue_size": 10,
			"queue_timeout": "25ms"
		}],
		"routes": [{
			"id": "r1",
			"path_prefix": "/",
			"pool": "p1",
			"timeout": "15s"
		}]
	}`
	cfg, err := config.DecodeRoutes(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("DecodeRoutes failed: %v", err)
	}

	limitsOK := config.RouteValidationLimits{
		WriteTimeout:         20 * time.Second,
		HeaderTimeoutCeiling: 5 * time.Second,
	}
	if err := config.ValidateWithLimits(cfg, limitsOK); err != nil {
		t.Fatalf("ValidateWithLimits unexpected error: %v", err)
	}

	// Cross-checks fail if route timeout >= WriteTimeout or header_timeout > ceiling.
	limitsTooSmall := config.RouteValidationLimits{
		WriteTimeout:         15 * time.Second, // route timeout 15s is NOT < WriteTimeout 15s
		HeaderTimeoutCeiling: 3 * time.Second,  // header_timeout 4s > 3s ceiling
	}
	err = config.ValidateWithLimits(cfg, limitsTooSmall)
	if err == nil {
		t.Fatal("expected cross-check validation error")
	}
	for _, want := range []string{"WRITE_TIMEOUT", "UPSTREAM_RESPONSE_HEADER_TIMEOUT"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err.Error(), want)
		}
	}

	// Negative / bad fields aggregate together.
	badCfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{
			Name:          "p1",
			Instances:     []config.InstanceConfig{{URL: "http://127.0.0.1:9001"}},
			HeaderTimeout: strPtr("0s"),
			MaxConcurrent: intPtr(-1),
			QueueSize:     intPtr(5),
			QueueTimeout:  strPtr("0s"),
		}},
		Routes: []config.RouteConfig{{
			ID:         "r1",
			PathPrefix: "/",
			Pool:       "p1",
			Timeout:    strPtr("-5s"),
		}},
	}
	aggErr := config.ValidateWithLimits(badCfg, limitsOK)
	if aggErr == nil {
		t.Fatal("expected aggregated validation errors")
	}
	for _, want := range []string{"header_timeout", "max_concurrent", "queue_timeout", "timeout"} {
		if !strings.Contains(aggErr.Error(), want) {
			t.Errorf("error %q missing %q", aggErr.Error(), want)
		}
	}

	// Unknown JSON field still rejected.
	if _, err := config.DecodeRoutes(strings.NewReader(`{"pools":[],"routes":[{"id":"r","path_prefix":"/","pool":"p","unknown_field":1}]}`)); err == nil {
		t.Fatal("expected DisallowUnknownFields to reject unknown route field")
	}
}
