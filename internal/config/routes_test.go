package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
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
