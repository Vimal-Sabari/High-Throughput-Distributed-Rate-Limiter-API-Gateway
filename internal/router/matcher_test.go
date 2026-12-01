package router_test

import (
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

func TestMatcherTable(t *testing.T) {
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "catchall-pool", Instances: []config.InstanceConfig{{URL: "http://localhost:9000"}}},
			{Name: "api-pool", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}},
			{Name: "api-v2-pool", Instances: []config.InstanceConfig{{URL: "http://localhost:9002"}}},
			{Name: "host-pool", Instances: []config.InstanceConfig{{URL: "http://localhost:9003"}}},
			{Name: "b-pool", Instances: []config.InstanceConfig{{URL: "http://localhost:9004"}}},
		},
		Routes: []config.RouteConfig{
			{ID: "catchall", PathPrefix: "/", Pool: "catchall-pool"},
			{ID: "api", PathPrefix: "/api", Pool: "api-pool"},
			{ID: "api-v2", PathPrefix: "/api/v2", Pool: "api-v2-pool"},
			{ID: "b-route", PathPrefix: "/b", Pool: "b-pool"},
			{ID: "host-api", Host: "api.example.com", PathPrefix: "/api", Pool: "host-pool"},
		},
	}

	snap, err := router.BuildSnapshot(cfg)
	if err != nil {
		t.Fatalf("BuildSnapshot unexpected error: %v", err)
	}

	tests := []struct {
		name            string
		host            string
		path            string
		wantRoute       string
		wantCleanedPath string
		wantMatch       bool
	}{
		{
			name:            "host-specific beats host-less even with longer hostless prefix",
			host:            "api.example.com",
			path:            "/api/v2/users",
			wantRoute:       "host-api",
			wantCleanedPath: "/api/v2/users",
			wantMatch:       true,
		},
		{
			name:            "uppercase host with port normalized",
			host:            "API.EXAMPLE.COM:8080",
			path:            "/api/items",
			wantRoute:       "host-api",
			wantCleanedPath: "/api/items",
			wantMatch:       true,
		},
		{
			name:            "longest prefix wins in host-less tier",
			host:            "other.example.com",
			path:            "/api/v2/orders",
			wantRoute:       "api-v2",
			wantCleanedPath: "/api/v2/orders",
			wantMatch:       true,
		},
		{
			name:            "exact segment match",
			host:            "",
			path:            "/api",
			wantRoute:       "api",
			wantCleanedPath: "/api",
			wantMatch:       true,
		},
		{
			name:            "trailing slash normalized and matched",
			host:            "",
			path:            "/api/",
			wantRoute:       "api",
			wantCleanedPath: "/api",
			wantMatch:       true,
		},
		{
			name:            "segment boundary rejects /apix and falls back to catch-all",
			host:            "",
			path:            "/apix",
			wantRoute:       "catchall",
			wantCleanedPath: "/apix",
			wantMatch:       true,
		},
		{
			name:            "path traversal normalized before matching",
			host:            "",
			path:            "/api/../b/sub",
			wantRoute:       "b-route",
			wantCleanedPath: "/b/sub",
			wantMatch:       true,
		},
		{
			name:            "empty path normalizes to root",
			host:            "",
			path:            "",
			wantRoute:       "catchall",
			wantCleanedPath: "/",
			wantMatch:       true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m, ok := snap.Matcher.Match(tc.host, tc.path)
			if ok != tc.wantMatch {
				t.Fatalf("Match(%q, %q) ok = %v, want %v", tc.host, tc.path, ok, tc.wantMatch)
			}
			if !ok {
				return
			}
			if m.RouteID != tc.wantRoute {
				t.Errorf("RouteID = %q, want %q", m.RouteID, tc.wantRoute)
			}
			if m.CleanedPath != tc.wantCleanedPath {
				t.Errorf("CleanedPath = %q, want %q", m.CleanedPath, tc.wantCleanedPath)
			}
		})
	}
}

func TestMatcherNoCatchAllReturnsFalse(t *testing.T) {
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "users", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}},
		},
		Routes: []config.RouteConfig{
			{ID: "users", PathPrefix: "/users", Pool: "users"},
		},
	}

	snap, err := router.BuildSnapshot(cfg)
	if err != nil {
		t.Fatalf("BuildSnapshot unexpected error: %v", err)
	}

	if _, ok := snap.Matcher.Match("", "/orders"); ok {
		t.Fatal("expected /orders not to match")
	}
	if _, ok := snap.Matcher.Match("", "/usersx"); ok {
		t.Fatal("expected /usersx not to match /users on segment boundary")
	}
}
