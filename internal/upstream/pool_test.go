package upstream_test

import (
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

func TestParseInstanceURL(t *testing.T) {
	valid := []string{
		"http://localhost:9001",
		"https://backend.internal:8443",
		"http://127.0.0.1",
		"https://[::1]:9443",
	}
	for _, raw := range valid {
		t.Run("valid_"+raw, func(t *testing.T) {
			u, err := upstream.ParseInstanceURL(raw)
			if err != nil {
				t.Fatalf("ParseInstanceURL(%q) unexpected error: %v", raw, err)
			}
			if u == nil {
				t.Fatalf("ParseInstanceURL(%q) returned nil URL", raw)
			}
		})
	}

	invalid := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"relative", "/api"},
		{"ftp scheme", "ftp://localhost:21"},
		{"missing host", "http://:9001"},
		{"out of range port", "http://localhost:70000"},
		{"userinfo", "http://user:pass@localhost:9001"},
		{"with path", "http://localhost:9001/api"},
		{"with root slash path", "http://localhost:9001/"},
		{"with query", "http://localhost:9001?a=1"},
		{"with trailing question", "http://localhost:9001?"},
		{"with fragment", "http://localhost:9001#frag"},
		{"with trailing hash", "http://localhost:9001#"},
	}

	for _, tc := range invalid {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			if _, err := upstream.ParseInstanceURL(tc.raw); err == nil {
				t.Fatalf("ParseInstanceURL(%q) expected error, got nil", tc.raw)
			}
		})
	}
}

func TestNewPool(t *testing.T) {
	t.Run("valid pool initializes optimistic healthy instances", func(t *testing.T) {
		p, err := upstream.NewPool(
			"users",
			[]string{"http://localhost:9001", "http://localhost:9002"},
			upstream.DefaultHealthCheckConfig(),
		)
		if err != nil {
			t.Fatalf("NewPool unexpected error: %v", err)
		}
		if len(p.Instances) != 2 {
			t.Fatalf("len(Instances) = %d, want 2", len(p.Instances))
		}
		for i, inst := range p.Instances {
			if !inst.IsHealthy() {
				t.Fatalf("instance[%d] expected initial optimistic healthy=true", i)
			}
		}
		if p.Pick().URL.String() != "http://localhost:9001" {
			t.Fatalf("first Pick() = %q, want http://localhost:9001", p.Pick().URL.String())
		}
		if p.Pick().URL.String() != "http://localhost:9002" {
			t.Fatalf("second Pick() = %q, want http://localhost:9002", p.Pick().URL.String())
		}
	})

	t.Run("rejects empty name empty instances and duplicates together", func(t *testing.T) {
		if _, err := upstream.NewPool("", nil, upstream.DefaultHealthCheckConfig()); err == nil {
			t.Fatal("expected error for empty pool name and 0 instances")
		}
		_, err := upstream.NewPool(
			"users",
			[]string{"http://localhost:9001", "HTTP://LOCALHOST:9001"},
			upstream.DefaultHealthCheckConfig(),
		)
		if err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("expected duplicate error, got %v", err)
		}
	})
}
