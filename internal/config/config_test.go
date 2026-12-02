package config_test

import (
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
)

func mapGetenv(env map[string]string) func(string) string {
	return func(key string) string {
		return env[key]
	}
}

func defaultValidConfig(routesFile string) config.Config {
	return config.Config{
		RoutesFile:     routesFile,
		LimiterMaxKeys: 100_000,
		Server: config.ServerConfig{
			ListenAddr:        ":8080",
			ShutdownTimeout:   15 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       120 * time.Second,
			RequestTimeout:    30 * time.Second,
		},
		Proxy: config.ProxyConfig{
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
			IdleConnTimeout:       90 * time.Second,
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   128,
		},
		Log: config.LogConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

func TestLoadValid(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want config.Config
	}{
		{
			name: "defaults with required routes file",
			env: map[string]string{
				"GATEWAY_ROUTES_FILE": "configs/gateway.example.json",
			},
			want: defaultValidConfig("configs/gateway.example.json"),
		},
		{
			name: "override listen addr",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "127.0.0.1:9090",
				"GATEWAY_ROUTES_FILE": "/etc/gateway/routes.json",
			},
			want: func() config.Config {
				c := defaultValidConfig("/etc/gateway/routes.json")
				c.Server.ListenAddr = "127.0.0.1:9090"
				return c
			}(),
		},
		{
			name: "override ipv6 and boundary port 65535",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "[::1]:65535",
				"GATEWAY_ROUTES_FILE": "routes.json",
			},
			want: func() config.Config {
				c := defaultValidConfig("routes.json")
				c.Server.ListenAddr = "[::1]:65535"
				return c
			}(),
		},
		{
			name: "override boundary port 0",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "127.0.0.1:0",
				"GATEWAY_ROUTES_FILE": "routes.json",
			},
			want: func() config.Config {
				c := defaultValidConfig("routes.json")
				c.Server.ListenAddr = "127.0.0.1:0"
				return c
			}(),
		},
		{
			name: "override all fields",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":                      "0.0.0.0:8443",
				"GATEWAY_ROUTES_FILE":                      "prod-routes.json",
				"GATEWAY_TRUSTED_PROXIES":                  "10.0.0.0/8, 192.168.0.0/16",
				"GATEWAY_LIMITER_MAX_KEYS":                 "50000",
				"GATEWAY_SHUTDOWN_TIMEOUT":                 "20s",
				"GATEWAY_READ_HEADER_TIMEOUT":              "2s",
				"GATEWAY_READ_TIMEOUT":                     "10s",
				"GATEWAY_WRITE_TIMEOUT":                    "45s",
				"GATEWAY_IDLE_TIMEOUT":                     "90s",
				"GATEWAY_REQUEST_TIMEOUT":                  "15s",
				"GATEWAY_UPSTREAM_DIAL_TIMEOUT":            "3s",
				"GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT":   "4s",
				"GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT": "8s",
				"GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT":       "60s",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS":          "256",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "64",
				"GATEWAY_LOG_LEVEL":                        "debug",
				"GATEWAY_LOG_FORMAT":                       "text",
			},
			want: config.Config{
				RoutesFile: "prod-routes.json",
				TrustedProxies: []netip.Prefix{
					netip.MustParsePrefix("10.0.0.0/8"),
					netip.MustParsePrefix("192.168.0.0/16"),
				},
				LimiterMaxKeys: 50_000,
				Server: config.ServerConfig{
					ListenAddr:        "0.0.0.0:8443",
					ShutdownTimeout:   20 * time.Second,
					ReadHeaderTimeout: 2 * time.Second,
					ReadTimeout:       10 * time.Second,
					WriteTimeout:      45 * time.Second,
					IdleTimeout:       90 * time.Second,
					RequestTimeout:    15 * time.Second,
				},
				Proxy: config.ProxyConfig{
					DialTimeout:           3 * time.Second,
					TLSHandshakeTimeout:   4 * time.Second,
					ResponseHeaderTimeout: 8 * time.Second,
					IdleConnTimeout:       60 * time.Second,
					MaxIdleConns:          256,
					MaxIdleConnsPerHost:   64,
				},
				Log: config.LogConfig{
					Level:  "debug",
					Format: "text",
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := config.Load(mapGetenv(tc.env))
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Load() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadInvalid(t *testing.T) {
	base := func(overrides map[string]string) map[string]string {
		m := map[string]string{
			"GATEWAY_ROUTES_FILE": "routes.json",
		}
		for k, v := range overrides {
			m[k] = v
		}
		return m
	}

	tests := []struct {
		name        string
		env         map[string]string
		wantSubstrs []string
	}{
		{
			name:        "missing routes file",
			env:         map[string]string{},
			wantSubstrs: []string{"GATEWAY_ROUTES_FILE"},
		},
		{
			name:        "blank routes file",
			env:         map[string]string{"GATEWAY_ROUTES_FILE": "   "},
			wantSubstrs: []string{"GATEWAY_ROUTES_FILE"},
		},
		{
			name:        "invalid log level",
			env:         base(map[string]string{"GATEWAY_LOG_LEVEL": "banana"}),
			wantSubstrs: []string{"GATEWAY_LOG_LEVEL", "banana"},
		},
		{
			name:        "invalid log format",
			env:         base(map[string]string{"GATEWAY_LOG_FORMAT": "xml"}),
			wantSubstrs: []string{"GATEWAY_LOG_FORMAT", "xml"},
		},
		{
			name:        "malformed duration",
			env:         base(map[string]string{"GATEWAY_SHUTDOWN_TIMEOUT": "forever"}),
			wantSubstrs: []string{"GATEWAY_SHUTDOWN_TIMEOUT", "forever"},
		},
		{
			name:        "zero duration",
			env:         base(map[string]string{"GATEWAY_READ_HEADER_TIMEOUT": "0s"}),
			wantSubstrs: []string{"GATEWAY_READ_HEADER_TIMEOUT", "0s"},
		},
		{
			name:        "negative duration",
			env:         base(map[string]string{"GATEWAY_UPSTREAM_DIAL_TIMEOUT": "-5s"}),
			wantSubstrs: []string{"GATEWAY_UPSTREAM_DIAL_TIMEOUT", "-5s"},
		},
		{
			name:        "non-integer max idle conns",
			env:         base(map[string]string{"GATEWAY_UPSTREAM_MAX_IDLE_CONNS": "many"}),
			wantSubstrs: []string{"GATEWAY_UPSTREAM_MAX_IDLE_CONNS", "many"},
		},
		{
			name:        "zero max idle conns per host",
			env:         base(map[string]string{"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "0"}),
			wantSubstrs: []string{"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST", "0"},
		},
		{
			name: "write timeout equal to request timeout",
			env: base(map[string]string{
				"GATEWAY_WRITE_TIMEOUT":   "30s",
				"GATEWAY_REQUEST_TIMEOUT": "30s",
			}),
			wantSubstrs: []string{"GATEWAY_WRITE_TIMEOUT", "GATEWAY_REQUEST_TIMEOUT"},
		},
		{
			name: "write timeout less than request timeout",
			env: base(map[string]string{
				"GATEWAY_WRITE_TIMEOUT":   "10s",
				"GATEWAY_REQUEST_TIMEOUT": "20s",
			}),
			wantSubstrs: []string{"GATEWAY_WRITE_TIMEOUT", "10s", "GATEWAY_REQUEST_TIMEOUT", "20s"},
		},
		{
			name:        "malformed listen addr missing port",
			env:         base(map[string]string{"GATEWAY_LISTEN_ADDR": "8080"}),
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", "8080"},
		},
		{
			name:        "out-of-range port",
			env:         base(map[string]string{"GATEWAY_LISTEN_ADDR": ":65536"}),
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", ":65536"},
		},
		{
			name:        "invalid trusted proxies cidr",
			env:         base(map[string]string{"GATEWAY_TRUSTED_PROXIES": "10.0.0.1"}),
			wantSubstrs: []string{"GATEWAY_TRUSTED_PROXIES", "10.0.0.1"},
		},
		{
			name:        "zero limiter max keys",
			env:         base(map[string]string{"GATEWAY_LIMITER_MAX_KEYS": "0"}),
			wantSubstrs: []string{"GATEWAY_LIMITER_MAX_KEYS", "0"},
		},
		{
			name: "multiple errors reported together",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":                      ":70000",
				"GATEWAY_SHUTDOWN_TIMEOUT":                 "-1s",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "-2",
				"GATEWAY_LOG_LEVEL":                        "trace",
				"GATEWAY_LOG_FORMAT":                       "yaml",
			},
			wantSubstrs: []string{
				"GATEWAY_LISTEN_ADDR", ":70000",
				"GATEWAY_ROUTES_FILE",
				"GATEWAY_SHUTDOWN_TIMEOUT", "-1s",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST", "-2",
				"GATEWAY_LOG_LEVEL", "trace",
				"GATEWAY_LOG_FORMAT", "yaml",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Load(mapGetenv(tc.env))
			if err == nil {
				t.Fatal("Load() expected error, got nil")
			}

			msg := err.Error()
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(msg, sub) {
					t.Errorf("error %q does not contain %q", msg, sub)
				}
			}
		})
	}
}

func TestLoadNilGetenvFailsMissingRoutesFile(t *testing.T) {
	_, err := config.Load(nil)
	if err == nil {
		t.Fatal("Load(nil) expected error for missing GATEWAY_ROUTES_FILE, got nil")
	}
	if !strings.Contains(err.Error(), "GATEWAY_ROUTES_FILE") {
		t.Fatalf("error %q does not mention GATEWAY_ROUTES_FILE", err.Error())
	}
}
