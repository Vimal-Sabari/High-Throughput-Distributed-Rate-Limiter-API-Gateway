package config_test

import (
	"net/url"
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

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("url.Parse(%q) unexpected error: %v", raw, err)
	}
	return u
}

func defaultValidConfig(t *testing.T, upstream string) config.Config {
	t.Helper()
	return config.Config{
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
			UpstreamURL:           mustParseURL(t, upstream),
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
		want func(t *testing.T) config.Config
	}{
		{
			name: "defaults with required upstream URL",
			env: map[string]string{
				"GATEWAY_UPSTREAM_URL": "http://localhost:9000",
			},
			want: func(t *testing.T) config.Config {
				return defaultValidConfig(t, "http://localhost:9000")
			},
		},
		{
			name: "override listen addr and https upstream",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":  "127.0.0.1:9090",
				"GATEWAY_UPSTREAM_URL": "https://api.example.com:8443/v1",
			},
			want: func(t *testing.T) config.Config {
				c := defaultValidConfig(t, "https://api.example.com:8443/v1")
				c.Server.ListenAddr = "127.0.0.1:9090"
				return c
			},
		},
		{
			name: "override ipv6 and boundary port 65535",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":  "[::1]:65535",
				"GATEWAY_UPSTREAM_URL": "http://localhost:9000",
			},
			want: func(t *testing.T) config.Config {
				c := defaultValidConfig(t, "http://localhost:9000")
				c.Server.ListenAddr = "[::1]:65535"
				return c
			},
		},
		{
			name: "override boundary port 0",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":  "127.0.0.1:0",
				"GATEWAY_UPSTREAM_URL": "http://localhost:9000",
			},
			want: func(t *testing.T) config.Config {
				c := defaultValidConfig(t, "http://localhost:9000")
				c.Server.ListenAddr = "127.0.0.1:0"
				return c
			},
		},
		{
			name: "override all fields",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":                      "0.0.0.0:8443",
				"GATEWAY_SHUTDOWN_TIMEOUT":                 "20s",
				"GATEWAY_READ_HEADER_TIMEOUT":              "2s",
				"GATEWAY_READ_TIMEOUT":                     "10s",
				"GATEWAY_WRITE_TIMEOUT":                    "45s",
				"GATEWAY_IDLE_TIMEOUT":                     "90s",
				"GATEWAY_REQUEST_TIMEOUT":                  "15s",
				"GATEWAY_UPSTREAM_URL":                     "https://backend.internal:9443",
				"GATEWAY_UPSTREAM_DIAL_TIMEOUT":            "3s",
				"GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT":   "4s",
				"GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT": "8s",
				"GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT":       "60s",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS":          "256",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "64",
				"GATEWAY_LOG_LEVEL":                        "debug",
				"GATEWAY_LOG_FORMAT":                       "text",
			},
			want: func(t *testing.T) config.Config {
				return config.Config{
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
						UpstreamURL:           mustParseURL(t, "https://backend.internal:9443"),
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
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := config.Load(mapGetenv(tc.env))
			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			want := tc.want(t)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("Load() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestLoadInvalid(t *testing.T) {
	base := func(overrides map[string]string) map[string]string {
		m := map[string]string{
			"GATEWAY_UPSTREAM_URL": "http://localhost:9000",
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
			name:        "missing upstream url",
			env:         map[string]string{},
			wantSubstrs: []string{"GATEWAY_UPSTREAM_URL"},
		},
		{
			name: "relative upstream url",
			env: map[string]string{
				"GATEWAY_UPSTREAM_URL": "/relative/path",
			},
			wantSubstrs: []string{"GATEWAY_UPSTREAM_URL", "/relative/path"},
		},
		{
			name: "non-http upstream scheme",
			env: map[string]string{
				"GATEWAY_UPSTREAM_URL": "ftp://localhost:9000",
			},
			wantSubstrs: []string{"GATEWAY_UPSTREAM_URL", "ftp://localhost:9000"},
		},
		{
			name: "upstream url missing host",
			env: map[string]string{
				"GATEWAY_UPSTREAM_URL": "http://:9000",
			},
			wantSubstrs: []string{"GATEWAY_UPSTREAM_URL", "http://:9000"},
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
			name: "multiple errors reported together",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":                      ":70000",
				"GATEWAY_SHUTDOWN_TIMEOUT":                 "-1s",
				"GATEWAY_UPSTREAM_URL":                     "not-a-url",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "-2",
				"GATEWAY_LOG_LEVEL":                        "trace",
				"GATEWAY_LOG_FORMAT":                       "yaml",
			},
			wantSubstrs: []string{
				"GATEWAY_LISTEN_ADDR", ":70000",
				"GATEWAY_SHUTDOWN_TIMEOUT", "-1s",
				"GATEWAY_UPSTREAM_URL", "not-a-url",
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

func TestLoadNilGetenvFailsMissingUpstream(t *testing.T) {
	_, err := config.Load(nil)
	if err == nil {
		t.Fatal("Load(nil) expected error for missing GATEWAY_UPSTREAM_URL, got nil")
	}
	if !strings.Contains(err.Error(), "GATEWAY_UPSTREAM_URL") {
		t.Fatalf("error %q does not mention GATEWAY_UPSTREAM_URL", err.Error())
	}
}
