package config_test

import (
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

func TestLoadValid(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want config.Config
	}{
		{
			name: "defaults when env is empty",
			env:  map[string]string{},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      ":8080",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "info",
					Format: "json",
				},
			},
		},
		{
			name: "override listen addr",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "127.0.0.1:9090",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      "127.0.0.1:9090",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "info",
					Format: "json",
				},
			},
		},
		{
			name: "override ipv6 and boundary port 65535",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "[::1]:65535",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      "[::1]:65535",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "info",
					Format: "json",
				},
			},
		},
		{
			name: "override boundary port 0",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "127.0.0.1:0",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      "127.0.0.1:0",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "info",
					Format: "json",
				},
			},
		},
		{
			name: "override shutdown timeout",
			env: map[string]string{
				"GATEWAY_SHUTDOWN_TIMEOUT": "30s",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      ":8080",
					ShutdownTimeout: 30 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "info",
					Format: "json",
				},
			},
		},
		{
			name: "override log level debug",
			env: map[string]string{
				"GATEWAY_LOG_LEVEL": "debug",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      ":8080",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "debug",
					Format: "json",
				},
			},
		},
		{
			name: "override log level warn and format text",
			env: map[string]string{
				"GATEWAY_LOG_LEVEL":  "warn",
				"GATEWAY_LOG_FORMAT": "text",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      ":8080",
					ShutdownTimeout: 15 * time.Second,
				},
				Log: config.LogConfig{
					Level:  "warn",
					Format: "text",
				},
			},
		},
		{
			name: "override all fields",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":      "0.0.0.0:8443",
				"GATEWAY_SHUTDOWN_TIMEOUT": "2m",
				"GATEWAY_LOG_LEVEL":        "error",
				"GATEWAY_LOG_FORMAT":       "text",
			},
			want: config.Config{
				Server: config.ServerConfig{
					ListenAddr:      "0.0.0.0:8443",
					ShutdownTimeout: 2 * time.Minute,
				},
				Log: config.LogConfig{
					Level:  "error",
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
			if got != tc.want {
				t.Fatalf("Load() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestLoadInvalid(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantSubstrs []string
	}{
		{
			name: "invalid log level",
			env: map[string]string{
				"GATEWAY_LOG_LEVEL": "banana",
			},
			wantSubstrs: []string{"GATEWAY_LOG_LEVEL", "banana"},
		},
		{
			name: "invalid log format",
			env: map[string]string{
				"GATEWAY_LOG_FORMAT": "xml",
			},
			wantSubstrs: []string{"GATEWAY_LOG_FORMAT", "xml"},
		},
		{
			name: "malformed duration",
			env: map[string]string{
				"GATEWAY_SHUTDOWN_TIMEOUT": "forever",
			},
			wantSubstrs: []string{"GATEWAY_SHUTDOWN_TIMEOUT", "forever"},
		},
		{
			name: "zero duration",
			env: map[string]string{
				"GATEWAY_SHUTDOWN_TIMEOUT": "0s",
			},
			wantSubstrs: []string{"GATEWAY_SHUTDOWN_TIMEOUT", "0s"},
		},
		{
			name: "negative duration",
			env: map[string]string{
				"GATEWAY_SHUTDOWN_TIMEOUT": "-5s",
			},
			wantSubstrs: []string{"GATEWAY_SHUTDOWN_TIMEOUT", "-5s"},
		},
		{
			name: "malformed listen addr missing port",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": "8080",
			},
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", "8080"},
		},
		{
			name: "malformed listen addr non-numeric port",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": ":http",
			},
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", ":http"},
		},
		{
			name: "malformed listen addr signed port",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": ":+80",
			},
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", ":+80"},
		},
		{
			name: "out-of-range port",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR": ":65536",
			},
			wantSubstrs: []string{"GATEWAY_LISTEN_ADDR", ":65536"},
		},
		{
			name: "multiple errors reported together",
			env: map[string]string{
				"GATEWAY_LISTEN_ADDR":      ":70000",
				"GATEWAY_SHUTDOWN_TIMEOUT": "-1s",
				"GATEWAY_LOG_LEVEL":        "trace",
				"GATEWAY_LOG_FORMAT":       "yaml",
			},
			wantSubstrs: []string{
				"GATEWAY_LISTEN_ADDR", ":70000",
				"GATEWAY_SHUTDOWN_TIMEOUT", "-1s",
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

func TestLoadNilGetenvUsesDefaults(t *testing.T) {
	got, err := config.Load(nil)
	if err != nil {
		t.Fatalf("Load(nil) unexpected error: %v", err)
	}
	if got.Server.ListenAddr != ":8080" {
		t.Fatalf("ListenAddr = %q, want %q", got.Server.ListenAddr, ":8080")
	}
}
