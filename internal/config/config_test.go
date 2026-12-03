package config_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/netip"
	"reflect"
	"runtime"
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
		AdminAddr:      "127.0.0.1:9102",
		RoutesFile:     routesFile,
		LimiterMaxKeys: 100_000,
		LimiterBackend: config.LimiterBackendLocal,
		InstanceID:     config.DefaultInstanceID(),
		Server: config.ServerConfig{
			ListenAddr:          ":8080",
			ShutdownTimeout:     15 * time.Second,
			ReadHeaderTimeout:   5 * time.Second,
			ReadTimeout:         30 * time.Second,
			WriteTimeout:        60 * time.Second,
			IdleTimeout:         120 * time.Second,
			RequestTimeout:      30 * time.Second,
			MaxConnections:      10_000,
			MaxInFlight:         5_000,
			QueueSize:           0,
			QueueTimeout:        100 * time.Millisecond,
			MaxRequestBodyBytes: 10 * 1024 * 1024,
			MaxHeaderBytes:      64 * 1024,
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
			Level:                  "info",
			Format:                 "json",
			AccessLogMode:          config.AccessLogModeAll,
			AccessLogSlowThreshold: 1 * time.Second,
			AccessLogSampleRate:    0,
			AccessLogMaxPerSecond:  50,
		},
		Redis: config.RedisConfig{
			DB:           0,
			KeyPrefix:    "rl",
			PoolSize:     10 * runtime.GOMAXPROCS(0),
			MinIdleConns: 4,
			DialTimeout:  200 * time.Millisecond,
			ReadTimeout:  50 * time.Millisecond,
			WriteTimeout: 50 * time.Millisecond,
			PoolTimeout:  25 * time.Millisecond,
			OpTimeout:    50 * time.Millisecond,
		},
		Fallback: config.FallbackConfig{
			RedisFailureThreshold: 5,
			RedisProbeInterval:    1 * time.Second,
			RedisProbeMaxInterval: 10 * time.Second,
			ExpectedReplicas:      0,
			SafetyPercent:         80,
			LeaseTTL:              2 * time.Second,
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
				"GATEWAY_ADMIN_ADDR":                       "127.0.0.1:9902",
				"GATEWAY_ROUTES_FILE":                      "prod-routes.json",
				"GATEWAY_TRUSTED_PROXIES":                  "10.0.0.0/8, 192.168.0.0/16",
				"GATEWAY_LIMITER_MAX_KEYS":                 "50000",
				"GATEWAY_LIMITER_BACKEND":                  "redis",
				"GATEWAY_INSTANCE_ID":                      "gw-prod-01.us-east",
				"GATEWAY_SHUTDOWN_TIMEOUT":                 "20s",
				"GATEWAY_READ_HEADER_TIMEOUT":              "2s",
				"GATEWAY_READ_TIMEOUT":                     "10s",
				"GATEWAY_WRITE_TIMEOUT":                    "45s",
				"GATEWAY_IDLE_TIMEOUT":                     "90s",
				"GATEWAY_REQUEST_TIMEOUT":                  "15s",
				"GATEWAY_MAX_CONNECTIONS":                  "2000",
				"GATEWAY_MAX_IN_FLIGHT":                    "1000",
				"GATEWAY_QUEUE_SIZE":                       "50",
				"GATEWAY_QUEUE_TIMEOUT":                    "75ms",
				"GATEWAY_MAX_REQUEST_BODY_BYTES":           "2048",
				"GATEWAY_MAX_HEADER_BYTES":                 "16384",
				"GATEWAY_UPSTREAM_DIAL_TIMEOUT":            "3s",
				"GATEWAY_UPSTREAM_TLS_HANDSHAKE_TIMEOUT":   "4s",
				"GATEWAY_UPSTREAM_RESPONSE_HEADER_TIMEOUT": "8s",
				"GATEWAY_UPSTREAM_IDLE_CONN_TIMEOUT":       "60s",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS":          "256",
				"GATEWAY_UPSTREAM_MAX_IDLE_CONNS_PER_HOST": "64",
				"GATEWAY_LOG_LEVEL":                        "debug",
				"GATEWAY_LOG_FORMAT":                       "text",
				"GATEWAY_REDIS_ADDR":                       "127.0.0.1:6379",
				"GATEWAY_REDIS_PASSWORD":                   "super-secret-pw",
				"GATEWAY_REDIS_DB":                         "3",
				"GATEWAY_REDIS_KEY_PREFIX":                 "gw_rl-1",
				"GATEWAY_REDIS_POOL_SIZE":                  "32",
				"GATEWAY_REDIS_MIN_IDLE_CONNS":             "8",
				"GATEWAY_REDIS_DIAL_TIMEOUT":               "300ms",
				"GATEWAY_REDIS_READ_TIMEOUT":               "80ms",
				"GATEWAY_REDIS_WRITE_TIMEOUT":              "90ms",
				"GATEWAY_REDIS_POOL_TIMEOUT":               "40ms",
				"GATEWAY_REDIS_OP_TIMEOUT":                 "100ms",
				"GATEWAY_REDIS_REQUIRE_ON_START":           "true",
				"GATEWAY_REDIS_FAILURE_THRESHOLD":          "3",
				"GATEWAY_REDIS_PROBE_INTERVAL":             "500ms",
				"GATEWAY_REDIS_PROBE_MAX_INTERVAL":         "4s",
				"GATEWAY_EXPECTED_REPLICAS":                "3",
				"GATEWAY_FALLBACK_SAFETY_PERCENT":          "75",
				"GATEWAY_LEASE_TTL":                        "1500ms",
			},
			want: config.Config{
				AdminAddr:  "127.0.0.1:9902",
				RoutesFile: "prod-routes.json",
				TrustedProxies: []netip.Prefix{
					netip.MustParsePrefix("10.0.0.0/8"),
					netip.MustParsePrefix("192.168.0.0/16"),
				},
				LimiterMaxKeys: 50_000,
				LimiterBackend: config.LimiterBackendRedis,
				InstanceID:     "gw-prod-01.us-east",
				Server: config.ServerConfig{
					ListenAddr:          "0.0.0.0:8443",
					ShutdownTimeout:     20 * time.Second,
					ReadHeaderTimeout:   2 * time.Second,
					ReadTimeout:         10 * time.Second,
					WriteTimeout:        45 * time.Second,
					IdleTimeout:         90 * time.Second,
					RequestTimeout:      15 * time.Second,
					MaxConnections:      2000,
					MaxInFlight:         1000,
					QueueSize:           50,
					QueueTimeout:        75 * time.Millisecond,
					MaxRequestBodyBytes: 2048,
					MaxHeaderBytes:      16384,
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
					Level:                  "debug",
					Format:                 "text",
					AccessLogMode:          config.AccessLogModeAll,
					AccessLogSlowThreshold: 1 * time.Second,
					AccessLogSampleRate:    0,
					AccessLogMaxPerSecond:  50,
				},
				Redis: config.RedisConfig{
					Addr:           "127.0.0.1:6379",
					Password:       "super-secret-pw",
					DB:             3,
					KeyPrefix:      "gw_rl-1",
					PoolSize:       32,
					MinIdleConns:   8,
					DialTimeout:    300 * time.Millisecond,
					ReadTimeout:    80 * time.Millisecond,
					WriteTimeout:   90 * time.Millisecond,
					PoolTimeout:    40 * time.Millisecond,
					OpTimeout:      100 * time.Millisecond,
					RequireOnStart: true,
				},
				Fallback: config.FallbackConfig{
					RedisFailureThreshold: 3,
					RedisProbeInterval:    500 * time.Millisecond,
					RedisProbeMaxInterval: 4 * time.Second,
					ExpectedReplicas:      3,
					SafetyPercent:         75,
					LeaseTTL:              1500 * time.Millisecond,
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
			name:        "invalid redis addr",
			env:         base(map[string]string{"GATEWAY_REDIS_ADDR": "localhost"}),
			wantSubstrs: []string{"GATEWAY_REDIS_ADDR", "localhost"},
		},
		{
			name:        "redis db out of range",
			env:         base(map[string]string{"GATEWAY_REDIS_DB": "16"}),
			wantSubstrs: []string{"GATEWAY_REDIS_DB", "16"},
		},
		{
			name:        "invalid redis key prefix",
			env:         base(map[string]string{"GATEWAY_REDIS_KEY_PREFIX": "-BadPrefix"}),
			wantSubstrs: []string{"GATEWAY_REDIS_KEY_PREFIX", "-BadPrefix"},
		},
		{
			name: "redis min idle exceeds pool size",
			env: base(map[string]string{
				"GATEWAY_REDIS_POOL_SIZE":      "2",
				"GATEWAY_REDIS_MIN_IDLE_CONNS": "4",
			}),
			wantSubstrs: []string{"GATEWAY_REDIS_MIN_IDLE_CONNS", "GATEWAY_REDIS_POOL_SIZE"},
		},
		{
			name:        "invalid redis op timeout",
			env:         base(map[string]string{"GATEWAY_REDIS_OP_TIMEOUT": "0s"}),
			wantSubstrs: []string{"GATEWAY_REDIS_OP_TIMEOUT", "0s"},
		},
		{
			name:        "invalid redis require on start",
			env:         base(map[string]string{"GATEWAY_REDIS_REQUIRE_ON_START": "maybe"}),
			wantSubstrs: []string{"GATEWAY_REDIS_REQUIRE_ON_START", "maybe"},
		},
		{
			name:        "invalid limiter backend",
			env:         base(map[string]string{"GATEWAY_LIMITER_BACKEND": "memcached"}),
			wantSubstrs: []string{"GATEWAY_LIMITER_BACKEND", "memcached"},
		},
		{
			name:        "redis backend without redis addr",
			env:         base(map[string]string{"GATEWAY_LIMITER_BACKEND": "redis"}),
			wantSubstrs: []string{"GATEWAY_LIMITER_BACKEND", "redis", "GATEWAY_REDIS_ADDR"},
		},
		{
			name:        "invalid instance id with space",
			env:         base(map[string]string{"GATEWAY_INSTANCE_ID": "gw 1"}),
			wantSubstrs: []string{"GATEWAY_INSTANCE_ID", "gw 1"},
		},
		{
			name:        "invalid instance id too long",
			env:         base(map[string]string{"GATEWAY_INSTANCE_ID": strings.Repeat("a", 65)}),
			wantSubstrs: []string{"GATEWAY_INSTANCE_ID"},
		},
		{
			name:        "invalid redis failure threshold",
			env:         base(map[string]string{"GATEWAY_REDIS_FAILURE_THRESHOLD": "0"}),
			wantSubstrs: []string{"GATEWAY_REDIS_FAILURE_THRESHOLD"},
		},
		{
			name: "probe max interval smaller than base",
			env: base(map[string]string{
				"GATEWAY_REDIS_PROBE_INTERVAL":     "5s",
				"GATEWAY_REDIS_PROBE_MAX_INTERVAL": "2s",
			}),
			wantSubstrs: []string{"GATEWAY_REDIS_PROBE_MAX_INTERVAL", "GATEWAY_REDIS_PROBE_INTERVAL"},
		},
		{
			name:        "negative expected replicas",
			env:         base(map[string]string{"GATEWAY_EXPECTED_REPLICAS": "-1"}),
			wantSubstrs: []string{"GATEWAY_EXPECTED_REPLICAS"},
		},
		{
			name:        "safety percent out of range",
			env:         base(map[string]string{"GATEWAY_FALLBACK_SAFETY_PERCENT": "101"}),
			wantSubstrs: []string{"GATEWAY_FALLBACK_SAFETY_PERCENT"},
		},
		{
			name:        "invalid lease ttl",
			env:         base(map[string]string{"GATEWAY_LEASE_TTL": "0s"}),
			wantSubstrs: []string{"GATEWAY_LEASE_TTL"},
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

func TestRedisPasswordRedactedInFmtLogsAndErrors(t *testing.T) {
	const secret = "top-secret-redis-password-123!"
	cfg, err := config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE":    "routes.json",
		"GATEWAY_REDIS_ADDR":     "127.0.0.1:6379",
		"GATEWAY_REDIS_PASSWORD": secret,
	}))
	if err != nil {
		t.Fatalf("Load unexpected error: %v", err)
	}

	formatted := []string{
		fmt.Sprintf("%v", cfg),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%#v", cfg),
		fmt.Sprintf("%s", cfg),
		fmt.Sprintf("%v", cfg.Redis),
		fmt.Sprintf("%+v", cfg.Redis),
	}
	for i, s := range formatted {
		if strings.Contains(s, secret) {
			t.Fatalf("formatted[%d] leaked Redis password: %s", i, s)
		}
		if !strings.Contains(s, "[REDACTED]") {
			t.Fatalf("formatted[%d] missing [REDACTED]: %s", i, s)
		}
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("config loaded", slog.Any("config", cfg), slog.Any("redis", cfg.Redis))
	if strings.Contains(logBuf.String(), secret) {
		t.Fatalf("slog output leaked Redis password: %s", logBuf.String())
	}

	_, err = config.Load(mapGetenv(map[string]string{
		"GATEWAY_REDIS_ADDR":     "invalid",
		"GATEWAY_REDIS_PASSWORD": secret,
	}))
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("error string leaked Redis password or was nil: %v", err)
	}
}

func TestLoadOverloadSettingsAndValidation(t *testing.T) {
	cfg, err := config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE":            "routes.json",
		"GATEWAY_MAX_CONNECTIONS":        "0",
		"GATEWAY_MAX_IN_FLIGHT":          "0",
		"GATEWAY_QUEUE_SIZE":             "25",
		"GATEWAY_QUEUE_TIMEOUT":          "250ms",
		"GATEWAY_MAX_REQUEST_BODY_BYTES": "0",
		"GATEWAY_MAX_HEADER_BYTES":       "32768",
	}))
	if err != nil {
		t.Fatalf("Load valid overload overrides error: %v", err)
	}
	if cfg.Server.MaxConnections != 0 ||
		cfg.Server.MaxInFlight != 0 ||
		cfg.Server.QueueSize != 25 ||
		cfg.Server.QueueTimeout != 250*time.Millisecond ||
		cfg.Server.MaxRequestBodyBytes != 0 ||
		cfg.Server.MaxHeaderBytes != 32768 {
		t.Fatalf("unexpected overload server config: %+v", cfg.Server)
	}

	_, err = config.Load(mapGetenv(map[string]string{
		"GATEWAY_MAX_CONNECTIONS":        "-1",
		"GATEWAY_MAX_IN_FLIGHT":          "-2",
		"GATEWAY_QUEUE_SIZE":             "5",
		"GATEWAY_QUEUE_TIMEOUT":          "0s",
		"GATEWAY_MAX_REQUEST_BODY_BYTES": "-1",
		"GATEWAY_MAX_HEADER_BYTES":       "0",
	}))
	if err == nil {
		t.Fatal("expected aggregated error for invalid overload env settings")
	}
	msg := err.Error()
	for _, want := range []string{
		"GATEWAY_MAX_CONNECTIONS",
		"GATEWAY_MAX_IN_FLIGHT",
		"GATEWAY_QUEUE_TIMEOUT",
		"GATEWAY_MAX_REQUEST_BODY_BYTES",
		"GATEWAY_MAX_HEADER_BYTES",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q missing %q", msg, want)
		}
	}
}

func TestLoadAdminAddrDisabledAndConflicts(t *testing.T) {
	// Explicit empty string via LoadLookup disables admin metrics.
	disabledCfg, err := config.LoadLookup(func(k string) (string, bool) {
		switch k {
		case "GATEWAY_ROUTES_FILE":
			return "routes.json", true
		case "GATEWAY_ADMIN_ADDR":
			return "", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("LoadLookup with empty GATEWAY_ADMIN_ADDR error: %v", err)
	}
	if disabledCfg.AdminAddr != "" {
		t.Fatalf("AdminAddr = %q, want empty when disabled", disabledCfg.AdminAddr)
	}

	// Non-conflicting same port on distinct explicit hosts succeeds.
	if _, err := config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE": "routes.json",
		"GATEWAY_LISTEN_ADDR": "127.0.0.1:9100",
		"GATEWAY_ADMIN_ADDR":  "127.0.0.2:9100",
	})); err != nil {
		t.Fatalf("distinct hosts same port failed unexpectedly: %v", err)
	}

	conflictCases := []map[string]string{
		{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_LISTEN_ADDR": ":9102", "GATEWAY_ADMIN_ADDR": "127.0.0.1:9102"},
		{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_LISTEN_ADDR": "0.0.0.0:9102", "GATEWAY_ADMIN_ADDR": "127.0.0.1:9102"},
		{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_LISTEN_ADDR": "127.0.0.1:9102", "GATEWAY_ADMIN_ADDR": ":9102"},
		{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_LISTEN_ADDR": "127.0.0.1:9102", "GATEWAY_ADMIN_ADDR": "127.0.0.1:9102"},
	}
	for i, env := range conflictCases {
		if _, err := config.Load(mapGetenv(env)); err == nil || !strings.Contains(err.Error(), "GATEWAY_ADMIN_ADDR") {
			t.Errorf("case %d: expected GATEWAY_ADMIN_ADDR conflict error, got %v", i, err)
		}
	}
}

func TestLoadAccessLogConfig(t *testing.T) {
	cfg, err := config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE":               "routes.json",
		"GATEWAY_ACCESS_LOG_MODE":           "errors_and_slow",
		"GATEWAY_ACCESS_LOG_SLOW_THRESHOLD": "250ms",
		"GATEWAY_ACCESS_LOG_SAMPLE_RATE":    "0.25",
		"GATEWAY_ACCESS_LOG_MAX_PER_SECOND": "0",
	}))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.Log.AccessLogMode != config.AccessLogModeErrorsAndSlow ||
		cfg.Log.AccessLogSlowThreshold != 250*time.Millisecond ||
		cfg.Log.AccessLogSampleRate != 0.25 ||
		cfg.Log.AccessLogMaxPerSecond != 0 {
		t.Fatalf("unexpected Log config: %+v", cfg.Log)
	}

	// Verify LogValue redacts Redis password.
	cfg.Redis.Password = "super-secret-redis-pw"
	var logBuf bytes.Buffer
	l := slog.New(slog.NewJSONHandler(&logBuf, nil))
	l.Info("startup", slog.Any("config", cfg))
	if strings.Contains(logBuf.String(), "super-secret-redis-pw") {
		t.Fatalf("Config.LogValue leaked Redis password: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] in logged Config: %s", logBuf.String())
	}

	invalidCases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{
			name: "invalid mode",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_MODE": "verbose"},
			want: "GATEWAY_ACCESS_LOG_MODE",
		},
		{
			name: "zero slow threshold",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_SLOW_THRESHOLD": "0s"},
			want: "GATEWAY_ACCESS_LOG_SLOW_THRESHOLD",
		},
		{
			name: "sample rate NaN",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_SAMPLE_RATE": "NaN"},
			want: "GATEWAY_ACCESS_LOG_SAMPLE_RATE",
		},
		{
			name: "sample rate > 1",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_SAMPLE_RATE": "1.5"},
			want: "GATEWAY_ACCESS_LOG_SAMPLE_RATE",
		},
		{
			name: "sample rate < 0",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_SAMPLE_RATE": "-0.1"},
			want: "GATEWAY_ACCESS_LOG_SAMPLE_RATE",
		},
		{
			name: "negative max per second",
			env:  map[string]string{"GATEWAY_ROUTES_FILE": "routes.json", "GATEWAY_ACCESS_LOG_MAX_PER_SECOND": "-1"},
			want: "GATEWAY_ACCESS_LOG_MAX_PER_SECOND",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Load(mapGetenv(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}
}

func TestLoadPprofConfig(t *testing.T) {
	cfg, err := config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE":          "routes.json",
		"GATEWAY_PPROF_ENABLED":        "true",
		"GATEWAY_PPROF_MUTEX_FRACTION": "5",
		"GATEWAY_PPROF_BLOCK_RATE":     "1000000",
	}))
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if !cfg.Pprof.Enabled || cfg.Pprof.MutexFraction != 5 || cfg.Pprof.BlockRate != 1000000 {
		t.Fatalf("unexpected Pprof config: %+v", cfg.Pprof)
	}

	// Enabled without admin listener must fail validation.
	_, err = config.LoadLookup(func(k string) (string, bool) {
		switch k {
		case "GATEWAY_ROUTES_FILE":
			return "routes.json", true
		case "GATEWAY_ADMIN_ADDR":
			return "", true
		case "GATEWAY_PPROF_ENABLED":
			return "true", true
		default:
			return "", false
		}
	})
	if err == nil || !strings.Contains(err.Error(), "GATEWAY_PPROF_ENABLED") || !strings.Contains(err.Error(), "GATEWAY_ADMIN_ADDR") {
		t.Fatalf("expected error pairing GATEWAY_PPROF_ENABLED and GATEWAY_ADMIN_ADDR, got %v", err)
	}

	_, err = config.Load(mapGetenv(map[string]string{
		"GATEWAY_ROUTES_FILE":          "routes.json",
		"GATEWAY_PPROF_ENABLED":        "notabool",
		"GATEWAY_PPROF_MUTEX_FRACTION": "-1",
		"GATEWAY_PPROF_BLOCK_RATE":     "-5",
	}))
	if err == nil {
		t.Fatal("expected error for invalid pprof env values")
	}
	for _, want := range []string{"GATEWAY_PPROF_ENABLED", "GATEWAY_PPROF_MUTEX_FRACTION", "GATEWAY_PPROF_BLOCK_RATE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q missing %q", err.Error(), want)
		}
	}
}
