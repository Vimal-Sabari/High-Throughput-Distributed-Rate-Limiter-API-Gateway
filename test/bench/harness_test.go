package bench

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

var cannedBody = bytes.Repeat([]byte("a"), 1024)

// syntheticTransport returns a canned 200 OK 1 KiB response with zero network I/O.
type syntheticTransport struct{}

func (syntheticTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	hdr := make(http.Header, 2)
	hdr.Set("Content-Type", "application/octet-stream")
	hdr.Set("Content-Length", "1024")
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          io.NopCloser(bytes.NewReader(cannedBody)),
		ContentLength: int64(len(cannedBody)),
		Request:       r,
	}, nil
}

// discardResponseWriter implements http.ResponseWriter and http.Flusher with zero response buffer accumulation.
type discardResponseWriter struct {
	header http.Header
	status int
}

func (w *discardResponseWriter) Header() http.Header {
	return w.header
}

func (w *discardResponseWriter) WriteHeader(code int) {
	w.status = code
}

func (w *discardResponseWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return len(p), nil
}

func (w *discardResponseWriter) Flush() {}

func (w *discardResponseWriter) reset() {
	clear(w.header)
	w.status = 0
}

type benchVariant struct {
	name          string
	enablePolicy  bool
	distinctKeys  int // 1 = hot single key, 10000 = 10k API keys
	enableMetrics bool
	enableLog     bool
	enableResil   bool // circuit breaker + retry
	enableLimits  bool // overload + body limit
	redisAddr     string
}

var benchKeys, benchKeyEntries = buildPrecomputedAPIKeys(10000)

func buildPrecomputedAPIKeys(n int) ([]string, []config.APIKeyConfig) {
	raw := make([]string, n)
	entries := make([]config.APIKeyConfig, n)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("bench-key-%05d", i)
		sum := sha256.Sum256([]byte(k))
		raw[i] = k
		entries[i] = config.APIKeyConfig{
			KeySHA256: hex.EncodeToString(sum[:]),
			Policy:    "bench_tb",
			Label:     fmt.Sprintf("tenant-%05d", i),
		}
	}
	return raw, entries
}

func writeVariantRoutes(tb testing.TB, backendURL string, v benchVariant) string {
	tb.Helper()

	boolPtr := func(val bool) *bool { return &val }
	intPtr := func(val int) *int { return &val }

	pool := config.PoolConfig{
		Name:      "bench-pool",
		Instances: []config.InstanceConfig{{URL: backendURL}},
		HealthCheck: &config.HealthCheckConfig{
			Enabled: boolPtr(false),
		},
		CircuitBreaker: &config.CircuitBreakerConfig{
			Enabled: boolPtr(v.enableResil),
		},
		Retry: &config.RetryConfig{
			Enabled:     boolPtr(v.enableResil),
			MaxAttempts: intPtr(2),
		},
	}
	if v.enableLimits {
		pool.MaxConcurrent = intPtr(5000)
	}

	route := config.RouteConfig{
		ID:         "bench-route",
		PathPrefix: "/api",
		Pool:       "bench-pool",
	}

	rc := config.RoutesConfig{
		Pools:  []config.PoolConfig{pool},
		Routes: []config.RouteConfig{route},
	}
	if v.enablePolicy {
		rc.Policies = []config.PolicyConfig{
			{
				ID:        "bench_tb",
				Algorithm: "token_bucket",
				Limit:     1_000_000_000,
				Per:       "1s",
				Burst:     1_000_000_000,
			},
		}
		keyCount := v.distinctKeys
		if keyCount <= 0 {
			keyCount = 1
		}
		rc.APIKeys = benchKeyEntries[:keyCount]
		rc.Routes[0].Policy = "bench_tb"
	}

	data, err := json.Marshal(rc)
	if err != nil {
		tb.Fatalf("marshal routes: %v", err)
	}
	path := filepath.Join(tb.TempDir(), "routes.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		tb.Fatalf("write routes: %v", err)
	}
	return path
}

func buildBenchConfig(tb testing.TB, routesPath string, v benchVariant) config.Config {
	tb.Helper()

	logMode := config.AccessLogModeOff
	if v.enableLog {
		logMode = config.AccessLogModeAll
	}
	maxInFlight := 0
	var maxBody int64
	if v.enableLimits {
		maxInFlight = 5000
		maxBody = 10 * 1024 * 1024
	}
	backend := config.LimiterBackendLocal
	var redisCfg config.RedisConfig
	if v.redisAddr != "" {
		backend = config.LimiterBackendRedis
		redisCfg = config.RedisConfig{
			Addr:         v.redisAddr,
			KeyPrefix:    fmt.Sprintf("rl_bench_%d", time.Now().UnixNano()),
			PoolSize:     64,
			MinIdleConns: 8,
			DialTimeout:  200 * time.Millisecond,
			ReadTimeout:  50 * time.Millisecond,
			WriteTimeout: 50 * time.Millisecond,
			PoolTimeout:  25 * time.Millisecond,
			OpTimeout:    50 * time.Millisecond,
		}
	}

	return config.Config{
		AdminAddr:      "",
		RoutesFile:     routesPath,
		LimiterMaxKeys: 200_000,
		LimiterBackend: backend,
		InstanceID:     "bench-gw",
		Server: config.ServerConfig{
			ListenAddr:          "127.0.0.1:0",
			ShutdownTimeout:     5 * time.Second,
			ReadHeaderTimeout:   5 * time.Second,
			ReadTimeout:         30 * time.Second,
			WriteTimeout:        60 * time.Second,
			IdleTimeout:         120 * time.Second,
			RequestTimeout:      30 * time.Second,
			MaxConnections:      0,
			MaxInFlight:         maxInFlight,
			MaxRequestBodyBytes: maxBody,
			MaxHeaderBytes:      65536,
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
			AccessLogMode:          logMode,
			AccessLogSlowThreshold: 1 * time.Second,
			AccessLogMaxPerSecond:  0,
		},
		Redis: redisCfg,
	}
}

func standardVariants(redisAddr string) []benchVariant {
	variants := []benchVariant{
		{name: "ProxyOnly"},
		{name: "Policy_HotKey", enablePolicy: true, distinctKeys: 1},
		{name: "Policy_10kKeys", enablePolicy: true, distinctKeys: 10000},
		{name: "Metrics", enableMetrics: true},
		{name: "AccessLog", enableLog: true},
		{name: "BreakerAndRetry", enableResil: true},
		{
			name:          "Full",
			enablePolicy:  true,
			distinctKeys:  10000,
			enableMetrics: true,
			enableLog:     true,
			enableResil:   true,
			enableLimits:  true,
		},
	}
	if redisAddr != "" {
		variants = append(variants, benchVariant{
			name:          "Full_Redis",
			enablePolicy:  true,
			distinctKeys:  10000,
			enableMetrics: true,
			enableLog:     true,
			enableResil:   true,
			enableLimits:  true,
			redisAddr:     redisAddr,
		})
	}
	return variants
}

func BenchmarkGatewaySynthetic(b *testing.B) {
	redisAddr := os.Getenv("GATEWAY_TEST_REDIS_ADDR")
	for _, v := range standardVariants(redisAddr) {
		b.Run(v.name, func(b *testing.B) {
			routesPath := writeVariantRoutes(b, "http://127.0.0.1:9000", v)
			cfg := buildBenchConfig(b, routesPath, v)
			logger, err := logging.New(cfg.Log, io.Discard)
			if err != nil {
				b.Fatalf("logging.New: %v", err)
			}
			handler, cleanup, err := app.BuildHandler(cfg, app.HandlerDeps{
				Logger:          logger,
				Transport:       syntheticTransport{},
				EnableMetrics:   v.enableMetrics,
				DisableCheckers: true,
			})
			if err != nil {
				b.Fatalf("BuildHandler: %v", err)
			}
			b.Cleanup(cleanup)

			var keySeq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				req := httptest.NewRequest(http.MethodGet, "http://gateway.local/api/items", nil)
				req.RemoteAddr = "192.0.2.10:12345"
				w := &discardResponseWriter{header: make(http.Header, 8)}
				for pb.Next() {
					if v.enablePolicy {
						if v.distinctKeys > 1 {
							idx := int(keySeq.Add(1) % uint64(v.distinctKeys))
							req.Header.Set("X-API-Key", benchKeys[idx])
						} else {
							req.Header.Set("X-API-Key", benchKeys[0])
						}
					}
					w.reset()
					handler.ServeHTTP(w, req)
					if w.status != http.StatusOK {
						b.Fatalf("unexpected status %d", w.status)
					}
				}
			})
		})
	}
}

func BenchmarkGatewayLoopback(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(cannedBody)
	}))
	defer backend.Close()

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	defer client.CloseIdleConnections()

	b.Run("Direct", func(b *testing.B) {
		targetURL := backend.URL + "/api/items"
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			req, _ := http.NewRequest(http.MethodGet, targetURL, nil)
			for pb.Next() {
				resp, err := client.Do(req)
				if err != nil {
					b.Fatalf("direct Do: %v", err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					b.Fatalf("direct status = %d", resp.StatusCode)
				}
			}
		})
	})

	redisAddr := os.Getenv("GATEWAY_TEST_REDIS_ADDR")
	for _, v := range standardVariants(redisAddr) {
		b.Run(v.name, func(b *testing.B) {
			routesPath := writeVariantRoutes(b, backend.URL, v)
			cfg := buildBenchConfig(b, routesPath, v)
			logger, err := logging.New(cfg.Log, io.Discard)
			if err != nil {
				b.Fatalf("logging.New: %v", err)
			}
			handler, cleanup, err := app.BuildHandler(cfg, app.HandlerDeps{
				Logger:          logger,
				EnableMetrics:   v.enableMetrics,
				DisableCheckers: true,
			})
			if err != nil {
				b.Fatalf("BuildHandler: %v", err)
			}
			b.Cleanup(cleanup)

			gwSrv := httptest.NewServer(handler)
			defer gwSrv.Close()

			subClient := &http.Client{
				Timeout: 5 * time.Second,
				Transport: &http.Transport{
					MaxIdleConns:        512,
					MaxIdleConnsPerHost: 256,
					IdleConnTimeout:     90 * time.Second,
				},
			}
			defer subClient.CloseIdleConnections()

			targetURL := gwSrv.URL + "/api/items"
			var keySeq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				req, _ := http.NewRequest(http.MethodGet, targetURL, nil)
				for pb.Next() {
					if v.enablePolicy {
						if v.distinctKeys > 1 {
							idx := int(keySeq.Add(1) % uint64(v.distinctKeys))
							req.Header.Set("X-API-Key", benchKeys[idx])
						} else {
							req.Header.Set("X-API-Key", benchKeys[0])
						}
					}
					resp, err := subClient.Do(req)
					if err != nil {
						b.Fatalf("gateway Do: %v", err)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						b.Fatalf("gateway status = %d", resp.StatusCode)
					}
				}
			})
		})
	}
}
