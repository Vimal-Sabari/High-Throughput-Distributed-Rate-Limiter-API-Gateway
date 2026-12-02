package middleware_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/clientip"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

type syncSafeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncSafeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncSafeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func sha256HexStr(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func routeLookupFromCtx(ctx context.Context) (middleware.RoutePolicyContext, bool) {
	m, ok := router.FromContext(ctx)
	if !ok {
		return middleware.RoutePolicyContext{}, false
	}
	return middleware.RoutePolicyContext{
		RouteID:       m.RouteID,
		DefaultPolicy: m.DefaultPolicy,
		Registry:      m.Registry,
	}, true
}

func buildRateLimitPipeline(
	t *testing.T,
	cfg config.RoutesConfig,
	maxKeys int,
	clk ratelimit.Clock,
	trusted []netip.Prefix,
	backendHits *atomic.Int64,
	logBuf *syncSafeBuffer,
) (http.Handler, *router.Snapshot) {
	t.Helper()
	logger, err := logging.New(config.LogConfig{Level: "info", Format: "json"}, logBuf)
	if err != nil {
		t.Fatalf("logging.New error: %v", err)
	}
	snap, err := router.BuildSnapshotWithConfig(cfg, nil, logger, maxKeys, clk)
	if err != nil {
		t.Fatalf("BuildSnapshotWithConfig error: %v", err)
	}
	t.Cleanup(snap.CloseAllLimiters)

	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backendHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	rl := middleware.RateLimit(routeLookupFromCtx, trusted, logger)(backend)
	rt := router.New(snap, rl)
	h := middleware.Recover(logger)(middleware.RequestID()(middleware.AccessLog(logger)(rt)))
	return h, snap
}

func TestRateLimitTokenBucketAndSlidingWindowEndToEnd(t *testing.T) {
	const apiKey = "super-secret-pro-key"
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}},
		},
		Policies: []config.PolicyConfig{
			{ID: "free-tb", Algorithm: "token_bucket", Limit: 1, Per: "10s", Burst: 2},
			{ID: "pro-sw", Algorithm: "sliding_window", Limit: 3, Window: "5s"},
		},
		APIKeys: []config.APIKeyConfig{
			{KeySHA256: sha256HexStr(apiKey), Policy: "pro-sw", Label: "acme-pro"},
		},
		Routes: []config.RouteConfig{
			{ID: "limited", PathPrefix: "/api", Pool: "p1", Policy: "free-tb"},
			{ID: "unlimited", PathPrefix: "/open", Pool: "p1"},
		},
	}

	var hits atomic.Int64
	var logBuf syncSafeBuffer
	h, _ := buildRateLimitPipeline(t, cfg, 1024, clk, nil, &hits, &logBuf)

	// 1. Anonymous IP requests on /api use free-tb (Burst=2, 1 per 10s).
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/items", nil)
		req.RemoteAddr = "198.51.100.10:1234"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("allowed req %d status = %d, want 200", i, rec.Code)
		}
		if rec.Header().Get("RateLimit-Limit") != "2" {
			t.Errorf("RateLimit-Limit = %q, want 2", rec.Header().Get("RateLimit-Limit"))
		}
		if rec.Header().Get("RateLimit-Remaining") != fmt.Sprintf("%d", 1-i) {
			t.Errorf("RateLimit-Remaining = %q, want %d", rec.Header().Get("RateLimit-Remaining"), 1-i)
		}
		if rec.Header().Get("RateLimit-Reset") == "" {
			t.Error("expected non-empty RateLimit-Reset")
		}
	}

	// 3rd anonymous IP request -> 429; must NOT hit backend!
	req429 := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	req429.RemoteAddr = "198.51.100.10:1234"
	rec429 := httptest.NewRecorder()
	h.ServeHTTP(rec429, req429)

	if rec429.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd req status = %d, want 429", rec429.Code)
	}
	if rec429.Header().Get("Retry-After") != "10" {
		t.Errorf("Retry-After = %q, want 10", rec429.Header().Get("Retry-After"))
	}
	if rec429.Header().Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", rec429.Header().Get("Cache-Control"))
	}
	if rec429.Header().Get("X-Request-ID") == "" {
		t.Error("expected X-Request-ID header on 429")
	}
	var body429 map[string]any
	if err := json.Unmarshal(rec429.Body.Bytes(), &body429); err != nil {
		t.Fatalf("invalid 429 JSON: %v", err)
	}
	if body429["error"] != "rate_limit_exceeded" || body429["retry_after_seconds"] != float64(10) || body429["request_id"] == "" {
		t.Fatalf("unexpected 429 JSON body: %+v", body429)
	}
	if hits.Load() != 2 {
		t.Fatalf("denied request reached backend: hits=%d, want 2", hits.Load())
	}

	// Advance clock by 10s -> IP succeeds again.
	clk.Advance(10 * time.Second)
	reqRecovered := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	reqRecovered.RemoteAddr = "198.51.100.10:1234"
	recRecovered := httptest.NewRecorder()
	h.ServeHTTP(recRecovered, reqRecovered)
	if recRecovered.Code != http.StatusOK {
		t.Fatalf("post-advance status = %d, want 200", recRecovered.Code)
	}

	// 2. Different IP is independent.
	reqOtherIP := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	reqOtherIP.RemoteAddr = "198.51.100.99:5555"
	recOtherIP := httptest.NewRecorder()
	h.ServeHTTP(recOtherIP, reqOtherIP)
	if recOtherIP.Code != http.StatusOK || recOtherIP.Header().Get("RateLimit-Remaining") != "1" {
		t.Fatalf("independent IP got status=%d remaining=%q", recOtherIP.Code, recOtherIP.Header().Get("RateLimit-Remaining"))
	}

	// 3. Keyed client uses pro-sw (sliding_window Limit=3, Window=5s), independent from IP limit.
	for i := 0; i < 3; i++ {
		reqKey := httptest.NewRequest(http.MethodGet, "/api/items", nil)
		reqKey.RemoteAddr = "198.51.100.10:1234"
		reqKey.Header.Set("X-API-Key", apiKey)
		recKey := httptest.NewRecorder()
		h.ServeHTTP(recKey, reqKey)
		if recKey.Code != http.StatusOK || recKey.Header().Get("RateLimit-Limit") != "3" {
			t.Fatalf("keyed req %d got status=%d limit=%q", i, recKey.Code, recKey.Header().Get("RateLimit-Limit"))
		}
	}
	reqKeyDenied := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	reqKeyDenied.RemoteAddr = "198.51.100.10:1234"
	reqKeyDenied.Header.Set("X-API-Key", apiKey)
	recKeyDenied := httptest.NewRecorder()
	h.ServeHTTP(recKeyDenied, reqKeyDenied)
	if recKeyDenied.Code != http.StatusTooManyRequests {
		t.Fatalf("4th keyed req status = %d, want 429", recKeyDenied.Code)
	}

	// 4. Invalid API key -> 401 with no IP fallback and no backend hit.
	hitsBefore401 := hits.Load()
	reqBadKey := httptest.NewRequest(http.MethodGet, "/api/items", nil)
	reqBadKey.RemoteAddr = "198.51.100.10:1234"
	reqBadKey.Header.Set("X-API-Key", "invalid-secret")
	recBadKey := httptest.NewRecorder()
	h.ServeHTTP(recBadKey, reqBadKey)
	if recBadKey.Code != http.StatusUnauthorized {
		t.Fatalf("invalid key status = %d, want 401", recBadKey.Code)
	}
	if hits.Load() != hitsBefore401 {
		t.Fatal("invalid key hit backend")
	}

	// 5. Route without policy (/open) is unlimited (for anonymous clients).
	for i := 0; i < 10; i++ {
		reqOpen := httptest.NewRequest(http.MethodGet, "/open/ping", nil)
		reqOpen.RemoteAddr = "198.51.100.10:1234"
		recOpen := httptest.NewRecorder()
		h.ServeHTTP(recOpen, reqOpen)
		if recOpen.Code != http.StatusOK || recOpen.Header().Get("RateLimit-Limit") != "" {
			t.Fatalf("unlimited route req %d got status=%d headers=%v", i, recOpen.Code, recOpen.Header())
		}
	}

	// Assert raw API key never appears in logs.
	if strings.Contains(logBuf.String(), apiKey) || strings.Contains(logBuf.String(), "invalid-secret") {
		t.Fatalf("logs leaked raw API key: %s", logBuf.String())
	}
}

func TestRateLimitXFFSpoofingAndTrustedProxies(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "strict", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 2},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "p1", Policy: "strict"},
		},
	}

	t.Run("rotating XFF without trusted proxies does not evade limit", func(t *testing.T) {
		var hits atomic.Int64
		var logBuf syncSafeBuffer
		h, _ := buildRateLimitPipeline(t, cfg, 1024, clk, nil, &hits, &logBuf)

		for i := 0; i < 3; i++ {
			req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
			req.RemoteAddr = "203.0.113.50:9999"
			req.Header.Set("X-Forwarded-For", fmt.Sprintf("198.51.100.%d", i+1))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if i < 2 && rec.Code != http.StatusOK {
				t.Fatalf("req %d expected 200, got %d", i, rec.Code)
			}
			if i == 2 && rec.Code != http.StatusTooManyRequests {
				t.Fatalf("3rd req expected 429 despite rotating XFF, got %d", rec.Code)
			}
		}
	})

	t.Run("with trusted proxies correct client IP is limited", func(t *testing.T) {
		trusted, err := clientip.ParseTrustedCIDRs("10.0.0.0/8")
		if err != nil {
			t.Fatalf("ParseTrustedCIDRs error: %v", err)
		}
		var hits atomic.Int64
		var logBuf syncSafeBuffer
		h, _ := buildRateLimitPipeline(t, cfg, 1024, clk, trusted, &hits, &logBuf)

		// Client 198.51.100.1 behind trusted proxy 10.0.0.5 exhausts its 2 tokens even with spoofed leftmost IP.
		for i := 0; i < 3; i++ {
			req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
			req.RemoteAddr = "10.0.0.5:4321"
			req.Header.Set("X-Forwarded-For", fmt.Sprintf("1.2.3.%d, 198.51.100.1, 10.0.0.9", i))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if i < 2 && rec.Code != http.StatusOK {
				t.Fatalf("req %d expected 200, got %d", i, rec.Code)
			}
			if i == 2 && rec.Code != http.StatusTooManyRequests {
				t.Fatalf("3rd req for real client IP expected 429, got %d", rec.Code)
			}
		}

		// A different real client IP behind the same trusted proxy still gets 200.
		req2 := httptest.NewRequest(http.MethodGet, "/api/test", nil)
		req2.RemoteAddr = "10.0.0.5:4321"
		req2.Header.Set("X-Forwarded-For", "198.51.100.2")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK {
			t.Fatalf("different real client IP got %d, want 200", rec2.Code)
		}
	})
}

func TestRateLimitErrorReturns503WithoutLeakingSecrets(t *testing.T) {
	const key1 = "secret-key-alpha"
	const key2 = "secret-key-beta"
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "tight-keys", Algorithm: "token_bucket", Limit: 1, Per: "1m", Burst: 2},
		},
		APIKeys: []config.APIKeyConfig{
			{KeySHA256: sha256HexStr(key1), Policy: "tight-keys", Label: "label-alpha"},
			{KeySHA256: sha256HexStr(key2), Policy: "tight-keys", Label: "label-beta"},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "p1", Policy: "tight-keys"},
		},
	}

	var hits atomic.Int64
	var logBuf syncSafeBuffer
	// MaxKeys=1 across 64 shards means any shard with cap 0 (or after 1 key) hits ErrTooManyKeys immediately.
	h, _ := buildRateLimitPipeline(t, cfg, 1, clk, nil, &hits, &logBuf)

	// Send requests for both keys until one triggers ErrTooManyKeys (guaranteed since MaxKeys=1 across 2 keys).
	saw503 := false
	for _, k := range []string{key1, key2} {
		req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
		req.Header.Set("X-API-Key", k)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code == http.StatusServiceUnavailable {
			saw503 = true
			if !strings.Contains(rec.Body.String(), "rate_limiter_unavailable") {
				t.Fatalf("503 body missing error code: %s", rec.Body.String())
			}
		}
	}
	if !saw503 {
		t.Fatal("expected at least one 503 when MaxKeys=1 and 2 keys submitted")
	}

	logs := logBuf.String()
	for _, secret := range []string{key1, key2, sha256HexStr(key1), sha256HexStr(key2)} {
		if strings.Contains(logs, secret) {
			t.Fatalf("logs leaked secret or full hash %q:\n%s", secret, logs)
		}
	}
}

func TestRateLimitConcurrency500Requests50Clients(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	const burst = 4
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "p", Algorithm: "token_bucket", Limit: 10, Per: "1m", Burst: burst},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "p1", Policy: "p"},
		},
	}

	var hits atomic.Int64
	var logBuf syncSafeBuffer
	h, _ := buildRateLimitPipeline(t, cfg, 1024, clk, nil, &hits, &logBuf)

	const numClients = 50
	const reqsPerClient = 10 // 50 * 10 = 500 parallel requests
	var admitted [numClients]atomic.Int64

	var wg sync.WaitGroup
	for c := 0; c < numClients; c++ {
		for r := 0; r < reqsPerClient; r++ {
			wg.Add(1)
			go func(cid int) {
				defer wg.Done()
				req := httptest.NewRequest(http.MethodGet, "/api/test", nil)
				req.RemoteAddr = fmt.Sprintf("198.51.100.%d:1234", cid+1)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code == http.StatusOK {
					admitted[cid].Add(1)
				} else if rec.Code != http.StatusTooManyRequests {
					t.Errorf("client %d unexpected status %d", cid, rec.Code)
				}
			}(c)
		}
	}
	wg.Wait()

	for c := 0; c < numClients; c++ {
		if got := admitted[c].Load(); got != burst {
			t.Fatalf("client %d admitted %d, want exact burst %d", c, got, burst)
		}
	}
	if hits.Load() != numClients*burst {
		t.Fatalf("backend hits = %d, want %d", hits.Load(), numClients*burst)
	}
}

func TestRateLimitTwoRedisRegistriesShareGlobalQuota(t *testing.T) {
	c1, prefix := redistest.Connect(t)
	c2, err := redisstore.New(c1.Config())
	if err != nil {
		t.Fatalf("redisstore.New c2: %v", err)
	}
	defer c2.Close()

	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "dist_tb", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 10},
		},
		APIKeys: []config.APIKeyConfig{
			{KeySHA256: sha256HexStr("shared-api-key"), Policy: "dist_tb", Label: "shared-label"},
		},
		Routes: []config.RouteConfig{
			{ID: "api", PathPrefix: "/api", Pool: "p1", Policy: "dist_tb"},
		},
	}

	buildReplica := func(client *redisstore.Client) http.Handler {
		snap, err := router.BuildSnapshotWithBackend(cfg, nil, nil, policy.BuildOptions{
			Backend:     config.LimiterBackendRedis,
			RedisClient: client,
		})
		if err != nil {
			t.Fatalf("BuildSnapshotWithBackend (prefix=%s): %v", prefix, err)
		}
		backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		limited := middleware.RateLimit(routeLookupFromCtx, nil, nil)(backend)
		return router.New(snap, limited)
	}

	s1 := httptest.NewServer(buildReplica(c1))
	defer s1.Close()
	s2 := httptest.NewServer(buildReplica(c2))
	defer s2.Close()

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     []string{s1.URL, s2.URL},
		Path:        "/api/test",
		APIKey:      "shared-api-key",
		Algo:        quotacheck.AlgoTokenBucket,
		Burst:       10,
		Rate:        10,
		Per:         time.Second,
		Duration:    1500 * time.Millisecond,
		Concurrency: 8,
	})
	if err != nil {
		t.Fatalf("quotacheck.Run: %v", err)
	}
	if rep.Verdict != "PASS" {
		t.Fatalf("two-registry Redis middleware failed quotacheck: %+v", rep)
	}
}

// startMinimalRESPResponder serves RESP replies command-by-command so pipelined
// go-redis handshakes and EVALSHA->EVAL fallbacks work deterministically without Redis.
func startMinimalRESPResponder(t *testing.T, evalReplyFn func(callIdx int) string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen RESP mock: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var evalCalls atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				for {
					args, err := readRESPArray(br)
					if err != nil || len(args) == 0 {
						return
					}
					cmd := strings.ToUpper(args[0])
					var reply string
					switch cmd {
					case "HELLO":
						reply = "-ERR unknown command 'HELLO'\r\n"
					case "PING":
						reply = "+PONG\r\n"
					case "EVALSHA":
						reply = "-NOSCRIPT No matching script.\r\n"
					case "EVAL":
						reply = evalReplyFn(int(evalCalls.Add(1)))
					default:
						reply = "+OK\r\n"
					}
					if _, err := conn.Write([]byte(reply)); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

func readRESPArray(br *bufio.Reader) ([]string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(hdr, "\r\n")
		if !strings.HasPrefix(hdr, "$") {
			args = append(args, hdr)
			continue
		}
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestRateLimitMiddlewareSourceHeadersCanceledAnd503(t *testing.T) {
	// Mock RESP responder handles SourceRedis (allow + deny) and SourceLease (chunk allow + deny).
	respAddr := startMinimalRESPResponder(t, func(callIdx int) string {
		switch callIdx {
		case 1:
			// SourceRedis allowed: {1, 4, 0, 1_000_000}
			return "*4\r\n:1\r\n:4\r\n:0\r\n:1000000\r\n"
		case 2:
			// SourceRedis denied: {0, 0, 2_000_000, 3_000_000}
			return "*4\r\n:0\r\n:0\r\n:2000000\r\n:3000000\r\n"
		case 3:
			// SourceLease chunk granted=2: {2, 0, 8}
			return "*3\r\n:2\r\n:0\r\n:8\r\n"
		default:
			// SourceLease denied: {0, 1_500_000, 0}
			return "*3\r\n:0\r\n:1500000\r\n:0\r\n"
		}
	})

	respClient, err := redisstore.New(config.RedisConfig{
		Addr:         respAddr,
		KeyPrefix:    "mwtest",
		PoolSize:     4,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolTimeout:  500 * time.Millisecond,
		OpTimeout:    500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("redisstore.New: %v", err)
	}
	defer respClient.Close()

	healthyDet, _ := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 5, ProbeInterval: time.Second, ProbeMaxInterval: 5 * time.Second,
	})
	degradedDet, _ := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 1, ProbeInterval: time.Hour, ProbeMaxInterval: time.Hour, InitialDegraded: true,
	})
	// Keep degradedDet skipped without probing by setting nextProbeAt far in future.
	degradedDet.Report(fmt.Errorf("seed"), false)
	_ = degradedDet.Admit(time.Now()) // claim initial probe so all subsequent calls Skip immediately

	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p1", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "pol_redis", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeFailClosed},
			{ID: "pol_lease", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 6, FailureMode: config.FailureModeLease},
			{ID: "pol_open", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeFailOpen},
			{ID: "pol_local", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 2, FailureMode: config.FailureModeBoundedLocal},
		},
		Routes: []config.RouteConfig{
			{ID: "r_redis", PathPrefix: "/redis", Pool: "p1", Policy: "pol_redis"},
			{ID: "r_lease", PathPrefix: "/lease", Pool: "p1", Policy: "pol_lease"},
			{ID: "r_open", PathPrefix: "/open", Pool: "p1", Policy: "pol_open"},
			{ID: "r_local", PathPrefix: "/local", Pool: "p1", Policy: "pol_local"},
		},
	}

	var logBuf syncSafeBuffer
	logger, _ := logging.New(config.LogConfig{Level: "debug", Format: "json"}, &logBuf)
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	snapHealthy, err := router.BuildSnapshotWithBackend(cfg, nil, logger, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: respClient,
		Detector:    healthyDet,
		Fallback:    config.FallbackConfig{ExpectedReplicas: 2, SafetyPercent: 100, LeaseTTL: time.Second},
	})
	if err != nil {
		t.Fatalf("snapHealthy: %v", err)
	}
	defer snapHealthy.CloseAllLimiters()
	hHealthy := middleware.RequestID()(middleware.RateLimit(routeLookupFromCtx, nil, logger)(backend))
	srvHealthy := router.New(snapHealthy, hHealthy)

	// 1. SourceRedis allowed & denied emit RateLimit-* headers.
	rec1 := httptest.NewRecorder()
	srvHealthy.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/redis", nil))
	if rec1.Code != http.StatusOK || rec1.Header().Get("RateLimit-Limit") != "5" || rec1.Header().Get("RateLimit-Remaining") != "4" {
		t.Fatalf("SourceRedis allow = %d headers=%v", rec1.Code, rec1.Header())
	}
	rec2 := httptest.NewRecorder()
	srvHealthy.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/redis", nil))
	if rec2.Code != http.StatusTooManyRequests || rec2.Header().Get("RateLimit-Limit") != "5" || rec2.Header().Get("Retry-After") != "2" {
		t.Fatalf("SourceRedis 429 = %d headers=%v", rec2.Code, rec2.Header())
	}

	// 2. SourceLease allowed omits RateLimit-* headers; 429 emits Retry-After ONLY.
	for i := 0; i < 2; i++ {
		recL := httptest.NewRecorder()
		srvHealthy.ServeHTTP(recL, httptest.NewRequest(http.MethodGet, "/lease", nil))
		if recL.Code != http.StatusOK || recL.Header().Get("RateLimit-Limit") != "" {
			t.Fatalf("SourceLease allow %d = %d headers=%v", i, recL.Code, recL.Header())
		}
	}
	recLDeny := httptest.NewRecorder()
	srvHealthy.ServeHTTP(recLDeny, httptest.NewRequest(http.MethodGet, "/lease", nil))
	if recLDeny.Code != http.StatusTooManyRequests || recLDeny.Header().Get("Retry-After") != "2" || recLDeny.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("SourceLease 429 = %d headers=%v", recLDeny.Code, recLDeny.Header())
	}

	// 3. Canceled request writes nothing and logs at debug.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	recCancel := httptest.NewRecorder()
	srvHealthy.ServeHTTP(recCancel, httptest.NewRequest(http.MethodGet, "/redis", nil).WithContext(cctx))
	if recCancel.Body.Len() != 0 {
		t.Fatalf("canceled request should write nothing, got body=%q", recCancel.Body.String())
	}
	if !strings.Contains(logBuf.String(), `"level":"DEBUG"`) || !strings.Contains(logBuf.String(), "canceled") {
		t.Fatalf("expected debug cancellation log, got:\n%s", logBuf.String())
	}

	// 4. Degraded fallback behaviors: fail_closed (503 + Retry-After: 1), fail_open (200 no headers), bounded_local (200/429 no RateLimit-*).
	snapDegraded, err := router.BuildSnapshotWithBackend(cfg, nil, logger, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: respClient,
		Detector:    degradedDet,
		Fallback:    config.FallbackConfig{ExpectedReplicas: 2, SafetyPercent: 100, LeaseTTL: time.Second},
	})
	if err != nil {
		t.Fatalf("snapDegraded: %v", err)
	}
	defer snapDegraded.CloseAllLimiters()
	srvDeg := router.New(snapDegraded, hHealthy)

	rec503 := httptest.NewRecorder()
	srvDeg.ServeHTTP(rec503, httptest.NewRequest(http.MethodGet, "/redis", nil))
	if rec503.Code != http.StatusServiceUnavailable || rec503.Header().Get("Retry-After") != "1" {
		t.Fatalf("fail_closed 503 = %d headers=%v", rec503.Code, rec503.Header())
	}

	recOpen := httptest.NewRecorder()
	srvDeg.ServeHTTP(recOpen, httptest.NewRequest(http.MethodGet, "/open", nil))
	if recOpen.Code != http.StatusOK || recOpen.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("fail_open allow = %d headers=%v", recOpen.Code, recOpen.Header())
	}

	recLocOK := httptest.NewRecorder()
	srvDeg.ServeHTTP(recLocOK, httptest.NewRequest(http.MethodGet, "/local", nil))
	if recLocOK.Code != http.StatusOK || recLocOK.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("bounded_local allow = %d headers=%v", recLocOK.Code, recLocOK.Header())
	}
	recLocDeny := httptest.NewRecorder()
	srvDeg.ServeHTTP(recLocDeny, httptest.NewRequest(http.MethodGet, "/local", nil))
	if recLocDeny.Code != http.StatusTooManyRequests || recLocDeny.Header().Get("Retry-After") == "" || recLocDeny.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("bounded_local 429 = %d headers=%v", recLocDeny.Code, recLocDeny.Header())
	}
}
