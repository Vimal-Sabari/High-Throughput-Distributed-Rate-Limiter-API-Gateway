package policy_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func TestBuildRegistryWithOptionsValidationAndBounds(t *testing.T) {
	cfg := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "free", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5},
		},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p", Policy: "free"}},
	}

	if _, err := policy.BuildRegistryWithOptions(cfg, policy.BuildOptions{Backend: "bogus"}, nil); err == nil {
		t.Fatal("expected error for unsupported backend")
	}
	if _, err := policy.BuildRegistryWithOptions(cfg, policy.BuildOptions{Backend: config.LimiterBackendRedis}, nil); err == nil {
		t.Fatal("expected error for redis backend with nil RedisClient")
	}

	client, err := redisstore.New(config.RedisConfig{
		Addr:         "127.0.0.1:6379",
		KeyPrefix:    "rl",
		PoolSize:     4,
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
		PoolTimeout:  100 * time.Millisecond,
		OpTimeout:    100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("redisstore.New: %v", err)
	}
	defer client.Close()

	// Exceeds 2^52 intermediate bound -> rejected cleanly as constructor validation error.
	badTB := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "huge", Algorithm: "token_bucket", Limit: 4_503_600, Per: "1s", Burst: 4_503_600},
		},
	}
	_, err = policy.BuildRegistryWithOptions(badTB, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "2^52") {
		t.Fatalf("expected 2^52 constructor error, got %v", err)
	}

	// Exceeds SlidingWindow DefaultMaxLimit -> rejected cleanly.
	badSWL := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "huge_swl", Algorithm: "sliding_window", Limit: 100_001, Window: "1m"},
		},
	}
	_, err = policy.BuildRegistryWithOptions(badSWL, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil)
	if err == nil {
		t.Fatal("expected MaxLimit error for sliding_window Limit=100001")
	}

	// Valid registry builds and preserves prev unchanged when a bad reload is attempted.
	goodReg, err := policy.BuildRegistryWithOptions(cfg, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil)
	if err != nil {
		t.Fatalf("valid redis BuildRegistryWithOptions failed: %v", err)
	}
	if _, err := policy.BuildRegistryWithOptions(badTB, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, goodReg); err == nil {
		t.Fatal("expected reload build error for invalid policy")
	}
	if _, ok := goodReg.Limiter("free"); !ok {
		t.Fatal("previous registry must remain valid after failed build")
	}

	// bounded_local and lease require ExpectedReplicas >= 1 under backend=redis.
	blCfg := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "bl", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeBoundedLocal},
		},
	}
	if _, err := policy.BuildRegistryWithOptions(blCfg, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil); err == nil {
		t.Fatal("expected ExpectedReplicas >= 1 error for bounded_local")
	}

	leaseCfg := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "le", Algorithm: "token_bucket", Limit: 10, Per: "1s", Burst: 5, FailureMode: config.FailureModeLease},
		},
	}
	if _, err := policy.BuildRegistryWithOptions(leaseCfg, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil); err == nil {
		t.Fatal("expected ExpectedReplicas >= 1 error for lease")
	}

	// Valid bounded_local builds and preserves local fallback across unchanged reload.
	fbOpts := policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
		Detector: func() *fallback.Detector {
			d, _ := fallback.NewDetector(fallback.DetectorConfig{
				FailureThreshold: 1, ProbeInterval: time.Hour, ProbeMaxInterval: time.Hour, InitialDegraded: true,
			})
			return d
		}(),
		Fallback: config.FallbackConfig{ExpectedReplicas: 2, SafetyPercent: 100},
	}
	blReg1, err := policy.BuildRegistryWithOptions(blCfg, fbOpts, nil)
	if err != nil {
		t.Fatalf("blReg1: %v", err)
	}
	defer blReg1.CloseAll()

	// Drain local fallback (burst_l = floor(5*100/200) = 2) while detector is Degraded.
	limBL1, _ := blReg1.Limiter("bl")
	for i := 0; i < 2; i++ {
		if d, err := limBL1.Allow(context.Background(), "c_bl"); err != nil || !d.Allowed {
			t.Fatalf("blReg1 allow %d: (%+v, %v)", i, d, err)
		}
	}
	blReg2, err := policy.BuildRegistryWithOptions(blCfg, fbOpts, blReg1)
	if err != nil {
		t.Fatalf("blReg2: %v", err)
	}
	blReg1.CloseUnused(blReg2)
	defer blReg2.CloseAll()
	limBL2, _ := blReg2.Limiter("bl")
	if d, err := limBL2.Allow(context.Background(), "c_bl"); err != nil || d.Allowed {
		t.Fatalf("expected reused local fallback to remain drained after reload, got (%+v, %v)", d, err)
	}
}

func TestRedisRegistryStateCarryOverAndCloseSafety(t *testing.T) {
	client, _ := redistest.Connect(t)
	ctx := context.Background()

	cfg1 := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "shared", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 5},
			{ID: "swl", Algorithm: "sliding_window", Limit: 4, Window: "1m"},
		},
	}
	reg1, err := policy.BuildRegistryWithOptions(cfg1, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, nil)
	if err != nil {
		t.Fatalf("reg1: %v", err)
	}
	reg1.Preload(ctx, nil)

	lim1, _ := reg1.Limiter("shared")
	for i := 0; i < 4; i++ {
		d, err := lim1.Allow(ctx, "client_x")
		if err != nil || !d.Allowed {
			t.Fatalf("initial Allow %d: (%+v, %v)", i, d, err)
		}
	}

	// Reload under SAME policy ID with lower burst=2 -> Redis keeps 1 remaining token (clamped to new burst).
	cfg2 := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "shared", Algorithm: "token_bucket", Limit: 1, Per: "1h", Burst: 2},
			{ID: "swl", Algorithm: "sliding_window", Limit: 4, Window: "1m"},
		},
	}
	reg2, err := policy.BuildRegistryWithOptions(cfg2, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, reg1)
	if err != nil {
		t.Fatalf("reg2: %v", err)
	}
	// Closing unused old Redis limiters must NEVER close the shared Redis client.
	reg1.CloseUnused(reg2)
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("CloseUnused closed shared Redis client: %v", err)
	}

	lim2, _ := reg2.Limiter("shared")
	dAfter, err := lim2.Allow(ctx, "client_x")
	if err != nil || !dAfter.Allowed || dAfter.Remaining != 0 {
		t.Fatalf("expected remaining 1->0 carried over across same-ID reload, got (%+v, %v)", dAfter, err)
	}
	dDenied, err := lim2.Allow(ctx, "client_x")
	if err != nil || dDenied.Allowed {
		t.Fatalf("expected bucket exhausted after carried-over 5th token, got (%+v, %v)", dDenied, err)
	}

	// Changing ALGORITHM under the same ID changes key suffix (:tb -> :swl) so state starts fresh.
	cfg3 := config.RoutesConfig{
		Policies: []config.PolicyConfig{
			{ID: "shared", Algorithm: "sliding_window", Limit: 3, Window: "1m"},
		},
	}
	reg3, err := policy.BuildRegistryWithOptions(cfg3, policy.BuildOptions{
		Backend:     config.LimiterBackendRedis,
		RedisClient: client,
	}, reg2)
	if err != nil {
		t.Fatalf("reg3: %v", err)
	}
	lim3, _ := reg3.Limiter("shared")
	dFresh, err := lim3.Allow(ctx, "client_x")
	if err != nil || !dFresh.Allowed || dFresh.Remaining != 2 {
		t.Fatalf("algorithm change should start fresh with Remaining=2, got (%+v, %v)", dFresh, err)
	}
}
