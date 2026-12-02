package redisstore_test

import (
	"context"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/contract"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func redisKey(t testing.TB, prefix, clientHash, policyID string, algo redisstore.Algo) string {
	t.Helper()
	kb, err := redisstore.NewKeyBuilder(prefix, policyID, algo)
	if err != nil {
		t.Fatalf("NewKeyBuilder: %v", err)
	}
	k, err := kb.Key(clientHash)
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	return k
}

func TestRedisTokenBucketSemantics(t *testing.T) {
	client, prefix := redistest.Connect(t)
	rdb := client.Cmdable().(*redis.Client)
	ctx := context.Background()

	t.Run("full_burst_readonly_denial_and_exact_refill", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		lim, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
			Rate:     10,
			Per:      time.Second,
			Burst:    5,
			PolicyID: "tb_sem",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewTokenBucketTest: %v", err)
		}

		// Starts full: 5 allowed, then denied.
		for i := 0; i < 5; i++ {
			d, err := lim.Allow(ctx, "client_a")
			if err != nil || !d.Allowed || d.Limit != 5 || d.Remaining != 4-i || d.RetryAfter != 0 {
				t.Fatalf("Allow(%d) = (%+v, %v)", i, d, err)
			}
			wantReset := time.Duration(i+1) * 100 * time.Millisecond
			if d.ResetAfter != wantReset {
				t.Fatalf("Allow(%d) ResetAfter = %v, want %v", i, d.ResetAfter, wantReset)
			}
		}

		fullKey := redisKey(t, prefix, "client_a", "tb_sem", redisstore.AlgoTokenBucket)
		wantTTL, err := redisstore.TokenBucketTTL(5, 10, time.Second, redisstore.DefaultMargin)
		if err != nil {
			t.Fatalf("TokenBucketTTL: %v", err)
		}
		pttlBefore, err := rdb.PTTL(ctx, fullKey).Result()
		if err != nil {
			t.Fatalf("PTTL: %v", err)
		}
		if pttlBefore <= wantTTL-time.Second || pttlBefore > wantTTL {
			t.Fatalf("PTTL = %v, want near %v", pttlBefore, wantTTL)
		}
		hashBefore, err := rdb.HGetAll(ctx, fullKey).Result()
		if err != nil {
			t.Fatalf("HGetAll before: %v", err)
		}

		// Denied requests perform zero writes and do not extend TTL.
		for i := 0; i < 10; i++ {
			denied, err := lim.Allow(ctx, "client_a")
			if err != nil {
				t.Fatalf("Allow(denied %d): %v", i, err)
			}
			if denied.Allowed || denied.Remaining != 0 || denied.RetryAfter != 100*time.Millisecond || denied.ResetAfter != 500*time.Millisecond {
				t.Fatalf("denied(%d) = %+v", i, denied)
			}
		}
		hashAfter, err := rdb.HGetAll(ctx, fullKey).Result()
		if err != nil {
			t.Fatalf("HGetAll after: %v", err)
		}
		if hashBefore["tokens"] != hashAfter["tokens"] || hashBefore["ts"] != hashAfter["ts"] {
			t.Fatalf("denied requests mutated Redis hash: before=%v after=%v", hashBefore, hashAfter)
		}
		pttlAfter, err := rdb.PTTL(ctx, fullKey).Result()
		if err != nil {
			t.Fatalf("PTTL after: %v", err)
		}
		if pttlAfter > pttlBefore {
			t.Fatalf("denied requests extended TTL: before=%v after=%v", pttlBefore, pttlAfter)
		}

		// 1us short of 100ms stays denied; 1us more allows cleanly.
		clk.Advance(100*time.Millisecond - time.Microsecond)
		stillDenied, err := lim.Allow(ctx, "client_a")
		if err != nil || stillDenied.Allowed || stillDenied.RetryAfter != time.Microsecond {
			t.Fatalf("at 99999us got (%+v, %v), want denied RetryAfter=1us", stillDenied, err)
		}
		clk.Advance(time.Microsecond)
		allowed, err := lim.Allow(ctx, "client_a")
		if err != nil || !allowed.Allowed || allowed.Remaining != 0 {
			t.Fatalf("at 100000us got (%+v, %v), want Allowed=true", allowed, err)
		}

		// Huge idle period caps cleanly at Burst.
		clk.Advance(24 * time.Hour)
		afterIdle, err := lim.Allow(ctx, "client_a")
		if err != nil || !afterIdle.Allowed || afterIdle.Remaining != 4 {
			t.Fatalf("after 24h idle got (%+v, %v), want Allowed=true Remaining=4", afterIdle, err)
		}
	})

	t.Run("partial_progress_retained_across_calls", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		lim, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
			Rate:     1,
			Per:      time.Second,
			Burst:    2,
			PolicyID: "tb_partial",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewTokenBucketTest: %v", err)
		}

		for i := 0; i < 2; i++ {
			if d, err := lim.Allow(ctx, "c1"); err != nil || !d.Allowed {
				t.Fatalf("drain %d: (%+v, %v)", i, d, err)
			}
		}
		clk.Advance(400 * time.Millisecond)
		d1, err := lim.Allow(ctx, "c1")
		if err != nil || d1.Allowed || d1.RetryAfter != 600*time.Millisecond {
			t.Fatalf("after 400ms: (%+v, %v)", d1, err)
		}
		clk.Advance(400 * time.Millisecond)
		d2, err := lim.Allow(ctx, "c1")
		if err != nil || d2.Allowed || d2.RetryAfter != 200*time.Millisecond {
			t.Fatalf("after 800ms: (%+v, %v)", d2, err)
		}
		clk.Advance(200 * time.Millisecond)
		d3, err := lim.Allow(ctx, "c1")
		if err != nil || !d3.Allowed {
			t.Fatalf("after 1000ms: (%+v, %v)", d3, err)
		}
	})

	t.Run("future_ts_and_lowered_capacity_clamp", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		limBig, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
			Rate:     10,
			Per:      time.Second,
			Burst:    10,
			PolicyID: "tb_clamp",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewTokenBucketTest big: %v", err)
		}
		// Consume 1 token -> 9000 milli-tokens stored.
		if d, err := limBig.Allow(ctx, "c_clamp"); err != nil || !d.Allowed || d.Remaining != 9 {
			t.Fatalf("limBig Allow: (%+v, %v)", d, err)
		}

		// Lower capacity config (Burst=4) on the same policy & key clamps excess tokens.
		limSmall, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
			Rate:     10,
			Per:      time.Second,
			Burst:    4,
			PolicyID: "tb_clamp",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewTokenBucketTest small: %v", err)
		}
		dClamped, err := limSmall.Allow(ctx, "c_clamp")
		if err != nil || !dClamped.Allowed || dClamped.Remaining != 3 || dClamped.Limit != 4 {
			t.Fatalf("clamped Allow = (%+v, %v), want Allowed=true Remaining=3 Limit=4", dClamped, err)
		}

		// Future ts does not wedge bucket: manually inject future ts + 0 tokens.
		futureKey := redisKey(t, prefix, "c_future", "tb_clamp", redisstore.AlgoTokenBucket)
		if err := rdb.HSet(ctx, futureKey, "tokens", 0, "ts", clk.Now().Add(10*time.Second).UnixMicro()).Err(); err != nil {
			t.Fatalf("HSet future ts: %v", err)
		}
		dDenied, err := limSmall.Allow(ctx, "c_future")
		if err != nil || dDenied.Allowed || dDenied.RetryAfter != 100*time.Millisecond {
			t.Fatalf("future ts Allow = (%+v, %v), want RetryAfter=100ms (skew clamped)", dDenied, err)
		}
		clk.Advance(100 * time.Millisecond)
		dRecov, err := limSmall.Allow(ctx, "c_future")
		if err != nil || !dRecov.Allowed {
			t.Fatalf("after 100ms recovery = (%+v, %v), want Allowed=true", dRecov, err)
		}
	})

	t.Run("boundary_just_below_2_pow_52_matches_bigint", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		// burst = 4_503_599, per = 1s => capMilli * perUs = 4_503_599_000_000_000 < 2^52.
		const burst = 4_503_599
		const rate = 1_000_000
		lim, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
			Rate:     rate,
			Per:      time.Second,
			Burst:    burst,
			PolicyID: "tb_bound",
		}, nil, func() int64 { return clk.Now().UnixMicro() })
		if err != nil {
			t.Fatalf("NewTokenBucketTest boundary: %v", err)
		}

		d1, err := lim.Allow(ctx, "bound")
		if err != nil || !d1.Allowed || d1.Remaining != burst-1 {
			t.Fatalf("d1 = (%+v, %v)", d1, err)
		}

		// Check ResetAfter matches Go big.Int reference: ceil(1000 * 1_000_000 / (rate*1000)) = 1 us.
		capMinusRem := big.NewInt(1000)
		perUs := big.NewInt(1_000_000)
		rateMilli := big.NewInt(rate * 1000)
		num := new(big.Int).Mul(capMinusRem, perUs)
		wantUs := new(big.Int).Add(num, new(big.Int).Sub(rateMilli, big.NewInt(1)))
		wantUs.Div(wantUs, rateMilli)
		if d1.ResetAfter != time.Duration(wantUs.Int64())*time.Microsecond {
			t.Fatalf("ResetAfter = %v, want %vus", d1.ResetAfter, wantUs.Int64())
		}
	})
}

func TestRedisTokenBucketContract(t *testing.T) {
	client, _ := redistest.Connect(t)
	var seq int
	contract.RunBehaviorTests(t, "redis_tokenbucket", func(t *testing.T, rate int, per time.Duration, burst int) (ratelimit.Limiter, func()) {
		t.Helper()
		seq++
		l, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
			Rate:     rate,
			Per:      per,
			Burst:    burst,
			PolicyID: "tb_contract_" + string(rune('a'+seq)),
		})
		if err != nil {
			t.Fatalf("NewTokenBucket: %v", err)
		}
		return l, func() {}
	})
}

func TestRedisNoScriptRecoveryOnScriptFlush(t *testing.T) {
	if os.Getenv("GATEWAY_TEST_REDIS_ALLOW_SCRIPT_FLUSH") != "1" {
		t.Skip("GATEWAY_TEST_REDIS_ALLOW_SCRIPT_FLUSH!=1; skipping live SCRIPT FLUSH test")
	}
	client, _ := redistest.Connect(t)
	rdb := client.Cmdable().(*redis.Client)
	ctx := context.Background()

	lim, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
		Rate:     10,
		Per:      time.Second,
		Burst:    5,
		PolicyID: "tb_flush",
	})
	if err != nil {
		t.Fatalf("NewTokenBucket: %v", err)
	}
	if err := lim.Preload(ctx); err != nil {
		t.Fatalf("Preload: %v", err)
	}
	if err := rdb.ScriptFlush(ctx).Err(); err != nil {
		t.Fatalf("ScriptFlush: %v", err)
	}

	d, err := lim.Allow(ctx, "flush_client")
	if err != nil || !d.Allowed {
		t.Fatalf("Allow immediately after SCRIPT FLUSH failed: (%+v, %v)", d, err)
	}
}
