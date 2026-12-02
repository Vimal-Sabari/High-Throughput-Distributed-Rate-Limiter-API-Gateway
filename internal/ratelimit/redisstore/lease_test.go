package redisstore_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func TestLeaseScriptInvariantsAndReplyParsing(t *testing.T) {
	src := redisstore.ProductionLeaseLua()
	if strings.Contains(src, "%") {
		t.Fatal("lease.lua must not use %% operator")
	}
	if strings.Count(src, "-- TIME_SOURCE") != 1 {
		t.Fatal("lease.lua must have exactly 1 -- TIME_SOURCE marker")
	}
	if _, err := redisstore.BuildTestScriptForTest(src, 6); err != nil {
		t.Fatalf("BuildTestScriptForTest(lease.lua): %v", err)
	}

	g, err := redisstore.ParseLeaseReplyForTest([]any{int64(3), int64(0), int64(7)}, 5)
	if err != nil || g.Granted != 3 || g.RetryAfter != 0 || g.Remaining != 7 {
		t.Fatalf("valid parse got (%+v, %v)", g, err)
	}

	for _, bad := range []any{
		nil,
		[]any{int64(1), int64(0)},
		[]any{int64(6), int64(0), int64(0)}, // > maxWant=5
		[]any{int64(1), int64(-1), int64(0)},
		[]any{"1", int64(0), int64(0)},
	} {
		if _, err := redisstore.ParseLeaseReplyForTest(bad, 5); !errors.Is(err, redisstore.ErrUnexpectedReply) {
			t.Errorf("ParseLeaseReply(%#v) err = %v, want ErrUnexpectedReply", bad, err)
		}
	}
}

func TestLeaseScriptSingleTokenEquivalenceAndChunkDeduction(t *testing.T) {
	client, prefix := redistest.Connect(t)
	rdb := client.Cmdable().(*redis.Client)
	ctx := context.Background()

	// 1. Seeded equivalence: acquiring want=1 via lease.lua matches tokenbucket.lua step-for-step.
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed=%d", seed)
	rng := rand.New(rand.NewPCG(seed, seed^0xa5a5a5a55a5a5a5a))
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	timeFn := func() int64 { return clk.Now().UnixMicro() }

	tb, err := redisstore.NewTokenBucketTest(client, redisstore.TokenBucketConfig{
		Rate:     10,
		Per:      time.Second,
		Burst:    5,
		PolicyID: "lease_eq_tb",
	}, nil, timeFn)
	if err != nil {
		t.Fatalf("NewTokenBucketTest: %v", err)
	}
	la, err := redisstore.NewLeaseAcquirerTest(client, redisstore.LeaseConfig{
		Rate:     10,
		Per:      time.Second,
		Burst:    5,
		Want:     1,
		PolicyID: "lease_eq_la",
	}, nil, timeFn)
	if err != nil {
		t.Fatalf("NewLeaseAcquirerTest: %v", err)
	}

	for step := 0; step < 300; step++ {
		clk.Advance(time.Duration(rng.IntN(250)) * time.Millisecond)
		want, err := tb.Allow(ctx, "eq_client")
		if err != nil {
			t.Fatalf("step %d tb.Allow: %v", step, err)
		}
		got, err := la.Acquire(ctx, "eq_client")
		if err != nil {
			t.Fatalf("step %d la.Acquire: %v", step, err)
		}
		if (got.Granted == 1) != want.Allowed || got.Remaining != want.Remaining || got.RetryAfter != want.RetryAfter {
			t.Fatalf("step %d mismatch: lease=%+v tb=%+v", step, got, want)
		}
	}

	// 2. Exact chunk deduction (HGET before/after) and zero-write on granted==0.
	clk2 := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	laChunk, err := redisstore.NewLeaseAcquirerTest(client, redisstore.LeaseConfig{
		Rate:     1,
		Per:      time.Hour,
		Burst:    7,
		Want:     4,
		PolicyID: "lease_chunk",
	}, nil, func() int64 { return clk2.Now().UnixMicro() })
	if err != nil {
		t.Fatalf("NewLeaseAcquirerTest chunk: %v", err)
	}

	g1, err := laChunk.Acquire(ctx, "c_chunk")
	if err != nil || g1.Granted != 4 || g1.Remaining != 3 {
		t.Fatalf("g1 = (%+v, %v), want granted=4 rem=3", g1, err)
	}
	key := redisKey(t, prefix, "c_chunk", "lease_chunk", redisstore.AlgoTokenBucket)
	tokens1, err := rdb.HGet(ctx, key, "tokens").Result()
	if err != nil || tokens1 != "3000" {
		t.Fatalf("after 1st chunk HGET tokens = %q, err=%v, want \"3000\"", tokens1, err)
	}

	// Second chunk wants 4, only 3 available -> grants partial chunk of 3!
	g2, err := laChunk.Acquire(ctx, "c_chunk")
	if err != nil || g2.Granted != 3 || g2.Remaining != 0 {
		t.Fatalf("g2 = (%+v, %v), want granted=3 rem=0", g2, err)
	}
	tokens2, err := rdb.HGet(ctx, key, "tokens").Result()
	if err != nil || tokens2 != "0" {
		t.Fatalf("after 2nd chunk HGET tokens = %q, err=%v, want \"0\"", tokens2, err)
	}

	// Third chunk: granted == 0 -> writes nothing and preserves HGETALL & PTTL.
	pttlBefore, _ := rdb.PTTL(ctx, key).Result()
	hashBefore, _ := rdb.HGetAll(ctx, key).Result()
	g3, err := laChunk.Acquire(ctx, "c_chunk")
	if err != nil || g3.Granted != 0 || g3.RetryAfter <= 0 {
		t.Fatalf("g3 = (%+v, %v), want granted=0 retry>0", g3, err)
	}
	hashAfter, _ := rdb.HGetAll(ctx, key).Result()
	pttlAfter, _ := rdb.PTTL(ctx, key).Result()
	if hashBefore["tokens"] != hashAfter["tokens"] || hashBefore["ts"] != hashAfter["ts"] {
		t.Fatalf("granted=0 modified hash: before=%v after=%v", hashBefore, hashAfter)
	}
	if pttlAfter > pttlBefore {
		t.Fatalf("granted=0 extended TTL: before=%v after=%v", pttlBefore, pttlAfter)
	}
}
