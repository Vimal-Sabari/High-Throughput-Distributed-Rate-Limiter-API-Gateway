package redisstore_test

import (
	"context"
	"errors"
	"math"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

type fakeScripter struct {
	evalShaFn func(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd
	evalFn    func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd
	loadFn    func(ctx context.Context, script string) *redis.StringCmd
}

func (f *fakeScripter) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if f.evalFn != nil {
		return f.evalFn(ctx, script, keys, args...)
	}
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(errors.New("Eval not stubbed"))
	return cmd
}

func (f *fakeScripter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	if f.evalShaFn != nil {
		return f.evalShaFn(ctx, sha1, keys, args...)
	}
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(errors.New("EvalSha not stubbed"))
	return cmd
}

func (f *fakeScripter) EvalRO(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	return redis.NewCmd(ctx)
}

func (f *fakeScripter) EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	return redis.NewCmd(ctx)
}

func (f *fakeScripter) ScriptExists(ctx context.Context, hashes ...string) *redis.BoolSliceCmd {
	return redis.NewBoolSliceCmd(ctx)
}

func (f *fakeScripter) ScriptLoad(ctx context.Context, script string) *redis.StringCmd {
	if f.loadFn != nil {
		return f.loadFn(ctx, script)
	}
	return redis.NewStringCmd(ctx)
}

func TestEmbeddedLuaScriptInvariants(t *testing.T) {
	scripts := map[string]string{
		"tokenbucket":   redisstore.ProductionTokenBucketLua(),
		"slidingwindow": redisstore.ProductionSlidingWindowLua(),
	}

	for name, src := range scripts {
		t.Run(name, func(t *testing.T) {
			if c := strings.Count(src, "-- TIME_SOURCE"); c != 1 {
				t.Fatalf("expected 1 TIME_SOURCE marker, got %d", c)
			}
			if strings.Contains(src, "%") {
				t.Fatalf("%s script must not use %% operator", name)
			}

			lines := strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n")
			codeLines := 0
			timeLineIdx := -1
			firstWriteIdx := -1
			for i, raw := range lines {
				line := strings.TrimSpace(raw)
				if line == "" || strings.HasPrefix(line, "--") {
					continue
				}
				codeLines++
				if strings.Contains(line, "redis.call('TIME')") {
					timeLineIdx = i
				}
				for _, writeCmd := range []string{"'HSET'", "'PEXPIRE'", "'ZADD'", "'ZREMRANGEBYSCORE'"} {
					if strings.Contains(line, writeCmd) && firstWriteIdx == -1 {
						firstWriteIdx = i
					}
				}
			}
			if codeLines > 40 {
				t.Fatalf("%s has %d non-comment Lua lines, want <= 40", name, codeLines)
			}
			if timeLineIdx == -1 {
				t.Fatalf("%s missing TIME call", name)
			}
			if firstWriteIdx != -1 && timeLineIdx > firstWriteIdx {
				t.Fatalf("%s calls TIME (line %d) after write command (line %d)", name, timeLineIdx, firstWriteIdx)
			}

			testSrc, err := redisstore.BuildTestScriptForTest(src, 5)
			if err != nil {
				t.Fatalf("BuildTestScript: %v", err)
			}
			if strings.Contains(testSrc, "redis.call('TIME')") {
				t.Fatal("test variant still contains redis.call('TIME')")
			}
			if !strings.Contains(testSrc, "tonumber(ARGV[5])") {
				t.Fatal("test variant missing tonumber(ARGV[5])")
			}
		})
	}

	if _, err := redisstore.BuildTestScriptForTest("local x = 1", 5); err == nil {
		t.Fatal("expected error when TIME_SOURCE marker missing")
	}
	if _, err := redisstore.BuildTestScriptForTest("-- TIME_SOURCE\na\n-- TIME_SOURCE\nb", 5); err == nil {
		t.Fatal("expected error when TIME_SOURCE marker duplicated")
	}
}

func TestParseScriptReplyStrict(t *testing.T) {
	allowed, rem, retry, reset, err := redisstore.ParseScriptReplyForTest([]any{int64(1), int64(4), int64(0), int64(1500)})
	if err != nil {
		t.Fatalf("valid reply unexpected error: %v", err)
	}
	if !allowed || rem != 4 || retry != 0 || reset != 1500*time.Microsecond {
		t.Fatalf("got (%v, %d, %v, %v)", allowed, rem, retry, reset)
	}

	badReplies := []any{
		nil,
		"OK",
		[]any{int64(1), int64(2), int64(3)},
		[]any{int64(1), int64(2), int64(3), int64(4), int64(5)},
		[]any{"1", int64(0), int64(0), int64(0)},
		[]any{float64(1), int64(0), int64(0), int64(0)},
		[]any{int64(2), int64(0), int64(0), int64(0)},
		[]any{int64(1), int64(-1), int64(0), int64(0)},
		[]any{int64(0), int64(0), int64(-5), int64(0)},
		[]any{int64(0), int64(0), int64(0), int64(math.MaxInt64/int64(time.Microsecond) + 1)},
	}
	for i, bad := range badReplies {
		_, _, _, _, err := redisstore.ParseScriptReplyForTest(bad)
		if !errors.Is(err, redisstore.ErrUnexpectedReply) {
			t.Errorf("case %d (%#v): err = %v, want ErrUnexpectedReply", i, bad, err)
		}
	}
}

func TestLimiterValidationAnd2Pow52Bounds(t *testing.T) {
	c, err := redisstore.New(baseClientConfig("127.0.0.1:6379"))
	if err != nil {
		t.Fatalf("New client: %v", err)
	}
	defer c.Close()

	if _, err := redisstore.NewTokenBucket(nil, redisstore.TokenBucketConfig{Rate: 1, Per: time.Second, Burst: 1, PolicyID: "p"}); err == nil {
		t.Fatal("expected error for nil client")
	}
	if _, err := redisstore.NewSlidingWindow(nil, redisstore.SlidingWindowConfig{Limit: 1, Window: time.Second, PolicyID: "p"}); err == nil {
		t.Fatal("expected error for nil client")
	}

	// Token bucket: capacity_milli * per_us >= 2^52 must fail with clear 2^52 message.
	// 2^52 = 4_503_599_627_370_496. With per = 1s (1e6 us) and rate = 4_503_600:
	//   burst = 4_503_600 => capacity_milli * per_us = 4_503_600_000_000_000 >= 2^52.
	_, err = redisstore.NewTokenBucket(c, redisstore.TokenBucketConfig{
		Rate:     4_503_600,
		Per:      time.Second,
		Burst:    4_503_600,
		PolicyID: "free",
	})
	if !errors.Is(err, redisstore.ErrLuaPrecisionBound) || !strings.Contains(err.Error(), "2^52") {
		t.Fatalf("expected ErrLuaPrecisionBound naming 2^52, got: %v", err)
	}

	// Just below 2^52: burst = 4_503_599, per = 1s => 4_503_599_000_000_000 < 2^52.
	if _, err := redisstore.NewTokenBucket(c, redisstore.TokenBucketConfig{
		Rate:     4_503_599,
		Per:      time.Second,
		Burst:    4_503_599,
		PolicyID: "free",
	}); err != nil {
		t.Fatalf("boundary below 2^52 rejected: %v", err)
	}

	// Sliding window: MaxLimit enforcement & 2^52 window_us bound.
	if _, err := redisstore.NewSlidingWindow(c, redisstore.SlidingWindowConfig{
		Limit:    100_001,
		Window:   time.Minute,
		PolicyID: "pro",
	}); err == nil {
		t.Fatal("expected error when Limit exceeds DefaultMaxLimit")
	}

	// window_us = 2^52 us exceeds MaxInt64 ns too, so check via large window < MaxInt64 ns (e.g. 5e15 us):
	// 5e15 us = 5e18 ns (< MaxInt64 9.22e18 ns) but >= 2^52 us (4.503e15 us).
	_, err = redisstore.NewSlidingWindow(c, redisstore.SlidingWindowConfig{
		Limit:    10,
		Window:   5_000_000_000_000_000 * time.Microsecond,
		PolicyID: "pro",
	})
	if !errors.Is(err, redisstore.ErrLuaPrecisionBound) || !strings.Contains(err.Error(), "2^52") {
		t.Fatalf("expected ErrLuaPrecisionBound for SWL window_us >= 2^52, got: %v", err)
	}

	// Sub-microsecond durations rejected.
	if _, err := redisstore.NewTokenBucket(c, redisstore.TokenBucketConfig{
		Rate: 1, Per: 1500 * time.Nanosecond, Burst: 1, PolicyID: "p",
	}); err == nil {
		t.Fatal("expected error for sub-microsecond Per")
	}
	if _, err := redisstore.NewSlidingWindow(c, redisstore.SlidingWindowConfig{
		Limit: 1, Window: 1500 * time.Nanosecond, PolicyID: "p",
	}); err == nil {
		t.Fatal("expected error for sub-microsecond Window")
	}
}

func TestUnexpectedReplyAndNoScriptFallbackFakeScripter(t *testing.T) {
	c, err := redisstore.New(baseClientConfig("127.0.0.1:6379"))
	if err != nil {
		t.Fatalf("New client: %v", err)
	}
	defer c.Close()

	// Unexpected reply shape returns ErrUnexpectedReply and zero Decision.
	badScripter := &fakeScripter{
		evalShaFn: func(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
			cmd := redis.NewCmd(ctx)
			cmd.SetVal("not-an-array")
			return cmd
		},
	}
	tbBad, err := redisstore.NewTokenBucketTest(c, redisstore.TokenBucketConfig{
		Rate: 10, Per: time.Second, Burst: 5, PolicyID: "free",
	}, badScripter, nil)
	if err != nil {
		t.Fatalf("NewTokenBucketTest: %v", err)
	}
	dec, err := tbBad.Allow(context.Background(), "clienthash")
	if !errors.Is(err, redisstore.ErrUnexpectedReply) {
		t.Fatalf("Allow err = %v, want ErrUnexpectedReply", err)
	}
	if dec != (struct {
		Allowed    bool
		Limit      int
		Remaining  int
		RetryAfter time.Duration
		ResetAfter time.Duration
	}{}) {
		t.Fatalf("expected zero Decision on error, got %+v", dec)
	}

	// Verify Script.Run falls back from NOSCRIPT EvalSha to Eval in go-redis v9.24.1.
	var evalShaCalls, evalCalls atomic.Int32
	fallbackScripter := &fakeScripter{
		evalShaFn: func(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
			evalShaCalls.Add(1)
			cmd := redis.NewCmd(ctx)
			cmd.SetErr(redis.ErrNoScript)
			return cmd
		},
		evalFn: func(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
			evalCalls.Add(1)
			cmd := redis.NewCmd(ctx)
			cmd.SetVal([]any{int64(1), int64(4), int64(0), int64(100000)})
			return cmd
		},
	}
	swFallback, err := redisstore.NewSlidingWindowTest(c, redisstore.SlidingWindowConfig{
		Limit: 5, Window: time.Second, PolicyID: "pro",
	}, fallbackScripter, nil)
	if err != nil {
		t.Fatalf("NewSlidingWindowTest: %v", err)
	}
	dec, err = swFallback.Allow(context.Background(), "clienthash")
	if err != nil {
		t.Fatalf("Allow with NOSCRIPT fallback failed: %v", err)
	}
	if !dec.Allowed || dec.Remaining != 4 {
		t.Fatalf("unexpected decision: %+v", dec)
	}
	if evalShaCalls.Load() != 1 || evalCalls.Load() != 1 {
		t.Fatalf("expected 1 EvalSha + 1 Eval fallback, got %d EvalSha, %d Eval", evalShaCalls.Load(), evalCalls.Load())
	}
}

func TestRedisLimiterFailurePathsWithoutServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	cfg := baseClientConfig(closedAddr)
	cfg.DialTimeout = 100 * time.Millisecond
	cfg.OpTimeout = 120 * time.Millisecond
	c, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("New client: %v", err)
	}
	defer c.Close()

	tb, err := redisstore.NewTokenBucket(c, redisstore.TokenBucketConfig{
		Rate: 10, Per: time.Second, Burst: 5, PolicyID: "free",
	})
	if err != nil {
		t.Fatalf("NewTokenBucket: %v", err)
	}
	sw, err := redisstore.NewSlidingWindow(c, redisstore.SlidingWindowConfig{
		Limit: 5, Window: time.Second, PolicyID: "pro",
	})
	if err != nil {
		t.Fatalf("NewSlidingWindow: %v", err)
	}

	// Unreachable port -> KindUnavailable within bounded time, zero Decision.
	start := time.Now()
	dec, err := tb.Allow(context.Background(), "abc123")
	if !redisstore.IsKind(err, redisstore.KindUnavailable) || dec.Allowed || dec.Limit != 0 {
		t.Fatalf("TB closed port got dec=%+v err=%v", dec, err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("TB closed port took %v > 1s", time.Since(start))
	}

	// Canceled context -> KindCanceled, zero Decision.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	dec, err = sw.Allow(canceledCtx, "abc123")
	if !redisstore.IsKind(err, redisstore.KindCanceled) || dec.Allowed || dec.Limit != 0 {
		t.Fatalf("SWL canceled ctx got dec=%+v err=%v", dec, err)
	}

	// Invalid client hash rejected locally before touching Redis.
	dec, err = tb.Allow(context.Background(), "bad:hash")
	if !errors.Is(err, redisstore.ErrInvalidKeyComponent) || dec.Limit != 0 {
		t.Fatalf("invalid hash got dec=%+v err=%v", dec, err)
	}
}
