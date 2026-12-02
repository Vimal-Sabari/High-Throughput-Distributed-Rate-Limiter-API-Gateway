package redisstore_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

type cmdStat struct {
	calls int64
	usec  float64
}

func readCommandStats(t testing.TB, rdb *redis.Client) map[string]cmdStat {
	t.Helper()
	info, err := rdb.Info(context.Background(), "commandstats").Result()
	if err != nil {
		t.Fatalf("INFO commandstats: %v", err)
	}
	stats := make(map[string]cmdStat)
	for _, raw := range strings.Split(info, "\n") {
		line := strings.TrimSpace(raw)
		if !strings.HasPrefix(line, "cmdstat_") {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		cmd := line[:colon]
		var st cmdStat
		for _, kv := range strings.Split(line[colon+1:], ",") {
			if v, ok := strings.CutPrefix(kv, "calls="); ok {
				st.calls, _ = strconv.ParseInt(v, 10, 64)
			} else if v, ok := strings.CutPrefix(kv, "usec="); ok {
				st.usec, _ = strconv.ParseFloat(v, 64)
			}
		}
		stats[cmd] = st
	}
	return stats
}

func reportServerScriptStats(b *testing.B, before, after map[string]cmdStat) {
	b.Helper()
	for _, cmd := range []string{"cmdstat_evalsha", "cmdstat_eval"} {
		a := after[cmd]
		bf := before[cmd]
		dCalls := a.calls - bf.calls
		dUsec := a.usec - bf.usec
		if dCalls > 0 {
			b.ReportMetric(dUsec/float64(dCalls), cmd+"_srv_us/op")
		}
	}
}

func logBenchEnvironment(b *testing.B, client *redisstore.Client) {
	b.Helper()
	ver, _ := client.ServerVersion(context.Background())
	b.Logf("env: go=%s os=%s/%s gomaxprocs=%d pool_size=%d redis_version=%s",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), client.Config().PoolSize, ver)
}

func BenchmarkRedisTokenBucketHotKeyParallel(b *testing.B) {
	client, _ := redistest.Connect(b)
	rdb := client.Cmdable().(*redis.Client)
	logBenchEnvironment(b, client)

	lim, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
		Rate:     1_000_000,
		Per:      time.Second,
		Burst:    1_000_000,
		PolicyID: "bench_tb_hot",
	})
	if err != nil {
		b.Fatalf("NewTokenBucket: %v", err)
	}
	if err := lim.Preload(context.Background()); err != nil {
		b.Fatalf("Preload: %v", err)
	}

	before := readCommandStats(b, rdb)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := lim.Allow(ctx, "hotkey"); err != nil {
				b.Fatalf("Allow: %v", err)
			}
		}
	})
	b.StopTimer()
	after := readCommandStats(b, rdb)
	reportServerScriptStats(b, before, after)
}

func BenchmarkRedisTokenBucketManyKeysParallel(b *testing.B) {
	client, _ := redistest.Connect(b)
	rdb := client.Cmdable().(*redis.Client)

	lim, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
		Rate:     1000,
		Per:      time.Second,
		Burst:    1000,
		PolicyID: "bench_tb_many",
	})
	if err != nil {
		b.Fatalf("NewTokenBucket: %v", err)
	}
	if err := lim.Preload(context.Background()); err != nil {
		b.Fatalf("Preload: %v", err)
	}

	var keySeq atomic.Uint64
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = fmt.Sprintf("client_%04d", i)
	}

	before := readCommandStats(b, rdb)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			k := keys[keySeq.Add(1)&4095]
			if _, err := lim.Allow(ctx, k); err != nil {
				b.Fatalf("Allow: %v", err)
			}
		}
	})
	b.StopTimer()
	after := readCommandStats(b, rdb)
	reportServerScriptStats(b, before, after)
}

func BenchmarkRedisSlidingWindowHotKeyParallel(b *testing.B) {
	client, _ := redistest.Connect(b)
	rdb := client.Cmdable().(*redis.Client)

	lim, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
		Limit:    10_000,
		Window:   time.Minute,
		PolicyID: "bench_swl_hot",
	})
	if err != nil {
		b.Fatalf("NewSlidingWindow: %v", err)
	}
	if err := lim.Preload(context.Background()); err != nil {
		b.Fatalf("Preload: %v", err)
	}

	before := readCommandStats(b, rdb)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := lim.Allow(ctx, "hotkey"); err != nil {
				b.Fatalf("Allow: %v", err)
			}
		}
	})
	b.StopTimer()
	after := readCommandStats(b, rdb)
	reportServerScriptStats(b, before, after)
}

func BenchmarkRedisSlidingWindowManyKeysParallel(b *testing.B) {
	client, _ := redistest.Connect(b)
	rdb := client.Cmdable().(*redis.Client)

	lim, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
		Limit:    1000,
		Window:   time.Minute,
		PolicyID: "bench_swl_many",
	})
	if err != nil {
		b.Fatalf("NewSlidingWindow: %v", err)
	}
	if err := lim.Preload(context.Background()); err != nil {
		b.Fatalf("Preload: %v", err)
	}

	var keySeq atomic.Uint64
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = fmt.Sprintf("client_%04d", i)
	}

	before := readCommandStats(b, rdb)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			k := keys[keySeq.Add(1)&4095]
			if _, err := lim.Allow(ctx, k); err != nil {
				b.Fatalf("Allow: %v", err)
			}
		}
	})
	b.StopTimer()
	after := readCommandStats(b, rdb)
	reportServerScriptStats(b, before, after)
}

func BenchmarkRedisSlidingWindowLimitScaling(b *testing.B) {
	limits := []int{10, 100, 1000, 10000}
	for _, limit := range limits {
		b.Run(fmt.Sprintf("limit_%d", limit), func(b *testing.B) {
			client, prefix := redistest.Connect(b)
			rdb := client.Cmdable().(*redis.Client)
			ctx := context.Background()
			policyID := fmt.Sprintf("bench_scale_%d", limit)

			lim, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
				Limit:    limit,
				Window:   time.Hour,
				PolicyID: policyID,
			})
			if err != nil {
				b.Fatalf("NewSlidingWindow: %v", err)
			}
			if err := lim.Preload(ctx); err != nil {
				b.Fatalf("Preload: %v", err)
			}

			// Pre-populate the ZSET up to Limit so benchmark measures full-log O(log N) operations.
			for i := 0; i < limit; i++ {
				if _, err := lim.Allow(ctx, "scale_key"); err != nil {
					b.Fatalf("populate %d: %v", i, err)
				}
			}

			key := redisKey(b, prefix, "scale_key", policyID, redisstore.AlgoSlidingWindow)
			memBytes, err := rdb.MemoryUsage(ctx, key).Result()
			if err != nil {
				b.Logf("MEMORY USAGE failed: %v", err)
			} else {
				b.ReportMetric(float64(memBytes), "redis_bytes")
			}

			before := readCommandStats(b, rdb)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := lim.Allow(ctx, "scale_key"); err != nil {
					b.Fatalf("Allow: %v", err)
				}
			}
			b.StopTimer()
			after := readCommandStats(b, rdb)
			reportServerScriptStats(b, before, after)
		})
	}
}
