package redisstore_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func TestRealRedisPoolStatsPopulated(t *testing.T) {
	addr := os.Getenv("GATEWAY_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("GATEWAY_TEST_REDIS_ADDR not set; skipping real-Redis pool stats check")
	}

	client, err := redisstore.New(config.RedisConfig{
		Addr:         addr,
		Password:     os.Getenv("GATEWAY_TEST_REDIS_PASSWORD"),
		DB:           0,
		KeyPrefix:    "m14pool",
		PoolSize:     4,
		MinIdleConns: 1,
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		PoolTimeout:  time.Second,
		OpTimeout:    time.Second,
	})
	if err != nil {
		t.Fatalf("redisstore.New error: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping real Redis %s failed: %v", addr, err)
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("second Ping failed: %v", err)
	}

	st := client.PoolStats()
	if st.TotalConns < 1 || (st.Hits+st.Misses) < 1 {
		t.Fatalf("expected non-zero Redis pool stats after pings, got %+v", st)
	}

	reg := metrics.New(metrics.Options{
		RedisEnabled: true,
		RedisPoolFn: func() metrics.RedisPoolView {
			ps := client.PoolStats()
			return metrics.RedisPoolView{
				Hits:       ps.Hits,
				Misses:     ps.Misses,
				Timeouts:   ps.Timeouts,
				TotalConns: ps.TotalConns,
				IdleConns:  ps.IdleConns,
			}
		},
	})

	fams, err := reg.Gatherer().Gather()
	if err != nil {
		t.Fatalf("Gather error: %v", err)
	}
	var sawTotalConns bool
	for _, mf := range fams {
		if mf.GetName() == "gateway_redis_pool_conns" {
			sawTotalConns = true
		}
	}
	if !sawTotalConns {
		t.Fatal("missing gateway_redis_pool_conns metric from real Redis client")
	}
}
