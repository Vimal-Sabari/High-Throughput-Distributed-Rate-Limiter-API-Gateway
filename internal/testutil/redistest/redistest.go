package redistest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

var seq atomic.Uint64

// Connect returns a Redis client configured from GATEWAY_TEST_REDIS_ADDR (and optional
// GATEWAY_TEST_REDIS_PASSWORD) with a unique per-test key prefix.
// If GATEWAY_TEST_REDIS_ADDR is unset, Connect skips the test. If it is set and Redis
// is unreachable, Connect fails the test immediately.
// All keys created under the returned prefix are cleaned up via SCAN + DEL on test exit.
func Connect(t testing.TB) (*redisstore.Client, string) {
	t.Helper()

	addr := strings.TrimSpace(os.Getenv("GATEWAY_TEST_REDIS_ADDR"))
	if addr == "" {
		t.Skip("GATEWAY_TEST_REDIS_ADDR not set; skipping Redis integration test")
	}

	prefix := fmt.Sprintf("t%08x_%d", uint32(time.Now().UnixNano()), seq.Add(1))
	if len(prefix) > 32 {
		prefix = prefix[:32]
	}

	cfg := config.RedisConfig{
		Addr:         addr,
		Password:     os.Getenv("GATEWAY_TEST_REDIS_PASSWORD"),
		DB:           0,
		KeyPrefix:    prefix,
		PoolSize:     16,
		MinIdleConns: 0,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		PoolTimeout:  time.Second,
		OpTimeout:    time.Second,
	}

	client, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("redistest: New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		_ = client.Close()
		t.Fatalf("redistest: Ping(%q) failed: %v", addr, err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		cleanupPrefix(t, cleanupCtx, client, prefix)
		if err := client.Close(); err != nil {
			t.Errorf("redistest: Close: %v", err)
		}
	})

	return client, prefix
}

func cleanupPrefix(t testing.TB, ctx context.Context, client *redisstore.Client, prefix string) {
	t.Helper()
	cmd := client.Cmdable()
	pattern := prefix + ":*"
	var cursor uint64
	for {
		keys, next, err := cmd.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			t.Logf("redistest: cleanup SCAN %q failed: %v", pattern, err)
			return
		}
		if len(keys) > 0 {
			if err := cmd.Del(ctx, keys...).Err(); err != nil {
				t.Logf("redistest: cleanup DEL failed: %v", err)
			}
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}
