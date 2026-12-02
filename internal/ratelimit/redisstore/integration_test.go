package redisstore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

func TestRedisIntegrationPingVersionAndClose(t *testing.T) {
	client, prefix := redistest.Connect(t)

	ctx, cancel := client.OpContext(context.Background())
	defer cancel()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	ver, err := client.ServerVersion(ctx)
	if err != nil {
		t.Fatalf("ServerVersion: %v", err)
	}
	if ver == "" {
		t.Fatal("ServerVersion returned empty string")
	}

	// Verify idempotent Close and Ping-after-Close on an independent client handle.
	cfg := client.Config()
	cfg.KeyPrefix = prefix
	other, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := other.Ping(ctx); err != nil {
		_ = other.Close()
		t.Fatalf("other.Ping: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("other.Close first: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("other.Close second: %v", err)
	}
	if err := other.Ping(context.Background()); !redisstore.IsKind(err, redisstore.KindUnavailable) {
		t.Fatalf("Ping after Close kind = %v (err=%v), want %v", redisstore.Classify(err), err, redisstore.KindUnavailable)
	}
}

func TestRedisIntegrationKeySetPTTLExpiry(t *testing.T) {
	client, _ := redistest.Connect(t)
	kb, err := client.KeyBuilder("free", redisstore.AlgoTokenBucket)
	if err != nil {
		t.Fatalf("KeyBuilder: %v", err)
	}
	key, err := kb.Key("9f86d081884c7d65")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}

	cmd := client.Cmdable()
	ttl := 1200 * time.Millisecond

	ctx, cancel := client.OpContext(context.Background())
	defer cancel()

	if err := cmd.Set(ctx, key, "42", ttl).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	got, err := cmd.Get(ctx, key).Result()
	if err != nil || got != "42" {
		t.Fatalf("GET = %q, err=%v, want \"42\"", got, err)
	}
	pttl, err := cmd.PTTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("PTTL: %v", err)
	}
	if pttl <= 0 || pttl > ttl {
		t.Fatalf("PTTL = %v, want in (0, %v]", pttl, ttl)
	}

	time.Sleep(ttl + 200*time.Millisecond)
	_, err = cmd.Get(context.Background(), key).Result()
	if !errors.Is(err, redis.Nil) {
		t.Fatalf("GET after expiry err = %v, want redis.Nil", err)
	}
	if redisstore.Classify(err) != redisstore.KindOther {
		t.Fatalf("Classify(redis.Nil) = %v, want KindOther", redisstore.Classify(err))
	}
}

func TestRedisIntegrationPoolContention(t *testing.T) {
	base, prefix := redistest.Connect(t)
	cfg := base.Config()
	cfg.PoolSize = 4
	cfg.MinIdleConns = 1
	cfg.PoolTimeout = time.Second
	cfg.KeyPrefix = prefix

	client, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer client.Close()

	kb, err := client.KeyBuilder("pro", redisstore.AlgoSlidingWindow)
	if err != nil {
		t.Fatalf("KeyBuilder: %v", err)
	}

	const workers = 32
	const opsPerWorker = 10
	errs := make(chan error, workers*opsPerWorker)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key, err := kb.Key(fmt.Sprintf("worker_%d", id))
			if err != nil {
				errs <- err
				return
			}
			for i := 0; i < opsPerWorker; i++ {
				ctx, cancel := client.OpContext(context.Background())
				err := client.Cmdable().Set(ctx, key, "ok", 5*time.Second).Err()
				cancel()
				if err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent Redis operation failed: %v", err)
	}
}

func TestRedisIntegrationAuthMismatch(t *testing.T) {
	base, prefix := redistest.Connect(t)
	if os.Getenv("GATEWAY_TEST_REDIS_PASSWORD") == "" {
		t.Skip("GATEWAY_TEST_REDIS_PASSWORD not set; skipping wrong-password auth check")
	}

	cfg := config.RedisConfig{
		Addr:         base.Config().Addr,
		Password:     "definitely-wrong-password",
		DB:           0,
		KeyPrefix:    prefix,
		PoolSize:     2,
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
		PoolTimeout:  time.Second,
		OpTimeout:    time.Second,
	}
	badClient, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer badClient.Close()

	err = badClient.Ping(context.Background())
	if err == nil {
		t.Fatal("Ping with wrong password expected error, got nil")
	}
	if !redisstore.IsKind(err, redisstore.KindServer) {
		t.Fatalf("wrong password err kind = %v (err=%v), want %v", redisstore.Classify(err), err, redisstore.KindServer)
	}
}
