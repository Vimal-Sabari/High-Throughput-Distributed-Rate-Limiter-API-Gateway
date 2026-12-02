package redisstore_test

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func baseClientConfig(addr string) config.RedisConfig {
	return config.RedisConfig{
		Addr:         addr,
		KeyPrefix:    "rl",
		PoolSize:     4,
		MinIdleConns: 0,
		DialTimeout:  200 * time.Millisecond,
		ReadTimeout:  80 * time.Millisecond,
		WriteTimeout: 80 * time.Millisecond,
		PoolTimeout:  120 * time.Millisecond,
		OpTimeout:    80 * time.Millisecond,
	}
}

func TestNewClientValidation(t *testing.T) {
	bad := []config.RedisConfig{
		{},
		{Addr: "127.0.0.1:6379", KeyPrefix: "BAD", PoolSize: 1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, PoolTimeout: time.Second, OpTimeout: time.Second},
		{Addr: "127.0.0.1:6379", KeyPrefix: "rl", PoolSize: 2, MinIdleConns: 3, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, PoolTimeout: time.Second, OpTimeout: time.Second},
		{Addr: "127.0.0.1:6379", KeyPrefix: "rl", PoolSize: 1, DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, PoolTimeout: time.Second, OpTimeout: 0},
	}
	for i, cfg := range bad {
		if _, err := redisstore.New(cfg); !errors.Is(err, redisstore.ErrInvalidClientConfig) {
			t.Errorf("case %d: New() err = %v, want ErrInvalidClientConfig", i, err)
		}
	}
}

func TestClientTimeoutAgainstHangingListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Hold connection open without replying so Redis PING hits read/op timeout.
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 256)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	cfg := baseClientConfig(ln.Addr().String())
	cfg.DialTimeout = 500 * time.Millisecond
	cfg.ReadTimeout = 60 * time.Millisecond
	cfg.OpTimeout = 60 * time.Millisecond

	c, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("redisstore.New: %v", err)
	}
	defer c.Close()

	start := time.Now()
	err = c.Ping(context.Background())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Ping() against hanging listener expected error, got nil")
	}
	if !redisstore.IsKind(err, redisstore.KindTimeout) {
		t.Fatalf("Ping() kind = %v (err=%v), want %v", redisstore.Classify(err), err, redisstore.KindTimeout)
	}
	if elapsed > time.Second {
		t.Fatalf("Ping() took %v, expected bounded timeout well under 1s", elapsed)
	}

	_ = ln.Close()
	wg.Wait()
}

func TestClientUnavailableAndNoGoroutineLeak(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	// Warm up runtime/test noise and record baseline.
	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	cfg := baseClientConfig(closedAddr)
	cfg.DialTimeout = 200 * time.Millisecond
	cfg.OpTimeout = 250 * time.Millisecond

	c, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("redisstore.New: %v", err)
	}

	err = c.Ping(context.Background())
	if err == nil {
		_ = c.Close()
		t.Fatal("Ping() to closed port expected error, got nil")
	}
	if !redisstore.IsKind(err, redisstore.KindUnavailable) {
		_ = c.Close()
		t.Fatalf("Ping() kind = %v (err=%v), want %v", redisstore.Classify(err), err, redisstore.KindUnavailable)
	}

	// Close is idempotent and concurrent-safe.
	if err := c.Close(); err != nil {
		t.Fatalf("first Close(): %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close(): %v", err)
	}

	// Ping after Close fails fast as unavailable.
	if err := c.Ping(context.Background()); !redisstore.IsKind(err, redisstore.KindUnavailable) {
		t.Fatalf("Ping after Close kind = %v (err=%v), want %v", redisstore.Classify(err), err, redisstore.KindUnavailable)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > baseline+1 && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+1 {
		t.Fatalf("goroutines leaked: baseline=%d after=%d", baseline, got)
	}
}

func TestOpContextDeadlinePrecedence(t *testing.T) {
	cfg := baseClientConfig("127.0.0.1:6379")
	cfg.OpTimeout = 200 * time.Millisecond
	c, err := redisstore.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	// Parent deadline earlier than OpTimeout wins.
	shortParent, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer shortCancel()
	ctx1, cancel1 := c.OpContext(shortParent)
	defer cancel1()
	d1, ok := ctx1.Deadline()
	if !ok {
		t.Fatal("ctx1 missing deadline")
	}
	if rem := time.Until(d1); rem > 80*time.Millisecond {
		t.Fatalf("ctx1 remaining %v exceeded parent shorter timeout", rem)
	}

	// Parent deadline longer than OpTimeout is capped by OpTimeout.
	longParent, longCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer longCancel()
	ctx2, cancel2 := c.OpContext(longParent)
	defer cancel2()
	d2, ok := ctx2.Deadline()
	if !ok {
		t.Fatal("ctx2 missing deadline")
	}
	if rem := time.Until(d2); rem > 300*time.Millisecond {
		t.Fatalf("ctx2 remaining %v was not capped to OpTimeout", rem)
	}

	// Nil parent still receives bounded OpTimeout.
	ctx3, cancel3 := c.OpContext(nil) //nolint:staticcheck // intentionally testing nil parent guard
	defer cancel3()
	if _, ok := ctx3.Deadline(); !ok {
		t.Fatal("ctx3 missing deadline")
	}
}

func TestParseRedisVersionAndIsVersionAtLeast(t *testing.T) {
	info := "# Server\r\nredis_version:7.2.5\r\nredis_mode:standalone\r\n"
	if got := redisstore.ParseRedisVersion(info); got != "7.2.5" {
		t.Fatalf("ParseRedisVersion = %q, want 7.2.5", got)
	}
	if got := redisstore.ParseRedisVersion("# empty"); got != "" {
		t.Fatalf("ParseRedisVersion empty = %q, want empty", got)
	}

	cases := []struct {
		ver  string
		want bool
	}{
		{"7.2.5", true},
		{"7.0.0", true},
		{"7.0.0-rc1", true},
		{"8.0.0", true},
		{"6.2.14", false},
		{"5.0.14", false},
		{"bad", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := redisstore.IsVersionAtLeast(tc.ver, 7, 0); got != tc.want {
			t.Errorf("IsVersionAtLeast(%q, 7, 0) = %v, want %v", tc.ver, got, tc.want)
		}
	}
}
