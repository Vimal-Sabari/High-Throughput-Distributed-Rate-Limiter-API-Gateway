package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
)

// Cmdable exposes the Redis command surface needed by rate-limit stores and test harnesses
// without leaking concrete go-redis pool management details.
type Cmdable interface {
	redis.Scripter
	Ping(ctx context.Context) *redis.StatusCmd
	Set(ctx context.Context, key string, value interface{}, expiration time.Duration) *redis.StatusCmd
	Get(ctx context.Context, key string) *redis.StringCmd
	Del(ctx context.Context, keys ...string) *redis.IntCmd
	PTTL(ctx context.Context, key string) *redis.DurationCmd
	Scan(ctx context.Context, cursor uint64, match string, count int64) *redis.ScanCmd
	Info(ctx context.Context, sections ...string) *redis.StringCmd
}

var _ Cmdable = (*redis.Client)(nil)

// ErrInvalidClientConfig indicates invalid Redis client configuration supplied to New.
var ErrInvalidClientConfig = errors.New("redisstore: invalid client configuration")

// Client wraps a go-redis *redis.Client with bounded-latency defaults, classified errors,
// key-builder helpers, and idempotent shutdown.
type Client struct {
	rdb       *redis.Client
	cfg       config.RedisConfig
	closeOnce sync.Once
	closeErr  error
}

// New validates cfg and constructs a Client backed by go-redis/v9.
// Network connections are opened lazily by the pool on first command unless Ping is called.
func New(cfg config.RedisConfig) (*Client, error) {
	if err := validateClientConfig(cfg); err != nil {
		return nil, err
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:                  cfg.Addr,
		Password:              cfg.Password,
		DB:                    cfg.DB,
		MaxRetries:            -1, // Disable silent command retries; callers decide retry/failover policy.
		DialTimeout:           cfg.DialTimeout,
		DialerRetries:         1, // Stop after one dial attempt instead of go-redis default 5 retries.
		ReadTimeout:           cfg.ReadTimeout,
		WriteTimeout:          cfg.WriteTimeout,
		ContextTimeoutEnabled: true,
		PoolSize:              cfg.PoolSize,
		PoolTimeout:           cfg.PoolTimeout,
		MinIdleConns:          cfg.MinIdleConns,
	})

	return &Client{
		rdb: rdb,
		cfg: cfg,
	}, nil
}

func validateClientConfig(cfg config.RedisConfig) error {
	var errs []error
	if strings.TrimSpace(cfg.Addr) == "" {
		errs = append(errs, fmt.Errorf("%w: addr is required", ErrInvalidClientConfig))
	}
	if cfg.DB < 0 {
		errs = append(errs, fmt.Errorf("%w: db must be >= 0, got %d", ErrInvalidClientConfig, cfg.DB))
	}
	if !keyPrefixRegexp.MatchString(cfg.KeyPrefix) {
		errs = append(errs, fmt.Errorf("%w: key_prefix %q must match ^[a-z0-9][a-z0-9_-]{0,31}$", ErrInvalidClientConfig, cfg.KeyPrefix))
	}
	if cfg.PoolSize < 1 {
		errs = append(errs, fmt.Errorf("%w: pool_size must be >= 1, got %d", ErrInvalidClientConfig, cfg.PoolSize))
	}
	if cfg.MinIdleConns < 0 {
		errs = append(errs, fmt.Errorf("%w: min_idle_conns must be >= 0, got %d", ErrInvalidClientConfig, cfg.MinIdleConns))
	}
	if cfg.MinIdleConns > cfg.PoolSize {
		errs = append(errs, fmt.Errorf("%w: min_idle_conns (%d) exceeds pool_size (%d)", ErrInvalidClientConfig, cfg.MinIdleConns, cfg.PoolSize))
	}
	if cfg.DialTimeout <= 0 {
		errs = append(errs, fmt.Errorf("%w: dial_timeout must be > 0", ErrInvalidClientConfig))
	}
	if cfg.ReadTimeout <= 0 {
		errs = append(errs, fmt.Errorf("%w: read_timeout must be > 0", ErrInvalidClientConfig))
	}
	if cfg.WriteTimeout <= 0 {
		errs = append(errs, fmt.Errorf("%w: write_timeout must be > 0", ErrInvalidClientConfig))
	}
	if cfg.PoolTimeout <= 0 {
		errs = append(errs, fmt.Errorf("%w: pool_timeout must be > 0", ErrInvalidClientConfig))
	}
	if cfg.OpTimeout <= 0 {
		errs = append(errs, fmt.Errorf("%w: op_timeout must be > 0", ErrInvalidClientConfig))
	}
	return errors.Join(errs...)
}

// Cmdable returns the command interface for issuing Redis operations.
func (c *Client) Cmdable() Cmdable {
	return c.rdb
}

// Config returns a copy of the validated RedisConfig used to create this Client.
func (c *Client) Config() config.RedisConfig {
	return c.cfg
}

// KeyBuilder constructs a KeyBuilder using this client's configured KeyPrefix.
func (c *Client) KeyBuilder(policyID string, algo Algo) (*KeyBuilder, error) {
	return NewKeyBuilder(c.cfg.KeyPrefix, policyID, algo)
}

// OpContext derives a bounded context capped at cfg.OpTimeout while preserving any
// earlier deadline already present on parent.
func (c *Client) OpContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, c.cfg.OpTimeout)
}

// Ping verifies Redis reachability and wraps failures into *ClassifiedError.
// If ctx has no deadline, OpContext bounds the call to cfg.OpTimeout.
func (c *Client) Ping(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = c.OpContext(ctx)
		defer cancel()
	}
	if err := c.rdb.Ping(ctx).Err(); err != nil {
		return Wrap(err)
	}
	return nil
}

// ServerVersion queries Redis INFO server and extracts the redis_version string.
func (c *Client) ServerVersion(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = c.OpContext(ctx)
		defer cancel()
	}
	info, err := c.rdb.Info(ctx, "server").Result()
	if err != nil {
		return "", Wrap(err)
	}
	return ParseRedisVersion(info), nil
}

// ParseRedisVersion extracts redis_version from Redis INFO server output, returning "" if absent.
func ParseRedisVersion(info string) string {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if v, ok := strings.CutPrefix(line, "redis_version:"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// IsVersionAtLeast reports whether ver (e.g. "7.2.4") is at least major.minor.
// Returns false if ver cannot be parsed.
func IsVersionAtLeast(ver string, minMajor, minMinor int) bool {
	parts := strings.Split(strings.TrimSpace(ver), ".")
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minorPart := parts[1]
	if idx := strings.IndexAny(minorPart, "-+"); idx >= 0 {
		minorPart = minorPart[:idx]
	}
	minor, err := strconv.Atoi(minorPart)
	if err != nil {
		return false
	}
	if major != minMajor {
		return major > minMajor
	}
	return minor >= minMinor
}

// Close closes the underlying Redis connection pool. Safe to call multiple times concurrently;
// subsequent calls return the first Close result.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.rdb.Close()
	})
	return c.closeErr
}

// PoolStats holds connection pool telemetry snapshot counters from go-redis.
type PoolStats struct {
	Hits       uint32
	Misses     uint32
	Timeouts   uint32
	TotalConns uint32
	IdleConns  uint32
}

// PoolStats returns a point-in-time snapshot of the underlying go-redis connection pool statistics.
func (c *Client) PoolStats() PoolStats {
	if c == nil || c.rdb == nil {
		return PoolStats{}
	}
	st := c.rdb.PoolStats()
	if st == nil {
		return PoolStats{}
	}
	return PoolStats{
		Hits:       st.Hits,
		Misses:     st.Misses,
		Timeouts:   st.Timeouts,
		TotalConns: st.TotalConns,
		IdleConns:  st.IdleConns,
	}
}
