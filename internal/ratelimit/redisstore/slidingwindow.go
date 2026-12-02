package redisstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

// DefaultMaxLimit caps SlidingWindowConfig.Limit when MaxLimit is omitted so active
// Redis sorted sets cannot grow without bound on misconfigured policies.
const DefaultMaxLimit = 100_000

// SlidingWindowConfig configures a distributed Redis-backed sliding window log limiter.
type SlidingWindowConfig struct {
	Limit     int
	Window    time.Duration
	PolicyID  string
	KeyPrefix string
	Margin    time.Duration
	MaxLimit  int
}

// SlidingWindowLimiter enforces exact distributed sliding-window-log rate limits atomically
// via a Redis sorted set and Lua script in a single round trip per Allow call.
type SlidingWindowLimiter struct {
	client     *Client
	scripter   redis.Scripter
	keys       *KeyBuilder
	script     *redis.Script
	nonce      *nonceGen
	limit      int
	windowUs   int64
	ttlMs      int64
	testTimeUs func() int64
}

var _ ratelimit.Limiter = (*SlidingWindowLimiter)(nil)

// NewSlidingWindow validates cfg, enforces MaxLimit and the 2^52 Lua safe integer bound,
// and returns a distributed SlidingWindowLimiter sharing state in Redis through client.
func NewSlidingWindow(client *Client, cfg SlidingWindowConfig) (*SlidingWindowLimiter, error) {
	return newSlidingWindow(client, cfg, nil, nil)
}

func newSlidingWindow(client *Client, cfg SlidingWindowConfig, scripterOverride redis.Scripter, timeFn func() int64) (*SlidingWindowLimiter, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: client must not be nil", ErrInvalidClientConfig)
	}
	maxLimit := cfg.MaxLimit
	if maxLimit < 0 {
		return nil, fmt.Errorf("%w: MaxLimit must be >= 0, got %d", ErrInvalidClientConfig, cfg.MaxLimit)
	}
	if maxLimit == 0 {
		maxLimit = DefaultMaxLimit
	}
	if cfg.Limit < 1 {
		return nil, fmt.Errorf("%w: Limit must be >= 1, got %d", ErrInvalidClientConfig, cfg.Limit)
	}
	if cfg.Limit > maxLimit {
		return nil, fmt.Errorf("%w: Limit (%d) exceeds MaxLimit (%d)", ErrInvalidClientConfig, cfg.Limit, maxLimit)
	}
	if cfg.Window < time.Microsecond || cfg.Window%time.Microsecond != 0 {
		return nil, fmt.Errorf("%w: Window must be >= 1us and a whole number of microseconds, got %s", ErrInvalidClientConfig, cfg.Window)
	}
	if cfg.Margin < 0 {
		return nil, fmt.Errorf("%w: Margin must be >= 0, got %s", ErrInvalidClientConfig, cfg.Margin)
	}

	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = client.Config().KeyPrefix
	}
	keys, err := NewKeyBuilder(prefix, cfg.PolicyID, AlgoSlidingWindow)
	if err != nil {
		return nil, err
	}

	margin := cfg.Margin
	if margin == 0 {
		margin = DefaultMargin
	}
	ttl, err := SlidingWindowTTL(cfg.Window, margin)
	if err != nil {
		return nil, err
	}
	ttlMs, err := durationToCeilMillis(ttl)
	if err != nil {
		return nil, err
	}

	windowUs := int64(cfg.Window / time.Microsecond)
	if err := checkLuaBound("limit", int64(cfg.Limit)); err != nil {
		return nil, err
	}
	if err := checkLuaBound("window_us", windowUs); err != nil {
		return nil, err
	}
	if err := checkLuaBound("ttl_ms", ttlMs); err != nil {
		return nil, err
	}

	nonce, err := newNonceGen()
	if err != nil {
		return nil, err
	}

	scriptSrc := slidingWindowLua
	if timeFn != nil {
		scriptSrc, err = buildTestScript(slidingWindowLua, 5)
		if err != nil {
			return nil, err
		}
	}

	scripter := scripterOverride
	if scripter == nil {
		scripter = client.Cmdable()
	}

	return &SlidingWindowLimiter{
		client:     client,
		scripter:   scripter,
		keys:       keys,
		script:     redis.NewScript(scriptSrc),
		nonce:      nonce,
		limit:      cfg.Limit,
		windowUs:   windowUs,
		ttlMs:      ttlMs,
		testTimeUs: timeFn,
	}, nil
}

// Allow evaluates the sliding window log for clientHash and records the request atomically if allowed.
// Invalid clientHash or Redis failures return a zero Decision and the wrapped error.
func (l *SlidingWindowLimiter) Allow(ctx context.Context, clientHash string) (ratelimit.Decision, error) {
	if l == nil {
		return ratelimit.Decision{}, errors.New("redisstore: nil SlidingWindowLimiter")
	}
	key, err := l.keys.Key(clientHash)
	if err != nil {
		return ratelimit.Decision{}, err
	}

	nonce := l.nonce.next()
	var raw any
	if l.testTimeUs != nil {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.limit, l.windowUs, nonce, l.ttlMs, l.testTimeUs())
	} else {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.limit, l.windowUs, nonce, l.ttlMs)
	}
	if err != nil {
		return ratelimit.Decision{}, err
	}

	allowed, remaining, retryAfter, resetAfter, err := parseScriptReply(raw)
	if err != nil {
		return ratelimit.Decision{}, fmt.Errorf("slidingwindow: %w", err)
	}

	return ratelimit.Decision{
		Allowed:    allowed,
		Limit:      l.limit,
		Remaining:  remaining,
		RetryAfter: retryAfter,
		ResetAfter: resetAfter,
		Source:     ratelimit.SourceRedis,
	}, nil
}

// Preload loads the Lua script into Redis's script cache via SCRIPT LOAD.
// Calling Preload is optional because Script.Run automatically falls back to EVAL on NOSCRIPT.
func (l *SlidingWindowLimiter) Preload(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if l.client != nil {
		var cancel context.CancelFunc
		ctx, cancel = l.client.OpContext(ctx)
		defer cancel()
	}
	if err := l.script.Load(ctx, l.scripter).Err(); err != nil {
		return Wrap(err)
	}
	return nil
}
