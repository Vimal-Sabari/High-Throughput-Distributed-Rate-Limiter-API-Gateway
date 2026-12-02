package redisstore

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

// TokenBucketConfig configures a distributed Redis-backed token bucket limiter.
type TokenBucketConfig struct {
	Rate      int
	Per       time.Duration
	Burst     int
	PolicyID  string
	KeyPrefix string
	Margin    time.Duration
}

// TokenBucketLimiter enforces distributed token bucket limits atomically via a Lua script
// executed in a single Redis round trip per Allow call.
type TokenBucketLimiter struct {
	client     *Client
	scripter   redis.Scripter
	keys       *KeyBuilder
	script     *redis.Script
	burst      int
	capMilli   int64
	rateMilli  int64
	perUs      int64
	ttlMs      int64
	testTimeUs func() int64
}

var _ ratelimit.Limiter = (*TokenBucketLimiter)(nil)

// NewTokenBucket validates cfg, enforces the 2^52 Lua safe integer bound, and returns a
// distributed TokenBucketLimiter sharing state in Redis through client.
func NewTokenBucket(client *Client, cfg TokenBucketConfig) (*TokenBucketLimiter, error) {
	return newTokenBucket(client, cfg, nil, nil)
}

func newTokenBucket(client *Client, cfg TokenBucketConfig, scripterOverride redis.Scripter, timeFn func() int64) (*TokenBucketLimiter, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: client must not be nil", ErrInvalidClientConfig)
	}
	if cfg.Rate < 1 {
		return nil, fmt.Errorf("%w: Rate must be >= 1, got %d", ErrInvalidClientConfig, cfg.Rate)
	}
	if cfg.Burst < 1 {
		return nil, fmt.Errorf("%w: Burst must be >= 1, got %d", ErrInvalidClientConfig, cfg.Burst)
	}
	if cfg.Per < time.Microsecond || cfg.Per%time.Microsecond != 0 {
		return nil, fmt.Errorf("%w: Per must be >= 1us and a whole number of microseconds, got %s", ErrInvalidClientConfig, cfg.Per)
	}
	if cfg.Margin < 0 {
		return nil, fmt.Errorf("%w: Margin must be >= 0, got %s", ErrInvalidClientConfig, cfg.Margin)
	}

	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = client.Config().KeyPrefix
	}
	keys, err := NewKeyBuilder(prefix, cfg.PolicyID, AlgoTokenBucket)
	if err != nil {
		return nil, err
	}

	margin := cfg.Margin
	if margin == 0 {
		margin = DefaultMargin
	}
	ttl, err := TokenBucketTTL(cfg.Burst, cfg.Rate, cfg.Per, margin)
	if err != nil {
		return nil, err
	}
	ttlMs, err := durationToCeilMillis(ttl)
	if err != nil {
		return nil, err
	}

	capMilliBig := new(big.Int).Mul(big.NewInt(int64(cfg.Burst)), big.NewInt(1000))
	rateMilliBig := new(big.Int).Mul(big.NewInt(int64(cfg.Rate)), big.NewInt(1000))
	perUs := int64(cfg.Per / time.Microsecond)
	perUsBig := big.NewInt(perUs)

	if err := checkLuaBigBound("capacity_milli", capMilliBig); err != nil {
		return nil, err
	}
	if err := checkLuaBigBound("rate_milli", rateMilliBig); err != nil {
		return nil, err
	}
	if err := checkLuaBound("per_us", perUs); err != nil {
		return nil, err
	}
	if err := checkLuaBound("ttl_ms", ttlMs); err != nil {
		return nil, err
	}

	// Worst-case Lua intermediate products:
	//   1. missing * per_us <= capacity_milli * per_us
	//   2. max_elapsed * rate_milli <= ceil(capacity_milli * per_us / rate_milli) * rate_milli
	capTimesPer := new(big.Int).Mul(capMilliBig, perUsBig)
	if err := checkLuaBigBound("capacity_milli * per_us", capTimesPer); err != nil {
		return nil, err
	}
	maxElapsed := new(big.Int).Add(capTimesPer, new(big.Int).Sub(rateMilliBig, big.NewInt(1)))
	maxElapsed.Div(maxElapsed, rateMilliBig)
	maxElapsedTimesRate := new(big.Int).Mul(maxElapsed, rateMilliBig)
	if err := checkLuaBigBound("max_elapsed * rate_milli", maxElapsedTimesRate); err != nil {
		return nil, err
	}

	scriptSrc := tokenBucketLua
	if timeFn != nil {
		scriptSrc, err = buildTestScript(tokenBucketLua, 5)
		if err != nil {
			return nil, err
		}
	}

	scripter := scripterOverride
	if scripter == nil {
		scripter = client.Cmdable()
	}

	return &TokenBucketLimiter{
		client:     client,
		scripter:   scripter,
		keys:       keys,
		script:     redis.NewScript(scriptSrc),
		burst:      cfg.Burst,
		capMilli:   capMilliBig.Int64(),
		rateMilli:  rateMilliBig.Int64(),
		perUs:      perUs,
		ttlMs:      ttlMs,
		testTimeUs: timeFn,
	}, nil
}

// Allow checks and consumes 1 token for clientHash in Redis.
// Invalid clientHash or Redis failures return a zero Decision and the wrapped error.
func (l *TokenBucketLimiter) Allow(ctx context.Context, clientHash string) (ratelimit.Decision, error) {
	if l == nil {
		return ratelimit.Decision{}, errors.New("redisstore: nil TokenBucketLimiter")
	}
	key, err := l.keys.Key(clientHash)
	if err != nil {
		return ratelimit.Decision{}, err
	}

	var raw any
	if l.testTimeUs != nil {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.capMilli, l.rateMilli, l.perUs, l.ttlMs, l.testTimeUs())
	} else {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.capMilli, l.rateMilli, l.perUs, l.ttlMs)
	}
	if err != nil {
		return ratelimit.Decision{}, err
	}

	allowed, remaining, retryAfter, resetAfter, err := parseScriptReply(raw)
	if err != nil {
		return ratelimit.Decision{}, fmt.Errorf("tokenbucket: %w", err)
	}

	return ratelimit.Decision{
		Allowed:    allowed,
		Limit:      l.burst,
		Remaining:  remaining,
		RetryAfter: retryAfter,
		ResetAfter: resetAfter,
		Source:     ratelimit.SourceRedis,
	}, nil
}

// Preload loads the Lua script into Redis's script cache via SCRIPT LOAD.
// Calling Preload is optional because Script.Run automatically falls back to EVAL on NOSCRIPT.
func (l *TokenBucketLimiter) Preload(ctx context.Context) error {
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
