package redisstore

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/lease.lua
var leaseLua string

// LeaseConfig configures a distributed token-lease acquirer backed by the token bucket Redis key.
type LeaseConfig struct {
	Rate      int
	Per       time.Duration
	Burst     int
	Want      int
	PolicyID  string
	KeyPrefix string
	Margin    time.Duration
}

// LeaseGrant describes the result of a lease acquisition attempt against Redis.
type LeaseGrant struct {
	Granted    int
	RetryAfter time.Duration
	Remaining  int
}

// LeaseAcquirer atomically checks out chunks of up to cfg.Want whole tokens from the
// shared Redis token bucket (`tb` suffix key) in a single round trip.
type LeaseAcquirer struct {
	client     *Client
	scripter   redis.Scripter
	keys       *KeyBuilder
	script     *redis.Script
	want       int
	capMilli   int64
	rateMilli  int64
	perUs      int64
	ttlMs      int64
	testTimeUs func() int64
}

// NewLeaseAcquirer validates cfg (including the 2^52 Lua safe integer bound) and returns
// a LeaseAcquirer backed by client.
func NewLeaseAcquirer(client *Client, cfg LeaseConfig) (*LeaseAcquirer, error) {
	return newLeaseAcquirer(client, cfg, nil, nil)
}

func newLeaseAcquirer(client *Client, cfg LeaseConfig, scripterOverride redis.Scripter, timeFn func() int64) (*LeaseAcquirer, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: client must not be nil", ErrInvalidClientConfig)
	}
	if cfg.Rate < 1 {
		return nil, fmt.Errorf("%w: Rate must be >= 1, got %d", ErrInvalidClientConfig, cfg.Rate)
	}
	if cfg.Burst < 1 {
		return nil, fmt.Errorf("%w: Burst must be >= 1, got %d", ErrInvalidClientConfig, cfg.Burst)
	}
	if cfg.Want < 1 {
		return nil, fmt.Errorf("%w: Want must be >= 1, got %d", ErrInvalidClientConfig, cfg.Want)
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
	// Lease operates directly on the existing token bucket key (suffix :tb).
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
	wantMilliBig := new(big.Int).Mul(big.NewInt(int64(cfg.Want)), big.NewInt(1000))
	perUs := int64(cfg.Per / time.Microsecond)
	perUsBig := big.NewInt(perUs)

	if err := checkLuaBigBound("capacity_milli", capMilliBig); err != nil {
		return nil, err
	}
	if err := checkLuaBigBound("rate_milli", rateMilliBig); err != nil {
		return nil, err
	}
	if err := checkLuaBigBound("want_milli", wantMilliBig); err != nil {
		return nil, err
	}
	if err := checkLuaBound("per_us", perUs); err != nil {
		return nil, err
	}
	if err := checkLuaBound("ttl_ms", ttlMs); err != nil {
		return nil, err
	}

	capTimesPer := new(big.Int).Mul(capMilliBig, perUsBig)
	if err := checkLuaBigBound("capacity_milli * per_us", capTimesPer); err != nil {
		return nil, err
	}
	maxElapsed := new(big.Int).Add(capTimesPer, new(big.Int).Sub(rateMilliBig, big.NewInt(1)))
	maxElapsed.Div(maxElapsed, rateMilliBig)
	if err := checkLuaBigBound("max_elapsed * rate_milli", new(big.Int).Mul(maxElapsed, rateMilliBig)); err != nil {
		return nil, err
	}

	scriptSrc := leaseLua
	if timeFn != nil {
		scriptSrc, err = buildTestScript(leaseLua, 6)
		if err != nil {
			return nil, err
		}
	}

	scripter := scripterOverride
	if scripter == nil {
		scripter = client.Cmdable()
	}

	return &LeaseAcquirer{
		client:     client,
		scripter:   scripter,
		keys:       keys,
		script:     redis.NewScript(scriptSrc),
		want:       cfg.Want,
		capMilli:   capMilliBig.Int64(),
		rateMilli:  rateMilliBig.Int64(),
		perUs:      perUs,
		ttlMs:      ttlMs,
		testTimeUs: timeFn,
	}, nil
}

// Acquire attempts to check out up to cfg.Want whole tokens for clientHash from Redis.
func (l *LeaseAcquirer) Acquire(ctx context.Context, clientHash string) (LeaseGrant, error) {
	if l == nil {
		return LeaseGrant{}, errors.New("redisstore: nil LeaseAcquirer")
	}
	key, err := l.keys.Key(clientHash)
	if err != nil {
		return LeaseGrant{}, err
	}

	var raw any
	if l.testTimeUs != nil {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.capMilli, l.rateMilli, l.perUs, l.ttlMs, l.want, l.testTimeUs())
	} else {
		raw, err = evalScript(ctx, l.client, l.scripter, l.script, []string{key},
			l.capMilli, l.rateMilli, l.perUs, l.ttlMs, l.want)
	}
	if err != nil {
		return LeaseGrant{}, err
	}

	return parseLeaseReply(raw, l.want)
}

// Preload loads lease.lua into Redis's script cache via SCRIPT LOAD (best effort).
func (l *LeaseAcquirer) Preload(ctx context.Context) error {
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

func parseLeaseReply(raw any, maxWant int) (LeaseGrant, error) {
	items, ok := raw.([]any)
	if !ok {
		return LeaseGrant{}, fmt.Errorf("%w: lease expected []any, got %T", ErrUnexpectedReply, raw)
	}
	if len(items) != 3 {
		return LeaseGrant{}, fmt.Errorf("%w: lease expected 3 elements, got %d", ErrUnexpectedReply, len(items))
	}
	var vals [3]int64
	for i, item := range items {
		v, ok := item.(int64)
		if !ok {
			return LeaseGrant{}, fmt.Errorf("%w: lease element %d type %T, want int64", ErrUnexpectedReply, i, item)
		}
		vals[i] = v
	}
	if vals[0] < 0 || vals[0] > int64(maxWant) {
		return LeaseGrant{}, fmt.Errorf("%w: lease granted %d out of [0, %d]", ErrUnexpectedReply, vals[0], maxWant)
	}
	retryAfter, err := microsToDuration(vals[1])
	if err != nil {
		return LeaseGrant{}, fmt.Errorf("%w: lease retry_after: %v", ErrUnexpectedReply, err)
	}
	if vals[2] < 0 {
		return LeaseGrant{}, fmt.Errorf("%w: lease negative remaining %d", ErrUnexpectedReply, vals[2])
	}
	rem := int(vals[2])
	if int64(rem) != vals[2] {
		return LeaseGrant{}, fmt.Errorf("%w: lease remaining %d overflows int", ErrUnexpectedReply, vals[2])
	}
	return LeaseGrant{
		Granted:    int(vals[0]),
		RetryAfter: retryAfter,
		Remaining:  rem,
	}, nil
}
