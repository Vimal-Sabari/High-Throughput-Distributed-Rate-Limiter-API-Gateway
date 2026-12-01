package tokenbucket

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

const (
	// DefaultShards is the default power-of-two shard count for the key map.
	DefaultShards = 64
	// DefaultJanitorInterval is the default background sweep interval when not configured.
	DefaultJanitorInterval = 30 * time.Second

	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// Config configures a local sharded token bucket Limiter.
type Config struct {
	Rate            int
	Per             time.Duration
	Burst           int
	MaxKeys         int
	Shards          int
	IdleTTL         time.Duration
	JanitorInterval time.Duration
	Clock           ratelimit.Clock
}

// Limiter is a sharded, lock-per-shard, lazy-refill token bucket implementation of ratelimit.Limiter.
//
// Concurrency choice: sharded sync.Mutex + map[string]*bucket outperforms a single global
// mutex by spreading contention across Shards independent locks, and outperforms sync.Map
// because every Allow() mutates the bucket's token count and timestamp (sync.Map is optimized
// for read-mostly, disjoint-key workloads and lacks bounded-size eviction).
// Trade-off: uneven hash distribution or a single hot key still serializes on one shard's mutex,
// and MaxKeys is enforced per-shard (MaxKeys/Shards) rather than globally without cross-shard locking.
type Limiter struct {
	params           bucketParams
	burst            int
	idleTTL          time.Duration
	hasCustomIdleTTL bool
	janitorInterval  time.Duration
	clock            ratelimit.Clock

	shards    []shard
	shardMask uint64

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

type shard struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	maxKeys int
}

// New validates cfg, initializes all shards, starts the background janitor, and returns a *Limiter.
func New(cfg Config) (*Limiter, error) {
	var errs []error

	if cfg.Rate <= 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: Rate (%d) must be > 0", cfg.Rate))
	} else if uint64(cfg.Rate) > math.MaxUint64/uint64(milliScale) {
		errs = append(errs, fmt.Errorf("tokenbucket: Rate (%d) overflows milli-token scale", cfg.Rate))
	}

	if cfg.Per <= 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: Per (%s) must be > 0", cfg.Per))
	}

	if cfg.Burst < 1 {
		errs = append(errs, fmt.Errorf("tokenbucket: Burst (%d) must be >= 1", cfg.Burst))
	} else if int64(cfg.Burst) > math.MaxInt64/milliScale {
		errs = append(errs, fmt.Errorf("tokenbucket: Burst (%d) overflows milli-token capacity", cfg.Burst))
	}

	if cfg.MaxKeys <= 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: MaxKeys (%d) must be > 0", cfg.MaxKeys))
	}

	shards := cfg.Shards
	if shards == 0 {
		shards = DefaultShards
	} else if shards < 0 || (shards&(shards-1)) != 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: Shards (%d) must be a positive power of two", cfg.Shards))
	}

	if cfg.IdleTTL < 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: IdleTTL (%s) must be >= 0", cfg.IdleTTL))
	}
	if cfg.JanitorInterval < 0 {
		errs = append(errs, fmt.Errorf("tokenbucket: JanitorInterval (%s) must be >= 0", cfg.JanitorInterval))
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	clk := cfg.Clock
	if clk == nil {
		clk = ratelimit.RealClock{}
	}

	params := bucketParams{
		capacityMilli: int64(cfg.Burst) * milliScale,
		rateMilli:     uint64(cfg.Rate) * uint64(milliScale),
		perNs:         uint64(cfg.Per),
	}

	idleTTL := cfg.IdleTTL
	hasCustomIdleTTL := cfg.IdleTTL > 0
	if !hasCustomIdleTTL {
		idleTTL = ceilDuration(uint64(params.capacityMilli), params.perNs, params.rateMilli)
	}

	janitorInterval := cfg.JanitorInterval
	if janitorInterval == 0 {
		janitorInterval = DefaultJanitorInterval
	}

	shardSlice := make([]shard, shards)
	baseMax := cfg.MaxKeys / shards
	rem := cfg.MaxKeys % shards
	for i := range shardSlice {
		capHint := baseMax
		if i < rem {
			capHint++
		}
		shardSlice[i] = shard{
			buckets: make(map[string]*bucket),
			maxKeys: capHint,
		}
	}

	l := &Limiter{
		params:           params,
		burst:            cfg.Burst,
		idleTTL:          idleTTL,
		hasCustomIdleTTL: hasCustomIdleTTL,
		janitorInterval:  janitorInterval,
		clock:            clk,
		shards:           shardSlice,
		shardMask:        uint64(shards - 1),
		stopCh:           make(chan struct{}),
		doneCh:           make(chan struct{}),
	}

	l.startJanitor()
	return l, nil
}

// Allow checks and consumes 1 token for key without blocking.
// Existing keys allocate zero bytes; new keys allocate one bucket struct.
// Calling Allow after Close still enforces limits (Close only stops the background janitor).
func (l *Limiter) Allow(_ context.Context, key string) (ratelimit.Decision, error) {
	now := l.clock.Now()
	s := &l.shards[fnv1a64(key)&l.shardMask]

	s.mu.Lock()
	b, exists := s.buckets[key]
	if !exists {
		if len(s.buckets) >= s.maxKeys {
			l.sweepShardLocked(s, now, true)
			if len(s.buckets) >= s.maxKeys {
				s.mu.Unlock()
				return ratelimit.Decision{}, ratelimit.ErrTooManyKeys
			}
		}
		b = &bucket{
			tokens:     l.params.capacityMilli,
			lastRefill: now,
		}
		s.buckets[key] = b
	} else {
		b.refill(now, l.params)
	}

	var dec ratelimit.Decision
	dec.Limit = l.burst

	var uncredited time.Duration
	if b.tokens < l.params.capacityMilli && now.After(b.lastRefill) {
		uncredited = now.Sub(b.lastRefill)
	}

	if b.tokens >= costMilli {
		b.tokens -= costMilli
		dec.Allowed = true
		dec.Remaining = int(b.tokens / milliScale)
		dec.RetryAfter = 0
		missing := uint64(l.params.capacityMilli - b.tokens)
		dec.ResetAfter = remainingDuration(missing, l.params.perNs, l.params.rateMilli, uncredited)
	} else {
		dec.Allowed = false
		dec.Remaining = 0
		neededForOne := uint64(costMilli - b.tokens)
		dec.RetryAfter = remainingDuration(neededForOne, l.params.perNs, l.params.rateMilli, uncredited)
		missing := uint64(l.params.capacityMilli - b.tokens)
		dec.ResetAfter = remainingDuration(missing, l.params.perNs, l.params.rateMilli, uncredited)
	}

	s.mu.Unlock()
	return dec, nil
}

func remainingDuration(milliNeeded, perNs, rateMilli uint64, uncredited time.Duration) time.Duration {
	if milliNeeded == 0 {
		return 0
	}
	d := ceilDuration(milliNeeded, perNs, rateMilli)
	if uncredited > 0 {
		if d <= uncredited {
			return time.Nanosecond
		}
		d -= uncredited
	}
	return d
}

func (l *Limiter) sweepShardLocked(s *shard, now time.Time, aggressive bool) int {
	evicted := 0
	for k, b := range s.buckets {
		idleEnough := !now.Before(b.lastRefill) && now.Sub(b.lastRefill) >= l.idleTTL
		if idleEnough || (aggressive && !l.hasCustomIdleTTL && b.isFullAt(now, l.params)) {
			delete(s.buckets, k)
			evicted++
		}
	}
	return evicted
}

// fnv1a64 computes the FNV-1a 64-bit hash over key without allocating a []byte or hash.Hash64.
func fnv1a64(key string) uint64 {
	h := fnvOffset64
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= fnvPrime64
	}
	return h
}
