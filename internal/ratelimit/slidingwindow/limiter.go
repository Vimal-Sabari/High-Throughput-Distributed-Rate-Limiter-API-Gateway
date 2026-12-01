package slidingwindow

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"sync"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

const (
	// DefaultShards is the default power-of-two shard count for the key map.
	DefaultShards = 64
	// DefaultJanitorInterval is the default background sweep interval when not configured.
	DefaultJanitorInterval = 30 * time.Second
	// DefaultMaxMemoryBytes caps worst-case ring-buffer memory (Limit * MaxKeys * 8) at 512 MiB.
	DefaultMaxMemoryBytes int64 = 512 << 20

	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

// Config configures a local sharded sliding-window-log Limiter.
type Config struct {
	Limit           int
	Window          time.Duration
	MaxKeys         int
	Shards          int
	MaxMemoryBytes  int64
	JanitorInterval time.Duration
	Clock           ratelimit.Clock
}

// Limiter is an exact, sharded sliding-window-log implementation of ratelimit.Limiter.
type Limiter struct {
	limit           int
	windowNs        int64
	janitorInterval time.Duration
	clock           ratelimit.Clock

	shards    []shard
	shardMask uint64

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

type shard struct {
	mu      sync.Mutex
	logs    map[string]*windowLog
	maxKeys int
}

// New validates cfg (including the ring-buffer memory guard), initializes shards,
// starts the background janitor, and returns a *Limiter.
func New(cfg Config) (*Limiter, error) {
	var errs []error

	if cfg.Limit < 1 {
		errs = append(errs, fmt.Errorf("slidingwindow: Limit (%d) must be >= 1", cfg.Limit))
	}
	if cfg.Window <= 0 {
		errs = append(errs, fmt.Errorf("slidingwindow: Window (%s) must be > 0", cfg.Window))
	}
	if cfg.MaxKeys <= 0 {
		errs = append(errs, fmt.Errorf("slidingwindow: MaxKeys (%d) must be > 0", cfg.MaxKeys))
	}

	shards := cfg.Shards
	if shards == 0 {
		shards = DefaultShards
	} else if shards < 0 || (shards&(shards-1)) != 0 {
		errs = append(errs, fmt.Errorf("slidingwindow: Shards (%d) must be a positive power of two", cfg.Shards))
	}

	maxMem := cfg.MaxMemoryBytes
	if maxMem < 0 {
		errs = append(errs, fmt.Errorf("slidingwindow: MaxMemoryBytes (%d) must be >= 0", cfg.MaxMemoryBytes))
	} else if maxMem == 0 {
		maxMem = DefaultMaxMemoryBytes
	}

	if cfg.JanitorInterval < 0 {
		errs = append(errs, fmt.Errorf("slidingwindow: JanitorInterval (%s) must be >= 0", cfg.JanitorInterval))
	}

	if cfg.Limit >= 1 && cfg.MaxKeys > 0 && maxMem > 0 {
		if exceedsMemoryCeiling(cfg.Limit, cfg.MaxKeys, maxMem) {
			errs = append(errs, fmt.Errorf(
				"slidingwindow: worst-case memory (Limit=%d * MaxKeys=%d * 8 bytes) exceeds ceiling (%d bytes)",
				cfg.Limit, cfg.MaxKeys, maxMem,
			))
		}
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	clk := cfg.Clock
	if clk == nil {
		clk = ratelimit.RealClock{}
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
			logs:    make(map[string]*windowLog),
			maxKeys: capHint,
		}
	}

	l := &Limiter{
		limit:           cfg.Limit,
		windowNs:        int64(cfg.Window),
		janitorInterval: janitorInterval,
		clock:           clk,
		shards:          shardSlice,
		shardMask:       uint64(shards - 1),
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}

	l.startJanitor()
	return l, nil
}

// Allow checks and conditionally records a request timestamp for key without blocking.
// Existing keys allocate zero bytes; new keys lazily allocate one windowLog with an int64 ring of size Limit.
func (l *Limiter) Allow(_ context.Context, key string) (ratelimit.Decision, error) {
	nowNs := l.clock.Now().UnixNano()
	s := &l.shards[fnv1a64(key)&l.shardMask]

	s.mu.Lock()
	log, exists := s.logs[key]
	if !exists {
		if len(s.logs) >= s.maxKeys {
			l.sweepShardLocked(s, nowNs)
			if len(s.logs) >= s.maxKeys {
				s.mu.Unlock()
				return ratelimit.Decision{}, ratelimit.ErrTooManyKeys
			}
		}
		log = newWindowLog(l.limit, nowNs)
		s.logs[key] = log
	}

	dec := log.allow(nowNs, l.windowNs, l.limit)
	s.mu.Unlock()
	return dec, nil
}

func (l *Limiter) sweepShardLocked(s *shard, nowNs int64) int {
	evicted := 0
	for k, w := range s.logs {
		if w.isExpiredAt(nowNs, l.windowNs) {
			delete(s.logs, k)
			evicted++
		}
	}
	return evicted
}

func exceedsMemoryCeiling(limit, maxKeys int, maxBytes int64) bool {
	entriesHi, entriesLo := bits.Mul64(uint64(limit), uint64(maxKeys))
	if entriesHi != 0 {
		return true
	}
	bytesHi, bytesLo := bits.Mul64(entriesLo, 8)
	if bytesHi != 0 {
		return true
	}
	return bytesLo > uint64(maxBytes)
}

func fnv1a64(key string) uint64 {
	h := fnvOffset64
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= fnvPrime64
	}
	return h
}
