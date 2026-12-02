package fallback

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

const (
	defaultLeaseShards          = 64
	defaultLeaseJanitorInterval = 1 * time.Second
	fnvOffset64                 = 14695981039346656037
	fnvPrime64                  = 1099511628211
)

// LeaseAcquirer abstracts Redis chunk checkout for unit testing and production LeaseAcquirer.
type LeaseAcquirer interface {
	Acquire(ctx context.Context, clientHash string) (redisstore.LeaseGrant, error)
}

// LeaseLimiterConfig configures a Stage B per-policy local lease cache backed by Redis.
type LeaseLimiterConfig struct {
	Acquirer        LeaseAcquirer
	Detector        *Detector
	Burst           int
	MaxKeys         int
	Shards          int
	LeaseTTL        time.Duration
	JanitorInterval time.Duration
	Now             func() time.Time
}

type leaseEntry struct {
	tokens    int
	expiresAt time.Time
}

type leaseShard struct {
	mu      sync.Mutex
	entries map[string]leaseEntry
	maxKeys int
}

// LeaseLimiter caches short-lived chunks of tokens acquired atomically from Redis.
// While a lease holds remaining tokens before expiry, requests succeed locally with
// Source=SourceLease and zero Redis calls. On expiry, unspent tokens are discarded
// (conservative under-grant). Remaining is approximate per replica.
type LeaseLimiter struct {
	acquirer        LeaseAcquirer
	detector        *Detector
	burst           int
	leaseTTL        time.Duration
	janitorInterval time.Duration
	nowFn           func() time.Time

	shards    []leaseShard
	shardMask uint64

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

var _ ratelimit.Limiter = (*LeaseLimiter)(nil)

// NewLeaseLimiter validates cfg, starts the bounded background lease reaper, and returns a LeaseLimiter.
func NewLeaseLimiter(cfg LeaseLimiterConfig) (*LeaseLimiter, error) {
	if cfg.Acquirer == nil {
		return nil, errors.New("fallback: LeaseLimiter requires non-nil Acquirer")
	}
	if cfg.Detector == nil {
		return nil, errors.New("fallback: LeaseLimiter requires non-nil Detector")
	}
	if cfg.Burst < 1 {
		return nil, errors.New("fallback: LeaseLimiter Burst must be >= 1")
	}
	if cfg.MaxKeys < 1 {
		return nil, errors.New("fallback: LeaseLimiter MaxKeys must be >= 1")
	}
	if cfg.LeaseTTL <= 0 {
		return nil, errors.New("fallback: LeaseLimiter LeaseTTL must be > 0")
	}

	shards := cfg.Shards
	if shards <= 0 {
		shards = defaultLeaseShards
	}
	if shards&(shards-1) != 0 {
		return nil, fmt.Errorf("fallback: LeaseLimiter Shards (%d) must be a power of two", shards)
	}

	janitorInterval := cfg.JanitorInterval
	if janitorInterval <= 0 {
		janitorInterval = defaultLeaseJanitorInterval
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = cfg.Detector.nowFn
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	slice := make([]leaseShard, shards)
	baseMax := cfg.MaxKeys / shards
	rem := cfg.MaxKeys % shards
	for i := range slice {
		capHint := baseMax
		if i < rem {
			capHint++
		}
		if capHint == 0 {
			capHint = 1
		}
		slice[i] = leaseShard{
			entries: make(map[string]leaseEntry),
			maxKeys: capHint,
		}
	}

	l := &LeaseLimiter{
		acquirer:        cfg.Acquirer,
		detector:        cfg.Detector,
		burst:           cfg.Burst,
		leaseTTL:        cfg.LeaseTTL,
		janitorInterval: janitorInterval,
		nowFn:           nowFn,
		shards:          slice,
		shardMask:       uint64(shards - 1),
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
	go l.janitorLoop()
	return l, nil
}

// Allow spends a cached local lease token if live, otherwise acquires a fresh chunk from
// Redis (subject to Detector probing/degraded gating).
func (l *LeaseLimiter) Allow(ctx context.Context, clientHash string) (ratelimit.Decision, error) {
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return ratelimit.Decision{}, ctx.Err()
	}

	now := l.nowFn()
	s := &l.shards[fnv1a64(clientHash)&l.shardMask]

	// (1) Fast local spend when a live non-empty lease exists.
	s.mu.Lock()
	if ent, ok := s.entries[clientHash]; ok {
		if now.Before(ent.expiresAt) && ent.tokens > 0 {
			ent.tokens--
			rem := ent.tokens
			reset := ent.expiresAt.Sub(now)
			if rem == 0 {
				delete(s.entries, clientHash)
			} else {
				s.entries[clientHash] = ent
			}
			s.mu.Unlock()
			return ratelimit.Decision{
				Allowed:    true,
				Limit:      l.burst,
				Remaining:  rem,
				ResetAfter: reset,
				Source:     ratelimit.SourceLease,
			}, nil
		}
		delete(s.entries, clientHash)
	}
	s.mu.Unlock()

	// (2) Acquire chunk from Redis only if detector permits Redis.
	act := l.detector.Admit(now)
	if act == Skip {
		return ratelimit.Decision{}, ErrLimiterUnavailable
	}

	wasProbe := act == Probe
	grant, err := l.acquirer.Acquire(ctx, clientHash)
	if err != nil {
		if redisstore.IsKind(err, redisstore.KindCanceled) || errors.Is(err, redisstore.ErrInvalidKeyComponent) {
			l.detector.Report(err, wasProbe)
			return ratelimit.Decision{}, err
		}
		l.detector.Report(err, wasProbe)
		return ratelimit.Decision{}, fmt.Errorf("%w: %v", ErrLimiterUnavailable, err)
	}
	l.detector.Report(nil, wasProbe)

	if grant.Granted == 0 {
		return ratelimit.Decision{
			Allowed:    false,
			Limit:      l.burst,
			Remaining:  0,
			RetryAfter: grant.RetryAfter,
			ResetAfter: grant.RetryAfter,
			Source:     ratelimit.SourceLease,
		}, nil
	}

	// Spend 1 token immediately and store remaining (Granted - 1) tokens locally until now + LeaseTTL.
	leftLocal := grant.Granted - 1
	if leftLocal > 0 {
		expiresAt := l.nowFn().Add(l.leaseTTL)
		s.mu.Lock()
		if _, exists := s.entries[clientHash]; !exists && len(s.entries) >= s.maxKeys {
			sweepLeaseShardLocked(s, now)
			if len(s.entries) >= s.maxKeys {
				s.mu.Unlock()
				return ratelimit.Decision{}, fmt.Errorf("%w: %v", ErrLimiterUnavailable, ratelimit.ErrTooManyKeys)
			}
		}
		s.entries[clientHash] = leaseEntry{
			tokens:    leftLocal,
			expiresAt: expiresAt,
		}
		s.mu.Unlock()
	}

	return ratelimit.Decision{
		Allowed:    true,
		Limit:      l.burst,
		Remaining:  leftLocal + grant.Remaining,
		RetryAfter: 0,
		ResetAfter: l.leaseTTL,
		Source:     ratelimit.SourceLease,
	}, nil
}

// Close stops the background lease janitor goroutine and waits for exit. Safe to call multiple times.
func (l *LeaseLimiter) Close() {
	if l == nil {
		return
	}
	l.closeOnce.Do(func() {
		close(l.stopCh)
		<-l.doneCh
	})
}

func (l *LeaseLimiter) janitorLoop() {
	defer close(l.doneCh)
	ticker := time.NewTicker(l.janitorInterval)
	defer ticker.Stop()

	for {
		select {
		case <-l.stopCh:
			return
		case <-ticker.C:
			now := l.nowFn()
			for i := range l.shards {
				s := &l.shards[i]
				s.mu.Lock()
				sweepLeaseShardLocked(s, now)
				s.mu.Unlock()
			}
		}
	}
}

func sweepLeaseShardLocked(s *leaseShard, now time.Time) {
	for k, ent := range s.entries {
		if !now.Before(ent.expiresAt) || ent.tokens <= 0 {
			delete(s.entries, k)
		}
	}
}

func fnv1a64(s string) uint64 {
	var h uint64 = fnvOffset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= fnvPrime64
	}
	return h
}
