package redisstore

import (
	"context"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

// OpObserver observes client-side Redis rate-limit operations inside fallback Guards
// so requests short-circuited while Redis is Degraded are not counted as Redis operations.
type OpObserver interface {
	ObserveRedisOp(op, outcome string, d time.Duration)
}

// NoopOpObserver is the default zero-overhead observer when metrics are disabled.
type NoopOpObserver struct{}

// ObserveRedisOp implements OpObserver as a no-op.
func (NoopOpObserver) ObserveRedisOp(string, string, time.Duration) {}

// InstrumentedLimiter decorates a Redis ratelimit.Limiter to measure client-observed
// operation duration (including connection pool wait) and outcome classification.
type InstrumentedLimiter struct {
	op    string
	inner ratelimit.Limiter
	obs   OpObserver
	nowFn func() time.Time
}

var _ ratelimit.Limiter = (*InstrumentedLimiter)(nil)

// WrapLimiter wraps inner with op ("tb"|"swl") observation; if obs is nil or inner is nil,
// inner is returned directly without allocation or overhead.
func WrapLimiter(op string, inner ratelimit.Limiter, obs OpObserver, nowFn func() time.Time) ratelimit.Limiter {
	if inner == nil || obs == nil {
		return inner
	}
	if _, noop := obs.(NoopOpObserver); noop {
		return inner
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &InstrumentedLimiter{
		op:    op,
		inner: inner,
		obs:   obs,
		nowFn: nowFn,
	}
}

// Allow calls inner.Allow and reports duration and classified outcome to OpObserver.
func (l *InstrumentedLimiter) Allow(ctx context.Context, key string) (ratelimit.Decision, error) {
	start := l.nowFn()
	dec, err := l.inner.Allow(ctx, key)
	elapsed := l.nowFn().Sub(start)
	if err == nil {
		l.obs.ObserveRedisOp(l.op, "success", elapsed)
		return dec, nil
	}
	l.obs.ObserveRedisOp(l.op, Classify(err).String(), elapsed)
	return dec, err
}

// LeaseAcquireCaller matches fallback.LeaseAcquirer without introducing a package cycle.
type LeaseAcquireCaller interface {
	Acquire(ctx context.Context, clientHash string) (LeaseGrant, error)
}

// InstrumentedLeaseAcquirer wraps a LeaseAcquirer to observe Redis "lease" operations
// only when the fallback Guard actually calls Redis (never on local lease hits or Skip).
type InstrumentedLeaseAcquirer struct {
	inner LeaseAcquireCaller
	obs   OpObserver
	nowFn func() time.Time
}

// WrapLeaseAcquirer wraps inner with "lease" operation observation; returns nil if inner is nil.
func WrapLeaseAcquirer(inner LeaseAcquireCaller, obs OpObserver, nowFn func() time.Time) *InstrumentedLeaseAcquirer {
	if nowFn == nil {
		nowFn = time.Now
	}
	if obs == nil {
		obs = NoopOpObserver{}
	}
	return &InstrumentedLeaseAcquirer{
		inner: inner,
		obs:   obs,
		nowFn: nowFn,
	}
}

// Acquire delegates to inner and records Redis round-trip duration and classified outcome.
func (a *InstrumentedLeaseAcquirer) Acquire(ctx context.Context, clientHash string) (LeaseGrant, error) {
	start := a.nowFn()
	grant, err := a.inner.Acquire(ctx, clientHash)
	elapsed := a.nowFn().Sub(start)
	if err == nil {
		a.obs.ObserveRedisOp("lease", "success", elapsed)
		return grant, nil
	}
	a.obs.ObserveRedisOp("lease", Classify(err).String(), elapsed)
	return grant, err
}
