package fallback

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

// ErrLimiterUnavailable indicates the request cannot be rate-limited (e.g. Redis is unavailable
// under fail_closed/lease or bounded_local exhausted MaxKeys) and should receive HTTP 503.
var ErrLimiterUnavailable = errors.New("fallback: rate limiter unavailable")

// GuardConfig wires a primary Redis Limiter, a shared health Detector, a per-policy failure
// mode, and the mode's fallback handler (local Limiter or LeaseLimiter).
type GuardConfig struct {
	Primary     ratelimit.Limiter
	Detector    *Detector
	FailureMode string
	Local       ratelimit.Limiter
	Lease       *LeaseLimiter
	Now         func() time.Time
}

// Guard implements ratelimit.Limiter, routing healthy requests to Primary, gating recovery
// probes through Detector, and executing the configured failure policy when Redis degrades.
type Guard struct {
	primary     ratelimit.Limiter
	detector    *Detector
	failureMode string
	local       ratelimit.Limiter
	lease       *LeaseLimiter
	nowFn       func() time.Time
}

var _ ratelimit.Limiter = (*Guard)(nil)

// NewGuard validates cfg and returns a Guard wrapping a primary Redis limiter.
func NewGuard(cfg GuardConfig) (*Guard, error) {
	if cfg.Detector == nil {
		return nil, errors.New("fallback: Guard requires non-nil Detector")
	}
	mode := cfg.FailureMode
	if mode == "" {
		mode = config.FailureModeFailClosed
	}

	switch mode {
	case config.FailureModeFailClosed, config.FailureModeFailOpen:
		if cfg.Primary == nil {
			return nil, fmt.Errorf("fallback: mode %q requires non-nil Primary", mode)
		}
	case config.FailureModeBoundedLocal:
		if cfg.Primary == nil {
			return nil, fmt.Errorf("fallback: mode %q requires non-nil Primary", mode)
		}
		if cfg.Local == nil {
			return nil, fmt.Errorf("fallback: mode %q requires non-nil Local limiter", mode)
		}
	case config.FailureModeLease:
		if cfg.Lease == nil {
			return nil, fmt.Errorf("fallback: mode %q requires non-nil Lease limiter", mode)
		}
	default:
		return nil, fmt.Errorf("fallback: unsupported failure_mode %q", mode)
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = cfg.Detector.nowFn
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	return &Guard{
		primary:     cfg.Primary,
		detector:    cfg.Detector,
		failureMode: mode,
		local:       cfg.Local,
		lease:       cfg.Lease,
		nowFn:       nowFn,
	}, nil
}

// Allow evaluates clientHash against Primary (or Lease cache in lease mode), applies
// failure_mode on Redis failures or Degraded Skip, and passes context.Canceled through unchanged.
func (g *Guard) Allow(ctx context.Context, clientHash string) (ratelimit.Decision, error) {
	if ctx != nil && errors.Is(ctx.Err(), context.Canceled) {
		return ratelimit.Decision{}, ctx.Err()
	}

	if g.failureMode == config.FailureModeLease {
		return g.lease.Allow(ctx, clientHash)
	}

	act := g.detector.Admit(g.nowFn())
	if act == UseRedis || act == Probe {
		wasProbe := act == Probe
		dec, err := g.primary.Allow(ctx, clientHash)
		if err == nil {
			g.detector.Report(nil, wasProbe)
			if dec.Source == "" {
				dec.Source = ratelimit.SourceRedis
			}
			return dec, nil
		}
		if redisstore.IsKind(err, redisstore.KindCanceled) || errors.Is(err, redisstore.ErrInvalidKeyComponent) {
			g.detector.Report(err, wasProbe)
			return ratelimit.Decision{}, err
		}
		g.detector.Report(err, wasProbe)
	}

	return g.applyFallback(ctx, clientHash)
}

func (g *Guard) applyFallback(ctx context.Context, clientHash string) (ratelimit.Decision, error) {
	switch g.failureMode {
	case config.FailureModeFailOpen:
		return ratelimit.Decision{
			Allowed: true,
			Source:  ratelimit.SourceFailOpen,
		}, nil

	case config.FailureModeFailClosed:
		return ratelimit.Decision{}, ErrLimiterUnavailable

	case config.FailureModeBoundedLocal:
		dec, err := g.local.Allow(ctx, clientHash)
		if err != nil {
			// Bounded key exhaustion (ErrTooManyKeys) fails closed with 503 rather than
			// allowing unbounded map growth under fallback load.
			return ratelimit.Decision{}, fmt.Errorf("%w: %v", ErrLimiterUnavailable, err)
		}
		dec.Source = ratelimit.SourceLocal
		return dec, nil

	default:
		return ratelimit.Decision{}, ErrLimiterUnavailable
	}
}
