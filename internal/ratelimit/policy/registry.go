package policy

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

const defaultRegistryMaxKeys = 100_000

// BuildOptions configures whether a Registry constructs local in-process limiters or
// distributed Redis-backed Lua limiters wrapped in outage Guards.
type BuildOptions struct {
	Backend       string
	MaxKeys       int
	Clock         ratelimit.Clock
	RedisClient   *redisstore.Client
	Detector      *fallback.Detector
	Fallback      config.FallbackConfig
	RedisObserver redisstore.OpObserver
}

type fallbackSizingKey struct {
	expectedReplicas int
	safetyPercent    int
}

type limiterEntry struct {
	id            string
	limiter       ratelimit.Limiter
	closeFn       func()
	preloadFn     func(context.Context) error
	localFallback ratelimit.Limiter
	localCloseFn  func()
}

// Registry holds immutable compiled policies, API key bindings, and active limiters
// for a single routing snapshot.
type Registry struct {
	policies map[string]Policy
	limiters map[string]limiterEntry
	apiKeys  map[[32]byte]APIKeyEntry
	sizing   fallbackSizingKey
}

// BuildRegistry constructs a local in-process Registry from cfg. When prev is provided, any policy
// whose value is unchanged reuses its existing Limiter instance so counters survive hot reloads.
// Changed or removed policies receive fresh Limiters (state resets) and old unused limiters should
// be closed via prev.CloseUnused(newReg) after swapping the snapshot.
func BuildRegistry(cfg config.RoutesConfig, maxKeys int, prev *Registry, clk ratelimit.Clock) (*Registry, error) {
	return BuildRegistryWithOptions(cfg, BuildOptions{
		Backend: config.LimiterBackendLocal,
		MaxKeys: maxKeys,
		Clock:   clk,
	}, prev)
}

// BuildRegistryWithOptions constructs a Registry configured according to opts.Backend
// ("local" default or "redis"). On backend="redis", each policy maps to a Guard wrapping a
// stateless Redis Lua limiter (or LeaseLimiter) and sharing opts.Detector & opts.RedisClient.
func BuildRegistryWithOptions(cfg config.RoutesConfig, opts BuildOptions, prev *Registry) (*Registry, error) {
	backend := opts.Backend
	if backend == "" {
		backend = config.LimiterBackendLocal
	}
	switch backend {
	case config.LimiterBackendLocal, config.LimiterBackendRedis:
	default:
		return nil, fmt.Errorf("policy: unsupported limiter backend %q", backend)
	}
	if backend == config.LimiterBackendRedis && opts.RedisClient == nil {
		return nil, fmt.Errorf("policy: backend %q requires a non-nil Redis client", backend)
	}

	maxKeys := opts.MaxKeys
	if maxKeys <= 0 {
		maxKeys = defaultRegistryMaxKeys
	}
	clk := opts.Clock
	if clk == nil {
		clk = ratelimit.RealClock{}
	}

	fbCfg := opts.Fallback
	if fbCfg.SafetyPercent == 0 {
		fbCfg.SafetyPercent = 80
	}
	if fbCfg.LeaseTTL == 0 {
		fbCfg.LeaseTTL = 2 * time.Second
	}
	detector := opts.Detector
	if backend == config.LimiterBackendRedis && detector == nil {
		var err error
		thresh := fbCfg.RedisFailureThreshold
		if thresh <= 0 {
			thresh = 5
		}
		probeBase := fbCfg.RedisProbeInterval
		if probeBase <= 0 {
			probeBase = time.Second
		}
		probeMax := fbCfg.RedisProbeMaxInterval
		if probeMax < probeBase {
			probeMax = 10 * probeBase
		}
		detector, err = fallback.NewDetector(fallback.DetectorConfig{
			FailureThreshold: thresh,
			ProbeInterval:    probeBase,
			ProbeMaxInterval: probeMax,
		})
		if err != nil {
			return nil, fmt.Errorf("policy: init fallback detector: %w", err)
		}
	}

	curSizing := fallbackSizingKey{
		expectedReplicas: fbCfg.ExpectedReplicas,
		safetyPercent:    fbCfg.SafetyPercent,
	}

	policies := make(map[string]Policy, len(cfg.Policies))
	limiters := make(map[string]limiterEntry, len(cfg.Policies))
	var newlyCreated []func()

	cleanupNew := func() {
		for _, fn := range newlyCreated {
			fn()
		}
	}

	for _, pc := range cfg.Policies {
		p, err := ParsePolicy(pc)
		if err != nil {
			cleanupNew()
			return nil, err
		}
		policies[p.ID] = p

		if backend == config.LimiterBackendLocal && prev != nil {
			if oldPol, ok := prev.policies[p.ID]; ok && oldPol == p {
				if oldEntry, exists := prev.limiters[p.ID]; exists {
					limiters[p.ID] = oldEntry
					continue
				}
			}
		}

		var entry limiterEntry
		if backend == config.LimiterBackendRedis {
			if (p.FailureMode == config.FailureModeBoundedLocal || p.FailureMode == config.FailureModeLease) && fbCfg.ExpectedReplicas < 1 {
				cleanupNew()
				return nil, fmt.Errorf("policy %q: failure_mode %q requires GATEWAY_EXPECTED_REPLICAS >= 1", p.ID, p.FailureMode)
			}

			var reuseLocal ratelimit.Limiter
			var reuseLocalClose func()
			if prev != nil && prev.sizing == curSizing {
				if oldPol, ok := prev.policies[p.ID]; ok && oldPol == p {
					if oldEntry, exists := prev.limiters[p.ID]; exists && oldEntry.localFallback != nil {
						reuseLocal = oldEntry.localFallback
						reuseLocalClose = oldEntry.localCloseFn
					}
				}
			}

			entry, err = newRedisGuardedEntry(p, opts.RedisClient, detector, fbCfg, maxKeys, clk, reuseLocal, reuseLocalClose, opts.RedisObserver)
			if err != nil {
				cleanupNew()
				return nil, err
			}
			// Track newly created owned resources (local fallback or lease janitor) not reused from prev.
			if entry.closeFn != nil && entry.localFallback == nil {
				newlyCreated = append(newlyCreated, entry.closeFn)
			} else if entry.localCloseFn != nil && reuseLocal == nil {
				newlyCreated = append(newlyCreated, entry.localCloseFn)
			}
		} else {
			entry, err = newLocalLimiterForPolicy(p, maxKeys, clk)
			if err != nil {
				cleanupNew()
				return nil, err
			}
			if entry.closeFn != nil {
				newlyCreated = append(newlyCreated, entry.closeFn)
			}
		}
		limiters[p.ID] = entry
	}

	apiKeys := make(map[[32]byte]APIKeyEntry, len(cfg.APIKeys))
	for _, ak := range cfg.APIKeys {
		entry, err := ParseAPIKey(ak)
		if err != nil {
			cleanupNew()
			return nil, err
		}
		apiKeys[entry.KeySHA256] = entry
	}

	return &Registry{
		policies: policies,
		limiters: limiters,
		apiKeys:  apiKeys,
		sizing:   curSizing,
	}, nil
}

func newLocalLimiterForPolicy(p Policy, maxKeys int, clk ratelimit.Clock) (limiterEntry, error) {
	switch p.Algorithm {
	case AlgorithmTokenBucket:
		l, err := tokenbucket.New(tokenbucket.Config{
			Rate:    p.Limit,
			Per:     p.Per,
			Burst:   p.Burst,
			MaxKeys: maxKeys,
			Shards:  tokenbucket.DefaultShards,
			Clock:   clk,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create token_bucket limiter: %w", p.ID, err)
		}
		return limiterEntry{id: p.ID, limiter: l, closeFn: l.Close}, nil

	case AlgorithmSlidingWindow:
		l, err := slidingwindow.New(slidingwindow.Config{
			Limit:   p.Limit,
			Window:  p.Window,
			MaxKeys: maxKeys,
			Shards:  slidingwindow.DefaultShards,
			Clock:   clk,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create sliding_window limiter: %w", p.ID, err)
		}
		return limiterEntry{id: p.ID, limiter: l, closeFn: l.Close}, nil

	default:
		return limiterEntry{}, fmt.Errorf("policy %q: unsupported algorithm %q", p.ID, p.Algorithm)
	}
}

func newRedisGuardedEntry(
	p Policy,
	client *redisstore.Client,
	detector *fallback.Detector,
	fbCfg config.FallbackConfig,
	maxKeys int,
	clk ratelimit.Clock,
	reuseLocal ratelimit.Limiter,
	reuseLocalClose func(),
	redisObs redisstore.OpObserver,
) (limiterEntry, error) {
	if p.FailureMode == config.FailureModeLease {
		if p.Algorithm != AlgorithmTokenBucket {
			return limiterEntry{}, fmt.Errorf("policy %q: lease failure_mode requires token_bucket", p.ID)
		}
		sized, err := fallback.ComputeLocalTokenBucket(p.Limit, p.Per, p.Burst, fbCfg.ExpectedReplicas, fbCfg.SafetyPercent)
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: compute lease chunk size: %w", p.ID, err)
		}
		acq, err := redisstore.NewLeaseAcquirer(client, redisstore.LeaseConfig{
			Rate:     p.Limit,
			Per:      p.Per,
			Burst:    p.Burst,
			Want:     sized.Burst,
			PolicyID: p.ID,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create lease acquirer: %w", p.ID, err)
		}
		var leaseAcq fallback.LeaseAcquirer = acq
		if redisObs != nil {
			leaseAcq = redisstore.WrapLeaseAcquirer(acq, redisObs, nil)
		}
		leaseLim, err := fallback.NewLeaseLimiter(fallback.LeaseLimiterConfig{
			Acquirer: leaseAcq,
			Detector: detector,
			Burst:    p.Burst,
			MaxKeys:  maxKeys,
			LeaseTTL: fbCfg.LeaseTTL,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create lease limiter: %w", p.ID, err)
		}
		guard, err := fallback.NewGuard(fallback.GuardConfig{
			Detector:    detector,
			FailureMode: config.FailureModeLease,
			Lease:       leaseLim,
		})
		if err != nil {
			leaseLim.Close()
			return limiterEntry{}, fmt.Errorf("policy %q: wrap lease guard: %w", p.ID, err)
		}
		return limiterEntry{
			id:        p.ID,
			limiter:   guard,
			closeFn:   leaseLim.Close,
			preloadFn: acq.Preload,
		}, nil
	}

	var primary ratelimit.Limiter
	var preloadFn func(context.Context) error
	switch p.Algorithm {
	case AlgorithmTokenBucket:
		l, err := redisstore.NewTokenBucket(client, redisstore.TokenBucketConfig{
			Rate:     p.Limit,
			Per:      p.Per,
			Burst:    p.Burst,
			PolicyID: p.ID,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create redis token_bucket limiter: %w", p.ID, err)
		}
		primary = redisstore.WrapLimiter(string(redisstore.AlgoTokenBucket), l, redisObs, nil)
		preloadFn = l.Preload

	case AlgorithmSlidingWindow:
		l, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
			Limit:    p.Limit,
			Window:   p.Window,
			PolicyID: p.ID,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create redis sliding_window limiter: %w", p.ID, err)
		}
		primary = redisstore.WrapLimiter(string(redisstore.AlgoSlidingWindow), l, redisObs, nil)
		preloadFn = l.Preload

	default:
		return limiterEntry{}, fmt.Errorf("policy %q: unsupported algorithm %q", p.ID, p.Algorithm)
	}

	var localLim ratelimit.Limiter
	var localClose func()
	if p.FailureMode == config.FailureModeBoundedLocal {
		if reuseLocal != nil {
			localLim = reuseLocal
			localClose = reuseLocalClose
		} else {
			var err error
			localLim, localClose, err = newBoundedLocalFallback(p, fbCfg, maxKeys, clk)
			if err != nil {
				return limiterEntry{}, err
			}
		}
	}

	guard, err := fallback.NewGuard(fallback.GuardConfig{
		Primary:     primary,
		Detector:    detector,
		FailureMode: p.FailureMode,
		Local:       localLim,
	})
	if err != nil {
		if localClose != nil && reuseLocal == nil {
			localClose()
		}
		return limiterEntry{}, fmt.Errorf("policy %q: create fallback guard: %w", p.ID, err)
	}

	return limiterEntry{
		id:            p.ID,
		limiter:       guard,
		preloadFn:     preloadFn,
		localFallback: localLim,
		localCloseFn:  localClose,
	}, nil
}

func newBoundedLocalFallback(p Policy, fbCfg config.FallbackConfig, maxKeys int, clk ratelimit.Clock) (ratelimit.Limiter, func(), error) {
	switch p.Algorithm {
	case AlgorithmTokenBucket:
		sized, err := fallback.ComputeLocalTokenBucket(p.Limit, p.Per, p.Burst, fbCfg.ExpectedReplicas, fbCfg.SafetyPercent)
		if err != nil {
			return nil, nil, fmt.Errorf("policy %q: size local token_bucket fallback: %w", p.ID, err)
		}
		l, err := tokenbucket.New(tokenbucket.Config{
			Rate:    sized.Rate,
			Per:     sized.Per,
			Burst:   sized.Burst,
			MaxKeys: maxKeys,
			Shards:  tokenbucket.DefaultShards,
			Clock:   clk,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("policy %q: create local token_bucket fallback: %w", p.ID, err)
		}
		return l, l.Close, nil

	case AlgorithmSlidingWindow:
		sized, err := fallback.ComputeLocalSlidingWindow(p.Limit, p.Window, fbCfg.ExpectedReplicas, fbCfg.SafetyPercent)
		if err != nil {
			return nil, nil, fmt.Errorf("policy %q: size local sliding_window fallback: %w", p.ID, err)
		}
		l, err := slidingwindow.New(slidingwindow.Config{
			Limit:   sized.Limit,
			Window:  sized.Window,
			MaxKeys: maxKeys,
			Shards:  slidingwindow.DefaultShards,
			Clock:   clk,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("policy %q: create local sliding_window fallback: %w", p.ID, err)
		}
		return l, l.Close, nil

	default:
		return nil, nil, fmt.Errorf("policy %q: unsupported algorithm %q", p.ID, p.Algorithm)
	}
}

// Preload loads Redis Lua scripts into Redis's script cache on a best-effort basis.
// Any preload error is logged as a warning and never treated as fatal.
func (r *Registry) Preload(ctx context.Context, logger *slog.Logger) {
	if r == nil {
		return
	}
	for _, entry := range r.limiters {
		if entry.preloadFn == nil {
			continue
		}
		if err := entry.preloadFn(ctx); err != nil && logger != nil {
			logger.WarnContext(
				ctx,
				"redis script preload failed; will fallback on demand",
				slog.String("policy_id", entry.id),
				slog.Any("error", err),
			)
		}
	}
}

// Limiter returns the Limiter instance bound to policyID.
func (r *Registry) Limiter(policyID string) (ratelimit.Limiter, bool) {
	if r == nil {
		return nil, false
	}
	e, ok := r.limiters[policyID]
	return e.limiter, ok
}

// APIKeys returns the read-only map of SHA-256 key digests to APIKeyEntry.
func (r *Registry) APIKeys() map[[32]byte]APIKeyEntry {
	if r == nil {
		return nil
	}
	return r.apiKeys
}

// Policy returns the parsed Policy definition for policyID.
func (r *Registry) Policy(policyID string) (Policy, bool) {
	if r == nil {
		return Policy{}, false
	}
	p, ok := r.policies[policyID]
	return p, ok
}

// CloseUnused closes limiters (and non-reused local fallbacks) in r that were NOT reused in next.
// Call this only after swapping the new snapshot into active service.
func (r *Registry) CloseUnused(next *Registry) {
	if r == nil {
		return
	}
	for id, oldEntry := range r.limiters {
		var nextEntry limiterEntry
		hasNext := false
		if next != nil {
			nextEntry, hasNext = next.limiters[id]
		}
		if oldEntry.closeFn != nil && (!hasNext || nextEntry.limiter != oldEntry.limiter) {
			oldEntry.closeFn()
		}
		if oldEntry.localCloseFn != nil && (!hasNext || nextEntry.localFallback != oldEntry.localFallback) {
			oldEntry.localCloseFn()
		}
	}
}

// CloseAll stops all limiter janitors owned by r.
func (r *Registry) CloseAll() {
	if r == nil {
		return
	}
	for _, entry := range r.limiters {
		if entry.closeFn != nil {
			entry.closeFn()
		}
		if entry.localCloseFn != nil {
			entry.localCloseFn()
		}
	}
}
