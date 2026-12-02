package policy

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

const defaultRegistryMaxKeys = 100_000

// BuildOptions configures whether a Registry constructs local in-process limiters or
// distributed Redis-backed Lua limiters.
type BuildOptions struct {
	Backend     string
	MaxKeys     int
	Clock       ratelimit.Clock
	RedisClient *redisstore.Client
}

type limiterEntry struct {
	id        string
	limiter   ratelimit.Limiter
	closeFn   func()
	preloadFn func(context.Context) error
}

// Registry holds immutable compiled policies, API key bindings, and active limiters
// for a single routing snapshot.
type Registry struct {
	policies map[string]Policy
	limiters map[string]limiterEntry
	apiKeys  map[[32]byte]APIKeyEntry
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
// ("local" default or "redis"). On backend="redis", each policy maps to a stateless Redis Lua
// limiter sharing opts.RedisClient: policy edits under the same ID retain Redis state (clamping or
// applying new limits immediately), while changing Algorithm alters the Redis key suffix.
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
			entry, err = newRedisLimiterForPolicy(p, opts.RedisClient)
		} else {
			entry, err = newLocalLimiterForPolicy(p, maxKeys, clk)
		}
		if err != nil {
			cleanupNew()
			return nil, err
		}
		if entry.closeFn != nil {
			newlyCreated = append(newlyCreated, entry.closeFn)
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

func newRedisLimiterForPolicy(p Policy, client *redisstore.Client) (limiterEntry, error) {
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
		return limiterEntry{id: p.ID, limiter: l, preloadFn: l.Preload}, nil

	case AlgorithmSlidingWindow:
		l, err := redisstore.NewSlidingWindow(client, redisstore.SlidingWindowConfig{
			Limit:    p.Limit,
			Window:   p.Window,
			PolicyID: p.ID,
		})
		if err != nil {
			return limiterEntry{}, fmt.Errorf("policy %q: create redis sliding_window limiter: %w", p.ID, err)
		}
		return limiterEntry{id: p.ID, limiter: l, preloadFn: l.Preload}, nil

	default:
		return limiterEntry{}, fmt.Errorf("policy %q: unsupported algorithm %q", p.ID, p.Algorithm)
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

// CloseUnused closes limiters in r that were NOT reused in next.
// Call this only after swapping the new snapshot into active service.
func (r *Registry) CloseUnused(next *Registry) {
	if r == nil {
		return
	}
	for id, oldEntry := range r.limiters {
		if oldEntry.closeFn == nil {
			continue
		}
		if next != nil {
			if nextEntry, ok := next.limiters[id]; ok && nextEntry.limiter == oldEntry.limiter {
				continue
			}
		}
		oldEntry.closeFn()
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
	}
}
