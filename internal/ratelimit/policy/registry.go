package policy

import (
	"fmt"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/slidingwindow"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
)

const defaultRegistryMaxKeys = 100_000

type limiterEntry struct {
	limiter ratelimit.Limiter
	closeFn func()
}

// Registry holds immutable compiled policies, API key bindings, and active limiters
// for a single routing snapshot.
type Registry struct {
	policies map[string]Policy
	limiters map[string]limiterEntry
	apiKeys  map[[32]byte]APIKeyEntry
}

// BuildRegistry constructs a Registry from cfg. When prev is provided, any policy whose
// value is unchanged reuses its existing Limiter instance so counters survive hot reloads.
// Changed or removed policies receive fresh Limiters (state resets) and old unused
// limiters should be closed via prev.CloseUnused(newReg) after swapping the snapshot.
func BuildRegistry(cfg config.RoutesConfig, maxKeys int, prev *Registry, clk ratelimit.Clock) (*Registry, error) {
	if maxKeys <= 0 {
		maxKeys = defaultRegistryMaxKeys
	}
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

		if prev != nil {
			if oldPol, ok := prev.policies[p.ID]; ok && oldPol == p {
				if oldEntry, exists := prev.limiters[p.ID]; exists {
					limiters[p.ID] = oldEntry
					continue
				}
			}
		}

		entry, err := newLimiterForPolicy(p, maxKeys, clk)
		if err != nil {
			cleanupNew()
			return nil, err
		}
		newlyCreated = append(newlyCreated, entry.closeFn)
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

func newLimiterForPolicy(p Policy, maxKeys int, clk ratelimit.Clock) (limiterEntry, error) {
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
		return limiterEntry{limiter: l, closeFn: l.Close}, nil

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
		return limiterEntry{limiter: l, closeFn: l.Close}, nil

	default:
		return limiterEntry{}, fmt.Errorf("policy %q: unsupported algorithm %q", p.ID, p.Algorithm)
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
