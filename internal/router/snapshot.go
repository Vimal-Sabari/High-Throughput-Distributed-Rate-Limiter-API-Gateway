package router

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// Snapshot is an immutable compiled routing table, pool map, policy registry, and checker handle.
type Snapshot struct {
	Pools      map[string]*upstream.Pool
	Matcher    *Matcher
	Registry   *policy.Registry
	Checker    *upstream.Checker
	PoolCount  int
	RouteCount int
}

// StartCheckers starts active health-check goroutines for all enabled pools in the snapshot.
func (s *Snapshot) StartCheckers() {
	if s != nil && s.Checker != nil {
		s.Checker.Start()
	}
}

// StopCheckers stops active health-check goroutines and waits for them to exit.
func (s *Snapshot) StopCheckers() {
	if s != nil && s.Checker != nil {
		s.Checker.Stop()
	}
}

// CloseUnusedLimiters stops janitors for limiters in s that were NOT reused by next.
func (s *Snapshot) CloseUnusedLimiters(next *Snapshot) {
	if s == nil || s.Registry == nil {
		return
	}
	var nextReg *policy.Registry
	if next != nil {
		nextReg = next.Registry
	}
	s.Registry.CloseUnused(nextReg)
}

// CloseAllLimiters stops all rate-limiter janitors owned by s.
func (s *Snapshot) CloseAllLimiters() {
	if s != nil && s.Registry != nil {
		s.Registry.CloseAll()
	}
}

// BuildSnapshot validates cfg and compiles an immutable Snapshot with default limiter settings.
func BuildSnapshot(cfg config.RoutesConfig) (*Snapshot, error) {
	return BuildSnapshotWithOptions(cfg, nil, nil)
}

// BuildSnapshotWithOptions compiles a Snapshot with default limiter max-keys and real clock.
func BuildSnapshotWithOptions(cfg config.RoutesConfig, prev *Snapshot, logger *slog.Logger, opts ...upstream.CheckerOption) (*Snapshot, error) {
	return BuildSnapshotWithConfig(cfg, prev, logger, 0, nil, opts...)
}

// BuildSnapshotWithConfig validates cfg and builds a Snapshot using local in-process limiters.
func BuildSnapshotWithConfig(
	cfg config.RoutesConfig,
	prev *Snapshot,
	logger *slog.Logger,
	limiterMaxKeys int,
	clk ratelimit.Clock,
	opts ...upstream.CheckerOption,
) (*Snapshot, error) {
	return BuildSnapshotWithBackend(cfg, prev, logger, policy.BuildOptions{
		Backend: config.LimiterBackendLocal,
		MaxKeys: limiterMaxKeys,
		Clock:   clk,
	}, opts...)
}

// BuildSnapshotWithBackend validates cfg, builds pools with health/breaker/bulkhead carryover,
// builds policy limiters according to policyOpts, compiles the Matcher, and prepares the Checker.
func BuildSnapshotWithBackend(
	cfg config.RoutesConfig,
	prev *Snapshot,
	logger *slog.Logger,
	policyOpts policy.BuildOptions,
	opts ...upstream.CheckerOption,
) (*Snapshot, error) {
	return BuildSnapshotWithLimits(cfg, prev, logger, policyOpts, config.RouteValidationLimits{}, opts...)
}

// BuildSnapshotWithLimits works like BuildSnapshotWithBackend while cross-checking per-route and
// per-pool timeouts against limits (WRITE_TIMEOUT and UPSTREAM_RESPONSE_HEADER_TIMEOUT).
func BuildSnapshotWithLimits(
	cfg config.RoutesConfig,
	prev *Snapshot,
	logger *slog.Logger,
	policyOpts policy.BuildOptions,
	limits config.RouteValidationLimits,
	opts ...upstream.CheckerOption,
) (*Snapshot, error) {
	if err := config.ValidateWithLimits(cfg, limits); err != nil {
		return nil, err
	}

	pools := make(map[string]*upstream.Pool, len(cfg.Pools))
	poolList := make([]*upstream.Pool, 0, len(cfg.Pools))

	for _, pc := range cfg.Pools {
		hc, err := config.ResolveHealthCheck(pc.HealthCheck)
		if err != nil {
			return nil, fmt.Errorf("resolve health_check for pool %q: %w", pc.Name, err)
		}
		brCfg, err := config.ResolveCircuitBreaker(pc.CircuitBreaker)
		if err != nil {
			return nil, fmt.Errorf("resolve circuit_breaker for pool %q: %w", pc.Name, err)
		}
		if logger != nil {
			poolName := pc.Name
			brCfg.OnStateChange = func(from, to breaker.State, reason string) {
				logger.Warn(
					"circuit breaker state changed",
					slog.String("pool", poolName),
					slog.String("from", from.String()),
					slog.String("to", to.String()),
					slog.String("reason", reason),
				)
			}
		}
		retryCfg, err := config.ResolveRetry(pc.Retry)
		if err != nil {
			return nil, fmt.Errorf("resolve retry for pool %q: %w", pc.Name, err)
		}
		headerTimeout, err := config.ResolvePoolHeaderTimeout(pc.HeaderTimeout, limits.HeaderTimeoutCeiling)
		if err != nil {
			return nil, fmt.Errorf("resolve header_timeout for pool %q: %w", pc.Name, err)
		}
		bulkheadCfg, err := config.ResolvePoolOverload(pc)
		if err != nil {
			return nil, fmt.Errorf("resolve bulkhead for pool %q: %w", pc.Name, err)
		}

		rawURLs := make([]string, len(pc.Instances))
		for i, inst := range pc.Instances {
			rawURLs[i] = inst.URL
		}
		p, err := upstream.NewPoolWithOptions(pc.Name, rawURLs, upstream.PoolOptions{
			HealthCheck:   hc,
			BreakerCfg:    brCfg,
			Retry:         retryCfg,
			HeaderTimeout: headerTimeout,
			BulkheadCfg:   bulkheadCfg,
		})
		if err != nil {
			return nil, fmt.Errorf("build pool %q: %w", pc.Name, err)
		}

		if prev != nil {
			if prevPool, ok := prev.Pools[pc.Name]; ok {
				if hc.Enabled {
					carryOverHealth(p, prevPool)
				}
				carryOverBreakers(p, prevPool)
				carryOverBulkhead(p, prevPool)
			}
		}

		pools[pc.Name] = p
		poolList = append(poolList, p)
	}

	var prevReg *policy.Registry
	if prev != nil {
		prevReg = prev.Registry
	}
	reg, err := policy.BuildRegistryWithOptions(cfg, policyOpts, prevReg)
	if err != nil {
		return nil, fmt.Errorf("build policy registry: %w", err)
	}

	routes := make([]Route, 0, len(cfg.Routes))
	for _, rc := range cfg.Routes {
		rtTimeout, err := config.ResolveRouteTimeout(rc.Timeout, limits.WriteTimeout)
		if err != nil {
			return nil, fmt.Errorf("resolve timeout for route %q: %w", rc.ID, err)
		}
		routes = append(routes, Route{
			ID:            rc.ID,
			Host:          rc.Host,
			PathPrefix:    rc.PathPrefix,
			Pool:          pools[rc.Pool],
			DefaultPolicy: rc.Policy,
			Timeout:       rtTimeout,
		})
	}

	return &Snapshot{
		Pools:      pools,
		Matcher:    NewMatcher(routes),
		Registry:   reg,
		Checker:    upstream.NewChecker(poolList, logger, opts...),
		PoolCount:  len(pools),
		RouteCount: len(routes),
	}, nil
}

func carryOverHealth(dst, prev *upstream.Pool) {
	prevHealth := make(map[string]bool, len(prev.Instances))
	for _, inst := range prev.Instances {
		if inst != nil && inst.URL != nil {
			prevHealth[upstream.CanonicalURLKey(inst.URL)] = inst.IsHealthy()
		}
	}
	for _, inst := range dst.Instances {
		if inst != nil && inst.URL != nil {
			if healthy, exists := prevHealth[upstream.CanonicalURLKey(inst.URL)]; exists {
				inst.SetHealthy(healthy)
			}
		}
	}
}

func carryOverBreakers(dst, prev *upstream.Pool) {
	if dst == nil || prev == nil || !dst.BreakerCfg.Equal(prev.BreakerCfg) {
		return
	}
	prevBreakers := make(map[string]*breaker.Breaker, len(prev.Instances))
	for _, inst := range prev.Instances {
		if inst != nil && inst.URL != nil && inst.Breaker != nil {
			prevBreakers[upstream.CanonicalURLKey(inst.URL)] = inst.Breaker
		}
	}
	for _, inst := range dst.Instances {
		if inst != nil && inst.URL != nil {
			if br, exists := prevBreakers[upstream.CanonicalURLKey(inst.URL)]; exists {
				inst.Breaker = br
			}
		}
	}
}

func carryOverBulkhead(dst, prev *upstream.Pool) {
	if dst == nil || prev == nil || prev.Bulkhead == nil {
		return
	}
	if dst.BulkheadCfg.MaxConcurrent > 0 && dst.BulkheadCfg.Equal(prev.BulkheadCfg) {
		dst.Bulkhead = prev.Bulkhead
	}
}

// Router is an http.Handler layer that resolves each request against the active Snapshot,
// stores the Match in context, rewrites r.URL.Path to the cleaned path, and calls next.
type Router struct {
	snap atomic.Pointer[Snapshot]
	next http.Handler
}

// New creates a Router initialized with snap and delegating matched requests to next.
func New(snap *Snapshot, next http.Handler) *Router {
	if next == nil {
		next = http.NotFoundHandler()
	}
	rt := &Router{next: next}
	if snap != nil {
		rt.snap.Store(snap)
	}
	return rt
}

// Swap atomically replaces the active Snapshot for subsequent requests.
// In-flight requests continue using the Snapshot pointer they loaded at entry.
func (rt *Router) Swap(snap *Snapshot) {
	if snap != nil {
		rt.snap.Store(snap)
	}
}

// Snapshot returns the currently active Snapshot pointer.
func (rt *Router) Snapshot() *Snapshot {
	return rt.snap.Load()
}

// ServeHTTP loads the active Snapshot once, matches the request, and forwards or returns 404.
func (rt *Router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s := rt.snap.Load()
	if s == nil || s.Matcher == nil {
		writeNoRoute(w, r)
		return
	}

	m, ok := s.Matcher.Match(r.Host, r.URL.Path)
	if !ok {
		writeNoRoute(w, r)
		return
	}
	m.Registry = s.Registry

	if info := reqinfo.FromContext(r.Context()); info != nil {
		var poolName string
		if m.Pool != nil {
			poolName = m.Pool.Name
		}
		info.SetRoutePool(m.RouteID, poolName)
	}

	r2 := r.WithContext(WithMatch(r.Context(), m))
	if m.CleanedPath != r.URL.Path || r.URL.RawPath != "" {
		urlCopy := *r.URL
		urlCopy.Path = m.CleanedPath
		urlCopy.RawPath = ""
		r2.URL = &urlCopy
	}

	rt.next.ServeHTTP(w, r2)
}

func writeNoRoute(w http.ResponseWriter, r *http.Request) {
	if info := reqinfo.FromContext(r.Context()); info != nil {
		info.SetRoutePool("unmatched", "")
		info.SetOutcome(reqinfo.OutcomeNoRoute)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(struct {
		Error     string `json:"error"`
		RequestID string `json:"request_id,omitempty"`
	}{
		Error:     "no_route",
		RequestID: middleware.RequestIDFromContext(r.Context()),
	})
}
