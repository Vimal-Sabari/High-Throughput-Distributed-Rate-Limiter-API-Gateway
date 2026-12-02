package router

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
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

// BuildSnapshotWithBackend validates cfg, builds pools with health carryover, builds policy
// limiters according to policyOpts (local or Redis), compiles the Matcher, and prepares the Checker.
func BuildSnapshotWithBackend(
	cfg config.RoutesConfig,
	prev *Snapshot,
	logger *slog.Logger,
	policyOpts policy.BuildOptions,
	opts ...upstream.CheckerOption,
) (*Snapshot, error) {
	if err := config.Validate(cfg); err != nil {
		return nil, err
	}

	pools := make(map[string]*upstream.Pool, len(cfg.Pools))
	poolList := make([]*upstream.Pool, 0, len(cfg.Pools))

	for _, pc := range cfg.Pools {
		hc, err := config.ResolveHealthCheck(pc.HealthCheck)
		if err != nil {
			return nil, fmt.Errorf("resolve health_check for pool %q: %w", pc.Name, err)
		}

		rawURLs := make([]string, len(pc.Instances))
		for i, inst := range pc.Instances {
			rawURLs[i] = inst.URL
		}
		p, err := upstream.NewPool(pc.Name, rawURLs, hc)
		if err != nil {
			return nil, fmt.Errorf("build pool %q: %w", pc.Name, err)
		}

		if prev != nil && hc.Enabled {
			if prevPool, ok := prev.Pools[pc.Name]; ok {
				carryOverHealth(p, prevPool)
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
		routes = append(routes, Route{
			ID:            rc.ID,
			Host:          rc.Host,
			PathPrefix:    rc.PathPrefix,
			Pool:          pools[rc.Pool],
			DefaultPolicy: rc.Policy,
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

	urlCopy := *r.URL
	urlCopy.Path = m.CleanedPath
	urlCopy.RawPath = ""

	r2 := r.WithContext(WithMatch(r.Context(), m))
	r2.URL = &urlCopy

	rt.next.ServeHTTP(w, r2)
}

func writeNoRoute(w http.ResponseWriter, r *http.Request) {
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
