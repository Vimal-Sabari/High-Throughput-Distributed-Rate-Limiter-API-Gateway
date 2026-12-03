package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Options configures a standalone prometheus.Registry and its direct + scrape-time collectors.
// All fields are optional; nil callbacks simply omit live snapshot values cleanly.
type Options struct {
	Version          string
	SnapshotFn       func() SnapshotView
	GlobalOverloadFn func() OverloadView
	ConnectionsFn    func() (active int64, limit int)
	RedisEnabled     bool
	DetectorFn       func() DetectorView
	RedisPoolFn      func() RedisPoolView
}

// Registry owns the isolated Prometheus registry and implements every hot-path observer interface.
type Registry struct {
	prom       *prometheus.Registry
	httpM      *httpMetrics
	upstreamM  *upstreamMetrics
	rateLimitM *rateLimitMetrics
	redisM     *redisMetrics
	configM    *configMetrics
}

// New allocates a dedicated prometheus.Registry, registers runtime/process collectors plus all
// Module 14 direct and scrape-time gateway metrics, and returns the wired *Registry.
func New(opts Options) *Registry {
	reg := prometheus.NewRegistry()

	// Default Go runtime and OS process collectors.
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	httpM := newHTTPMetrics(reg)
	upstreamM := newUpstreamMetrics(reg)
	rateLimitM := newRateLimitMetrics(reg)
	configM := newConfigMetrics(reg)

	var redisM *redisMetrics
	if opts.RedisEnabled {
		redisM = newRedisMetrics(reg)
		reg.MustRegister(newRedisCollector(opts.DetectorFn, opts.RedisPoolFn))
	}

	reg.MustRegister(
		newUpstreamCollector(opts.SnapshotFn),
		newOverloadCollector(opts.GlobalOverloadFn, opts.SnapshotFn, opts.ConnectionsFn),
		newConfigCollector(opts.SnapshotFn, configM),
		newBuildCollector(opts.Version),
	)

	return &Registry{
		prom:       reg,
		httpM:      httpM,
		upstreamM:  upstreamM,
		rateLimitM: rateLimitM,
		redisM:     redisM,
		configM:    configM,
	}
}

// Gatherer returns the isolated Prometheus registry as a Gatherer/Registerer for admin serving and linting.
func (r *Registry) Gatherer() *prometheus.Registry {
	return r.prom
}
