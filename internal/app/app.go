// Package app coordinates the gateway composition root, route/policy reload, and application lifecycle.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/admin"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/server"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// App represents the runnable gateway application and its explicit dependencies.
type App struct {
	cfg            config.Config
	logger         *slog.Logger
	router         *router.Router
	server         *server.Server
	admin          *admin.Server
	metrics        *metrics.Registry
	transport      *http.Transport
	redis          *redisstore.Client
	detector       *fallback.Detector
	globalOverload *overload.Limiter
	checkerOpts    []upstream.CheckerOption
	reloadMu       sync.Mutex
	closed         bool
	adminAddrBox   atomic.Value
}

// HandlerDeps supplies optional overrides for constructing the gateway HTTP handler chain
// without binding TCP listeners (intended for benchmarks and isolated integration harnesses).
type HandlerDeps struct {
	Logger          *slog.Logger
	Transport       http.RoundTripper
	EnableMetrics   bool
	DisableCheckers bool
	CheckerOpts     []upstream.CheckerOption
}

// BuildHandler constructs the complete public gateway HTTP handler chain using cfg and deps
// without starting listeners. The returned cleanup func releases limiters, transport pools,
// and optional Redis/health-checker resources.
func BuildHandler(cfg config.Config, deps HandlerDeps) (http.Handler, func(), error) {
	application, err := newWithDeps(cfg, deps)
	if err != nil {
		return nil, nil, err
	}
	return application.PublicHandler(), application.Close, nil
}

// New loads and validates the initial routes/policies snapshot, initializes optional Redis
// connectivity, starts active health checkers, and wires the router -> rate-limit -> proxy pipeline.
func New(cfg config.Config, logger *slog.Logger, checkerOpts ...upstream.CheckerOption) (*App, error) {
	return newWithDeps(cfg, HandlerDeps{
		Logger:      logger,
		CheckerOpts: checkerOpts,
	})
}

func newWithDeps(cfg config.Config, deps HandlerDeps) (*App, error) {
	logger := deps.Logger
	if logger == nil {
		// Fall back to a no-op logger rather than using a global or panicking.
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.InstanceID != "" {
		logger = logger.With(slog.String("instance", cfg.InstanceID))
	}
	if cfg.LimiterBackend == "" {
		cfg.LimiterBackend = config.LimiterBackendLocal
	}
	if cfg.LimiterBackend == config.LimiterBackendRedis && cfg.Redis.Addr == "" {
		return nil, fmt.Errorf("app: limiter backend %q requires GATEWAY_REDIS_ADDR", cfg.LimiterBackend)
	}
	if cfg.Pprof.Enabled && cfg.AdminAddr == "" {
		return nil, errors.New("app: GATEWAY_PPROF_ENABLED=true requires GATEWAY_ADMIN_ADDR")
	}
	if cfg.Pprof.MutexFraction > 0 {
		runtime.SetMutexProfileFraction(cfg.Pprof.MutexFraction)
	}
	if cfg.Pprof.BlockRate > 0 {
		runtime.SetBlockProfileRate(cfg.Pprof.BlockRate)
	}
	if cfg.Pprof.Enabled {
		logger.Warn(
			"pprof profiling enabled on unauthenticated admin listener; exposes runtime memory and stack internals",
			slog.String("admin_addr", cfg.AdminAddr),
			slog.Int("mutex_fraction", cfg.Pprof.MutexFraction),
			slog.Int("block_rate_ns", cfg.Pprof.BlockRate),
		)
	}

	var redisClient *redisstore.Client
	var initialDegraded bool
	if cfg.Redis.Addr != "" {
		var err error
		redisClient, initialDegraded, err = initRedis(cfg.Redis, logger)
		if err != nil {
			return nil, err
		}
	}

	var detector *fallback.Detector
	if cfg.LimiterBackend == config.LimiterBackendRedis {
		var err error
		detector, err = fallback.NewDetector(normalizeDetectorConfig(cfg, initialDegraded, logger))
		if err != nil {
			if redisClient != nil {
				_ = redisClient.Close()
			}
			return nil, fmt.Errorf("app: init redis detector: %w", err)
		}
	}

	routesCfg, err := config.LoadRoutesFile(cfg.RoutesFile)
	if err != nil {
		if redisClient != nil {
			_ = redisClient.Close()
		}
		return nil, fmt.Errorf("app: load routes: %w", err)
	}
	if cfg.LimiterBackend == config.LimiterBackendLocal {
		warnLocalFailureModes(routesCfg, logger)
	}

	globalOverload, err := overload.New(overload.Config{
		MaxConcurrent: cfg.Server.MaxInFlight,
		QueueSize:     cfg.Server.QueueSize,
		QueueTimeout:  cfg.Server.QueueTimeout,
	})
	if err != nil {
		if redisClient != nil {
			_ = redisClient.Close()
		}
		return nil, fmt.Errorf("app: init global overload limiter: %w", err)
	}

	var (
		reg         *metrics.Registry
		httpObs     middleware.HTTPObserver      = middleware.NoopHTTPObserver{}
		rlObs       middleware.RateLimitObserver = middleware.NoopRateLimitObserver{}
		accessObs   middleware.AccessLogObserver = middleware.NoopAccessLogObserver{}
		upstreamObs proxy.UpstreamObserver       = proxy.NoopUpstreamObserver{}
		redisObs    redisstore.OpObserver        = redisstore.NoopOpObserver{}
		onPanic     func()
		rtPtr       atomic.Pointer[router.Router]
		srvPtr      atomic.Pointer[server.Server]
	)
	if cfg.AdminAddr != "" || deps.EnableMetrics {
		reg = metrics.New(metrics.Options{
			SnapshotFn: func() metrics.SnapshotView {
				rt := rtPtr.Load()
				if rt == nil {
					return metrics.SnapshotView{}
				}
				return snapshotToView(rt.Snapshot())
			},
			GlobalOverloadFn: func() metrics.OverloadView {
				return overloadToView(globalOverload.Stats(), cfg.Server.MaxInFlight)
			},
			ConnectionsFn: func() (int64, int) {
				srv := srvPtr.Load()
				if srv == nil {
					return 0, cfg.Server.MaxConnections
				}
				return srv.ActiveConnections(), srv.MaxConnections()
			},
			RedisEnabled: cfg.LimiterBackend == config.LimiterBackendRedis,
			DetectorFn: func() metrics.DetectorView {
				return detectorToView(detector)
			},
			RedisPoolFn: func() metrics.RedisPoolView {
				return redisPoolToView(redisClient)
			},
		})
		httpObs = reg
		rlObs = reg
		accessObs = reg
		upstreamObs = reg
		redisObs = reg
		onPanic = reg.IncPanic
	}

	policyOpts := policy.BuildOptions{
		Backend:       cfg.LimiterBackend,
		MaxKeys:       cfg.LimiterMaxKeys,
		RedisClient:   redisClient,
		Detector:      detector,
		Fallback:      cfg.Fallback,
		RedisObserver: redisObs,
	}
	routeLimits := routeValidationLimits(cfg)
	initialSnap, err := router.BuildSnapshotWithLimits(routesCfg, nil, logger, policyOpts, routeLimits, deps.CheckerOpts...)
	if err != nil {
		if redisClient != nil {
			_ = redisClient.Close()
		}
		return nil, fmt.Errorf("app: validate routes: %w", err)
	}

	// Share a single long-lived transport across all upstream pools so connection
	// pooling and idle limits apply globally.
	var (
		transport    *http.Transport
		roundTripper http.RoundTripper = deps.Transport
	)
	if roundTripper == nil {
		transport = proxy.NewTransport(cfg.Proxy)
		roundTripper = transport
	}
	reverseProxy, err := proxy.New(
		cfg.Server.RequestTimeout,
		roundTripper,
		logger,
		proxy.WithDefaultHeaderTimeout(cfg.Proxy.ResponseHeaderTimeout),
		proxy.WithUpstreamObserver(upstreamObs),
	)
	if err != nil {
		initialSnap.CloseAllLimiters()
		if redisClient != nil {
			_ = redisClient.Close()
		}
		return nil, fmt.Errorf("app: create reverse proxy: %w", err)
	}

	if cfg.LimiterBackend == config.LimiterBackendRedis {
		initialSnap.Registry.Preload(context.Background(), logger)
	}

	// Pipeline for non-/healthz routes:
	// Metrics -> BodyLimit -> GlobalShed -> Router -> RateLimit -> PoolBulkhead -> Proxy.
	rateLimitedBulkheadProxy := middleware.RateLimitWithObserver(routePolicyLookup, cfg.TrustedProxies, rlObs, nil, logger)(
		middleware.PoolBulkhead(poolBulkheadLookup, logger)(reverseProxy),
	)

	rt := router.New(initialSnap, rateLimitedBulkheadProxy)
	rtPtr.Store(rt)

	topHandler := middleware.Metrics(httpObs)(
		middleware.BodyLimit(cfg.Server.MaxRequestBodyBytes, logger)(
			middleware.GlobalShed(globalOverload, logger)(rt),
		),
	)
	srv := server.NewWithOptions(cfg.Server, topHandler, transport, logger, server.Options{
		OnPanic:           onPanic,
		AccessLog:         cfg.Log,
		AccessLogObserver: accessObs,
	})
	srvPtr.Store(srv)

	var adminSrv *admin.Server
	if cfg.AdminAddr != "" {
		adminSrv, err = admin.New(admin.Config{
			Addr:            cfg.AdminAddr,
			ShutdownTimeout: cfg.Server.ShutdownTimeout,
			PprofEnabled:    cfg.Pprof.Enabled,
		}, reg.Gatherer(), logger)
		if err != nil {
			initialSnap.CloseAllLimiters()
			if redisClient != nil {
				_ = redisClient.Close()
			}
			return nil, fmt.Errorf("app: init admin server: %w", err)
		}
	}

	if !deps.DisableCheckers {
		initialSnap.StartCheckers()
	}

	return &App{
		cfg:            cfg,
		logger:         logger,
		router:         rt,
		server:         srv,
		admin:          adminSrv,
		metrics:        reg,
		transport:      transport,
		redis:          redisClient,
		detector:       detector,
		globalOverload: globalOverload,
		checkerOpts:    deps.CheckerOpts,
	}, nil
}

func normalizeDetectorConfig(cfg config.Config, initialDegraded bool, logger *slog.Logger) fallback.DetectorConfig {
	fb := cfg.Fallback
	if fb.RedisFailureThreshold <= 0 {
		fb.RedisFailureThreshold = 5
	}
	if fb.RedisProbeInterval <= 0 {
		fb.RedisProbeInterval = time.Second
	}
	if fb.RedisProbeMaxInterval < fb.RedisProbeInterval {
		fb.RedisProbeMaxInterval = 10 * fb.RedisProbeInterval
	}
	return fallback.DetectorConfig{
		FailureThreshold: fb.RedisFailureThreshold,
		ProbeInterval:    fb.RedisProbeInterval,
		ProbeMaxInterval: fb.RedisProbeMaxInterval,
		InitialDegraded:  initialDegraded,
		InstanceID:       cfg.InstanceID,
		Logger:           logger,
	}
}

func warnLocalFailureModes(routesCfg config.RoutesConfig, logger *slog.Logger) {
	var affected []string
	for _, p := range routesCfg.Policies {
		if strings.TrimSpace(p.FailureMode) != "" {
			affected = append(affected, p.ID)
		}
	}
	if len(affected) > 0 {
		logger.Warn(
			"failure_mode configured on policies has no effect when GATEWAY_LIMITER_BACKEND=local",
			slog.String("policies", strings.Join(affected, ",")),
		)
	}
}

func initRedis(cfg config.RedisConfig, logger *slog.Logger) (*redisstore.Client, bool, error) {
	client, err := redisstore.New(cfg)
	if err != nil {
		return nil, false, fmt.Errorf("app: init redis client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout+cfg.ReadTimeout)
	defer cancel()

	if err := client.Ping(pingCtx); err != nil {
		if cfg.RequireOnStart {
			_ = client.Close()
			return nil, false, fmt.Errorf("app: redis startup ping failed: %w", err)
		}
		logger.Warn(
			"redis unavailable at startup; continuing",
			slog.String("addr", cfg.Addr),
			slog.String("error_kind", redisstore.Classify(err).String()),
			slog.Any("error", err),
		)
		return client, true, nil
	}

	version, verErr := client.ServerVersion(pingCtx)
	if verErr != nil {
		logger.Warn(
			"redis connected but failed to read server version",
			slog.String("addr", cfg.Addr),
			slog.Int("db", cfg.DB),
			slog.Any("error", verErr),
		)
		return client, false, nil
	}

	logger.Info(
		"redis connected",
		slog.String("addr", cfg.Addr),
		slog.Int("db", cfg.DB),
		slog.String("version", version),
	)
	if version != "" && !redisstore.IsVersionAtLeast(version, 7, 0) {
		logger.Warn(
			"redis server version is older than recommended 7.0",
			slog.String("addr", cfg.Addr),
			slog.String("version", version),
		)
	}
	return client, false, nil
}

func routeValidationLimits(cfg config.Config) config.RouteValidationLimits {
	return config.RouteValidationLimits{
		WriteTimeout:         cfg.Server.WriteTimeout,
		HeaderTimeoutCeiling: cfg.Proxy.ResponseHeaderTimeout,
	}
}

func poolBulkheadLookup(ctx context.Context) (*overload.Limiter, string, bool) {
	m, ok := router.FromContext(ctx)
	if !ok || m.Pool == nil {
		return nil, "", false
	}
	return m.Pool.Bulkhead, m.Pool.Name, true
}

func routePolicyLookup(ctx context.Context) (middleware.RoutePolicyContext, bool) {
	m, ok := router.FromContext(ctx)
	if !ok {
		return middleware.RoutePolicyContext{}, false
	}
	return middleware.RoutePolicyContext{
		RouteID:       m.RouteID,
		DefaultPolicy: m.DefaultPolicy,
		Registry:      m.Registry,
	}, true
}

// Run binds and starts the public HTTP server first, then (if configured) binds and starts
// the admin metrics listener. On ctx cancellation, the public server drains cleanly before
// shutting down the admin server. Address-in-use on either listener returns a non-nil error.
func (a *App) Run(ctx context.Context) error {
	defer a.Close()

	snap := a.router.Snapshot()
	a.logger.Info(
		"starting",
		slog.String("version", metrics.ResolveVersion()),
		slog.String("listen_addr", a.cfg.Server.ListenAddr),
		slog.String("admin_addr", a.cfg.AdminAddr),
		slog.String("routes_file", a.cfg.RoutesFile),
		slog.String("limiter_backend", a.cfg.LimiterBackend),
		slog.Int("routes", snap.RouteCount),
		slog.Int("pools", snap.PoolCount),
		slog.String("log_level", a.cfg.Log.Level),
		slog.Any("config", a.cfg),
	)

	pubLn, err := a.server.Listen()
	if err != nil {
		return fmt.Errorf("app: public listen: %w", err)
	}

	pubCtx, pubCancel := context.WithCancel(context.Background())
	defer pubCancel()

	pubErrCh := make(chan error, 1)
	go func() {
		pubErrCh <- a.server.Serve(pubCtx, pubLn)
	}()

	var (
		adminLn    net.Listener
		adminErrCh chan error
	)
	if a.admin != nil {
		adminLn, err = a.admin.Listen()
		if err != nil {
			pubCancel()
			<-pubErrCh
			return fmt.Errorf("app: admin listen: %w", err)
		}
		a.adminAddrBox.Store(adminLn.Addr().String())
		a.logger.Info("admin listener started", slog.String("admin_addr", adminLn.Addr().String()))
		adminErrCh = make(chan error, 1)
		go func() {
			adminErrCh <- a.admin.Serve(adminLn)
		}()
	}

	var runErrs []error
	select {
	case <-ctx.Done():
		pubCancel()
		if err := <-pubErrCh; err != nil {
			runErrs = append(runErrs, fmt.Errorf("app: run server: %w", err))
		}
		if a.admin != nil {
			if err := a.admin.Shutdown(context.Background()); err != nil {
				runErrs = append(runErrs, fmt.Errorf("app: shutdown admin: %w", err))
			}
			if err := <-adminErrCh; err != nil {
				runErrs = append(runErrs, fmt.Errorf("app: admin serve: %w", err))
			}
		}

	case err := <-pubErrCh:
		if err != nil {
			runErrs = append(runErrs, fmt.Errorf("app: run server: %w", err))
		}
		if a.admin != nil {
			if sErr := a.admin.Shutdown(context.Background()); sErr != nil {
				runErrs = append(runErrs, fmt.Errorf("app: shutdown admin: %w", sErr))
			}
			if aErr := <-adminErrCh; aErr != nil {
				runErrs = append(runErrs, fmt.Errorf("app: admin serve: %w", aErr))
			}
		}

	case aErr := <-adminErrCh:
		if aErr != nil {
			runErrs = append(runErrs, fmt.Errorf("app: admin serve: %w", aErr))
		}
		pubCancel()
		if pErr := <-pubErrCh; pErr != nil {
			runErrs = append(runErrs, fmt.Errorf("app: run server: %w", pErr))
		}
	}

	if len(runErrs) > 0 {
		return errors.Join(runErrs...)
	}
	a.logger.Info("stopped")
	return nil
}

// Close stops all active health-check goroutines and rate-limiter janitors and closes idle transport connections.
func (a *App) Close() {
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	if a.closed {
		return
	}
	a.closed = true
	if snap := a.router.Snapshot(); snap != nil {
		snap.StopCheckers()
		snap.CloseAllLimiters()
	}
	if a.transport != nil {
		a.transport.CloseIdleConnections()
	}
	if a.redis != nil {
		if err := a.redis.Close(); err != nil {
			a.logger.Warn("redis close failed", slog.Any("error", err))
		}
	}
}

// Reload reads, decodes, validates, and compiles the routes file into a new Snapshot,
// carrying over instance health state and unchanged policy limiters, starting new checkers,
// swapping atomically, and stopping old checkers and unused limiters. On any error, nothing starts or stops.
func (a *App) Reload(ctx context.Context) error {
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()

	if a.closed {
		return nil
	}

	routesCfg, err := config.LoadRoutesFile(a.cfg.RoutesFile)
	if err != nil {
		a.metrics.ObserveConfigReload(false, time.Time{})
		a.logger.ErrorContext(
			ctx,
			"routes reload failed",
			slog.String("routes_file", a.cfg.RoutesFile),
			slog.Any("error", err),
		)
		return fmt.Errorf("reload routes: %w", err)
	}

	var redisObs redisstore.OpObserver = redisstore.NoopOpObserver{}
	if a.metrics != nil {
		redisObs = a.metrics
	}

	oldSnap := a.router.Snapshot()
	newSnap, err := router.BuildSnapshotWithLimits(routesCfg, oldSnap, a.logger, policy.BuildOptions{
		Backend:       a.cfg.LimiterBackend,
		MaxKeys:       a.cfg.LimiterMaxKeys,
		RedisClient:   a.redis,
		Detector:      a.detector,
		Fallback:      a.cfg.Fallback,
		RedisObserver: redisObs,
	}, routeValidationLimits(a.cfg), a.checkerOpts...)
	if err != nil {
		a.metrics.ObserveConfigReload(false, time.Time{})
		a.logger.ErrorContext(
			ctx,
			"routes reload validation failed",
			slog.String("routes_file", a.cfg.RoutesFile),
			slog.Any("error", err),
		)
		return fmt.Errorf("reload routes: %w", err)
	}

	if a.cfg.LimiterBackend == config.LimiterBackendLocal {
		warnLocalFailureModes(routesCfg, a.logger)
	}
	if a.cfg.LimiterBackend == config.LimiterBackendRedis {
		newSnap.Registry.Preload(ctx, a.logger)
	}

	newSnap.StartCheckers()
	a.router.Swap(newSnap)
	oldSnap.StopCheckers()
	oldSnap.CloseUnusedLimiters(newSnap)
	a.metrics.ObserveConfigReload(true, time.Now())

	a.logger.InfoContext(
		ctx,
		"routes reloaded",
		slog.String("routes_file", a.cfg.RoutesFile),
		slog.Int("routes", newSnap.RouteCount),
		slog.Int("pools", newSnap.PoolCount),
	)
	return nil
}

// MetricsRegistry returns the isolated Prometheus metrics registry when admin metrics are enabled, or nil.
func (a *App) MetricsRegistry() *metrics.Registry {
	return a.metrics
}

// AdminBoundAddr returns the actual bound admin listener address once Run has started the admin server, or "".
func (a *App) AdminBoundAddr() string {
	v, _ := a.adminAddrBox.Load().(string)
	return v
}

// Router exposes the active router handler (primarily for test inspection).
func (a *App) Router() *router.Router {
	return a.router
}

// RedisClient returns the configured Redis client wrapper, or nil when Redis is disabled.
func (a *App) RedisClient() *redisstore.Client {
	return a.redis
}

// Detector returns the Redis health detector when running with the Redis backend, or nil otherwise.
func (a *App) Detector() *fallback.Detector {
	return a.detector
}

// PublicHandler returns the public gateway HTTP handler (isolated from http.DefaultServeMux).
func (a *App) PublicHandler() http.Handler {
	if a.server == nil {
		return nil
	}
	return a.server.Handler()
}

// AdminHandler returns the admin HTTP handler (isolated from http.DefaultServeMux), or nil if disabled.
func (a *App) AdminHandler() http.Handler {
	if a.admin == nil {
		return nil
	}
	return a.admin.Handler()
}

// GlobalOverloadStats returns atomic concurrency/shedding counters for the global overload limiter.
func (a *App) GlobalOverloadStats() overload.Stats {
	return a.globalOverload.Stats()
}
