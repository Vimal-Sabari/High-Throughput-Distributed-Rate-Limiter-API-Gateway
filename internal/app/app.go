// Package app coordinates the gateway composition root, route/policy reload, and application lifecycle.
package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/server"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// App represents the runnable gateway application and its explicit dependencies.
type App struct {
	cfg         config.Config
	logger      *slog.Logger
	router      *router.Router
	server      *server.Server
	transport   *http.Transport
	redis       *redisstore.Client
	checkerOpts []upstream.CheckerOption
	reloadMu    sync.Mutex
	closed      bool
}

// New loads and validates the initial routes/policies snapshot, initializes optional Redis
// connectivity, starts active health checkers, and wires the router -> rate-limit -> proxy pipeline.
func New(cfg config.Config, logger *slog.Logger, checkerOpts ...upstream.CheckerOption) (*App, error) {
	if logger == nil {
		// Fall back to a no-op logger rather than using a global or panicking.
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	routesCfg, err := config.LoadRoutesFile(cfg.RoutesFile)
	if err != nil {
		return nil, fmt.Errorf("app: load routes: %w", err)
	}
	initialSnap, err := router.BuildSnapshotWithConfig(routesCfg, nil, logger, cfg.LimiterMaxKeys, nil, checkerOpts...)
	if err != nil {
		return nil, fmt.Errorf("app: validate routes: %w", err)
	}

	// Share a single long-lived transport across all upstream pools so connection
	// pooling and idle limits apply globally.
	transport := proxy.NewTransport(cfg.Proxy)
	reverseProxy, err := proxy.New(cfg.Server.RequestTimeout, transport, logger)
	if err != nil {
		initialSnap.CloseAllLimiters()
		return nil, fmt.Errorf("app: create reverse proxy: %w", err)
	}

	var redisClient *redisstore.Client
	if cfg.Redis.Addr != "" {
		redisClient, err = initRedis(cfg.Redis, logger)
		if err != nil {
			initialSnap.CloseAllLimiters()
			return nil, err
		}
	}

	rateLimitedProxy := middleware.RateLimit(routePolicyLookup, cfg.TrustedProxies, logger)(reverseProxy)

	initialSnap.StartCheckers()

	rt := router.New(initialSnap, rateLimitedProxy)
	srv := server.New(cfg.Server, rt, transport, logger)

	return &App{
		cfg:         cfg,
		logger:      logger,
		router:      rt,
		server:      srv,
		transport:   transport,
		redis:       redisClient,
		checkerOpts: checkerOpts,
	}, nil
}

func initRedis(cfg config.RedisConfig, logger *slog.Logger) (*redisstore.Client, error) {
	client, err := redisstore.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("app: init redis client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout+cfg.ReadTimeout)
	defer cancel()

	if err := client.Ping(pingCtx); err != nil {
		if cfg.RequireOnStart {
			_ = client.Close()
			return nil, fmt.Errorf("app: redis startup ping failed: %w", err)
		}
		logger.Warn(
			"redis unavailable at startup; continuing",
			slog.String("addr", cfg.Addr),
			slog.String("error_kind", redisstore.Classify(err).String()),
			slog.Any("error", err),
		)
		return client, nil
	}

	version, verErr := client.ServerVersion(pingCtx)
	if verErr != nil {
		logger.Warn(
			"redis connected but failed to read server version",
			slog.String("addr", cfg.Addr),
			slog.Int("db", cfg.DB),
			slog.Any("error", verErr),
		)
		return client, nil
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
	return client, nil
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

// Run starts the HTTP server, waits for ctx cancellation, gracefully drains traffic,
// and stops all active health checkers and rate-limiter janitors before returning.
func (a *App) Run(ctx context.Context) error {
	defer a.Close()

	snap := a.router.Snapshot()
	a.logger.Info(
		"starting",
		slog.String("listen_addr", a.cfg.Server.ListenAddr),
		slog.String("routes_file", a.cfg.RoutesFile),
		slog.Int("routes", snap.RouteCount),
		slog.Int("pools", snap.PoolCount),
		slog.String("log_level", a.cfg.Log.Level),
	)

	if err := a.server.Run(ctx); err != nil {
		return fmt.Errorf("app: run server: %w", err)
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
		a.logger.ErrorContext(
			ctx,
			"routes reload failed",
			slog.String("routes_file", a.cfg.RoutesFile),
			slog.Any("error", err),
		)
		return fmt.Errorf("reload routes: %w", err)
	}

	oldSnap := a.router.Snapshot()
	newSnap, err := router.BuildSnapshotWithConfig(routesCfg, oldSnap, a.logger, a.cfg.LimiterMaxKeys, nil, a.checkerOpts...)
	if err != nil {
		a.logger.ErrorContext(
			ctx,
			"routes reload validation failed",
			slog.String("routes_file", a.cfg.RoutesFile),
			slog.Any("error", err),
		)
		return fmt.Errorf("reload routes: %w", err)
	}

	newSnap.StartCheckers()
	a.router.Swap(newSnap)
	oldSnap.StopCheckers()
	oldSnap.CloseUnusedLimiters(newSnap)

	a.logger.InfoContext(
		ctx,
		"routes reloaded",
		slog.String("routes_file", a.cfg.RoutesFile),
		slog.Int("routes", newSnap.RouteCount),
		slog.Int("pools", newSnap.PoolCount),
	)
	return nil
}

// Router exposes the active router handler (primarily for test inspection).
func (a *App) Router() *router.Router {
	return a.router
}

// RedisClient returns the configured Redis client wrapper, or nil when Redis is disabled.
func (a *App) RedisClient() *redisstore.Client {
	return a.redis
}
