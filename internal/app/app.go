// Package app coordinates the gateway composition root, route reload, and application lifecycle.
package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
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
	checkerOpts []upstream.CheckerOption
	reloadMu    sync.Mutex
	closed      bool
}

// New loads and validates the initial routes snapshot, starts active health checkers,
// and wires the shared transport, proxy, router, middleware, and HTTP server.
func New(cfg config.Config, logger *slog.Logger, checkerOpts ...upstream.CheckerOption) (*App, error) {
	if logger == nil {
		// Fall back to a no-op logger rather than using a global or panicking.
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	routesCfg, err := config.LoadRoutesFile(cfg.RoutesFile)
	if err != nil {
		return nil, fmt.Errorf("app: load routes: %w", err)
	}
	initialSnap, err := router.BuildSnapshotWithOptions(routesCfg, nil, logger, checkerOpts...)
	if err != nil {
		return nil, fmt.Errorf("app: validate routes: %w", err)
	}

	// Share a single long-lived transport across all upstream pools so connection
	// pooling and idle limits apply globally.
	transport := proxy.NewTransport(cfg.Proxy)
	reverseProxy, err := proxy.New(cfg.Server.RequestTimeout, transport, logger)
	if err != nil {
		return nil, fmt.Errorf("app: create reverse proxy: %w", err)
	}

	initialSnap.StartCheckers()

	rt := router.New(initialSnap, reverseProxy)
	srv := server.New(cfg.Server, rt, transport, logger)

	return &App{
		cfg:         cfg,
		logger:      logger,
		router:      rt,
		server:      srv,
		transport:   transport,
		checkerOpts: checkerOpts,
	}, nil
}

// Run starts the HTTP server, waits for ctx cancellation, gracefully drains traffic,
// and stops all active health checkers before returning.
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

// Close stops all active health-check goroutines and waits for them to exit.
func (a *App) Close() {
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	if a.closed {
		return
	}
	a.closed = true
	if snap := a.router.Snapshot(); snap != nil {
		snap.StopCheckers()
	}
	if a.transport != nil {
		a.transport.CloseIdleConnections()
	}
}

// Reload reads, decodes, validates, and compiles the routes file into a new Snapshot,
// carrying over instance health state, starting new checkers, swapping atomically,
// and stopping old checkers. On any error, nothing starts or stops.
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
	newSnap, err := router.BuildSnapshotWithOptions(routesCfg, oldSnap, a.logger, a.checkerOpts...)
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
