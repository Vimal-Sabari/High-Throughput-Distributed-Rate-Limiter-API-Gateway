// Package app coordinates the gateway composition root and application lifecycle.
package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/server"
)

// App represents the runnable gateway application and its explicit dependencies.
type App struct {
	cfg    config.Config
	logger *slog.Logger
	server *server.Server
}

// New wires the transport, single-upstream reverse proxy, middleware, and HTTP server.
func New(cfg config.Config, logger *slog.Logger) (*App, error) {
	if logger == nil {
		// Fall back to a no-op logger rather than using a global or panicking.
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	transport := proxy.NewTransport(cfg.Proxy)
	reverseProxy, err := proxy.New(cfg.Proxy.UpstreamURL, cfg.Server.RequestTimeout, transport, logger)
	if err != nil {
		return nil, fmt.Errorf("app: create reverse proxy: %w", err)
	}

	srv := server.New(cfg.Server, reverseProxy, transport, logger)

	return &App{
		cfg:    cfg,
		logger: logger,
		server: srv,
	}, nil
}

// Run starts the HTTP server, waits for ctx cancellation, and gracefully shuts down.
func (a *App) Run(ctx context.Context) error {
	a.logger.Info(
		"starting",
		slog.String("listen_addr", a.cfg.Server.ListenAddr),
		slog.String("upstream_url", a.cfg.Proxy.UpstreamURL.String()),
		slog.String("log_level", a.cfg.Log.Level),
	)

	if err := a.server.Run(ctx); err != nil {
		return fmt.Errorf("app: run server: %w", err)
	}

	a.logger.Info("stopped")
	return nil
}
