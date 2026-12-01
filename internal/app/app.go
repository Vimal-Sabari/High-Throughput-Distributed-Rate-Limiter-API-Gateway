// Package app coordinates the gateway application lifecycle.
package app

import (
	"context"
	"io"
	"log/slog"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
)

// App represents the runnable gateway application and its explicit dependencies.
type App struct {
	cfg    config.Config
	logger *slog.Logger
}

// New constructs an App with the provided configuration and structured logger.
func New(cfg config.Config, logger *slog.Logger) *App {
	if logger == nil {
		// Fall back to a no-op logger rather than using a global or panicking.
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &App{
		cfg:    cfg,
		logger: logger,
	}
}

// Run starts the application lifecycle, waits until ctx is cancelled, and logs shutdown.
func (a *App) Run(ctx context.Context) error {
	a.logger.Info(
		"starting",
		slog.String("listen_addr", a.cfg.Server.ListenAddr),
		slog.String("log_level", a.cfg.Log.Level),
	)

	<-ctx.Done()

	a.logger.Info("shutting down")
	return nil
}
