// Command gateway runs the distributed rate limiter and API gateway process.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := config.LoadLookup(os.LookupEnv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration:\n%v\n", err)
		return 1
	}

	logger, err := logging.New(cfg.Log, os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to initialize logger: %v\n", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	application, err := app.New(cfg, logger)
	if err != nil {
		fmt.Fprintf(os.Stderr, "startup error:\n%v\n", err)
		logger.Error("failed to initialize application", slog.String("instance", cfg.InstanceID), slog.Any("error", err))
		return 1
	}
	defer application.Close()

	stopReload := startReloadListener(ctx, application)
	defer stopReload()

	if err := application.Run(ctx); err != nil {
		logger.Error("application stopped with error", slog.String("instance", cfg.InstanceID), slog.Any("error", err))
		return 1
	}

	return 0
}
