package app_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func TestAppRunStopsOnContextCancel(t *testing.T) {
	cfg := config.Config{
		Server: config.ServerConfig{
			ListenAddr:      ":8080",
			ShutdownTimeout: 15 * time.Second,
		},
		Log: config.LogConfig{
			Level:  "info",
			Format: "json",
		},
	}

	var buf bytes.Buffer
	logger, err := logging.New(cfg.Log, &buf)
	if err != nil {
		t.Fatalf("logging.New() unexpected error: %v", err)
	}

	application := app.New(cfg, logger)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- application.Run(ctx)
	}()

	// Give Run a moment to emit the startup log before cancelling.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case runErr := <-errCh:
		if runErr != nil {
			t.Fatalf("Run() returned unexpected error: %v", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not exit promptly after context cancellation")
	}

	logs := buf.String()
	for _, want := range []string{"starting", ":8080", "info", "shutting down"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs %q missing %q", logs, want)
		}
	}
}
