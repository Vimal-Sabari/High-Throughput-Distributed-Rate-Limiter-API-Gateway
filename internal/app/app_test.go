package app_test

import (
	"bytes"
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/app"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

func TestAppRunStopsOnContextCancel(t *testing.T) {
	upstreamURL, err := url.Parse("http://127.0.0.1:9000")
	if err != nil {
		t.Fatalf("url.Parse() error: %v", err)
	}

	cfg := config.Config{
		Server: config.ServerConfig{
			ListenAddr:        "127.0.0.1:0",
			ShutdownTimeout:   2 * time.Second,
			ReadHeaderTimeout: 1 * time.Second,
			ReadTimeout:       2 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       10 * time.Second,
			RequestTimeout:    2 * time.Second,
		},
		Proxy: config.ProxyConfig{
			UpstreamURL:           upstreamURL,
			DialTimeout:           1 * time.Second,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 2 * time.Second,
			IdleConnTimeout:       10 * time.Second,
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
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

	application, err := app.New(cfg, logger)
	if err != nil {
		t.Fatalf("app.New() unexpected error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- application.Run(ctx)
	}()

	time.Sleep(30 * time.Millisecond)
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
	for _, want := range []string{"starting", "127.0.0.1:0", "http://127.0.0.1:9000", "shutting down", "stopped"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs %q missing %q", logs, want)
		}
	}
}
