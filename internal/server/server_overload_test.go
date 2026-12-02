package server_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/server"
)

func TestServerMaxHeaderBytes431AndConnLimitGracefulShutdown(t *testing.T) {
	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "error", Format: "json"}, &logBuf)

	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	srv := server.New(config.ServerConfig{
		ListenAddr:        "127.0.0.1:0",
		ShutdownTimeout:   2 * time.Second,
		ReadHeaderTimeout: 1 * time.Second,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       10 * time.Second,
		RequestTimeout:    2 * time.Second,
		MaxConnections:    4,
		MaxHeaderBytes:    256,
	}, h, nil, logger)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ctx, ln)
	}()

	baseURL := "http://" + ln.Addr().String()

	// Normal small header succeeds.
	respOK, err := http.Get(baseURL + "/ok")
	if err != nil {
		cancel()
		t.Fatalf("GET /ok error: %v", err)
	}
	respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("GET /ok status = %d, want 200", respOK.StatusCode)
	}

	// Oversized header (> MaxHeaderBytes + net/http 4096-byte allowance) triggers 431.
	reqBig, _ := http.NewRequest(http.MethodGet, baseURL+"/ok", nil)
	reqBig.Header.Set("X-Huge-Header", strings.Repeat("h", 5*1024))
	respBig, err := (&http.Client{Timeout: 2 * time.Second}).Do(reqBig)
	if err != nil {
		cancel()
		t.Fatalf("oversized header request error: %v", err)
	}
	_, _ = io.ReadAll(respBig.Body)
	respBig.Body.Close()
	if respBig.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		cancel()
		t.Fatalf("oversized header status = %d, want 431", respBig.StatusCode)
	}

	// Graceful shutdown completes promptly even with connection wrapper in place.
	start := time.Now()
	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve returned error on shutdown: %v", err)
		}
		if time.Since(start) > 1500*time.Millisecond {
			t.Fatalf("shutdown took too long: %v", time.Since(start))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not shut down within deadline with ConnLimiter active")
	}
}
