package server_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/proxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/server"
)

func buildCatchAllHandler(t *testing.T, backendURL string, reqTimeout time.Duration, logBuf *bytes.Buffer) (http.Handler, *http.Transport) {
	t.Helper()
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, logBuf)
	tr := proxy.NewTransport(config.ProxyConfig{
		DialTimeout:           1 * time.Second,
		TLSHandshakeTimeout:   2 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
		IdleConnTimeout:       10 * time.Second,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   16,
	})
	p, err := proxy.New(reqTimeout, tr, logger)
	if err != nil {
		t.Fatalf("proxy.New error: %v", err)
	}
	snap, err := router.BuildSnapshot(config.RoutesConfig{
		Pools: []config.PoolConfig{
			{Name: "default", Instances: []config.InstanceConfig{{URL: backendURL}}},
		},
		Routes: []config.RouteConfig{
			{ID: "catchall", PathPrefix: "/", Pool: "default"},
		},
	})
	if err != nil {
		t.Fatalf("BuildSnapshot error: %v", err)
	}
	return router.New(snap, p), tr
}

func TestServerHealthzNotShadowedAndProxy(t *testing.T) {
	var upstreamHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("from-backend:" + r.Method + ":" + r.URL.Path))
	}))
	defer backend.Close()

	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)
	next, tr := buildCatchAllHandler(t, backend.URL, 2*time.Second, &logBuf)

	srv := server.New(config.ServerConfig{
		ListenAddr:        "127.0.0.1:0",
		ShutdownTimeout:   2 * time.Second,
		ReadHeaderTimeout: 1 * time.Second,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       10 * time.Second,
		RequestTimeout:    2 * time.Second,
	}, next, tr, logger)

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
	resp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		cancel()
		t.Fatalf("GET /healthz error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK || string(body) != `{"status":"ok"}` {
		t.Fatalf("GET /healthz = %d %q, want 200 {\"status\":\"ok\"}", resp.StatusCode, body)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("GET /healthz was shadowed and hit upstream %d times, want 0", upstreamHits.Load())
	}

	resp2, err := http.Get(baseURL + "/echo")
	if err != nil {
		cancel()
		t.Fatalf("GET /echo error: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if string(body2) != "from-backend:GET:/echo" {
		t.Fatalf("GET /echo = %q, want from-backend:GET:/echo", body2)
	}

	cancel()
	if err := <-serveDone; err != nil {
		t.Fatalf("Serve returned error: %v", err)
	}
}

func TestServerGracefulShutdownInFlightAndTimeout(t *testing.T) {
	t.Run("in-flight slow request completes during graceful shutdown", func(t *testing.T) {
		inHandler := make(chan struct{})
		releaseHandler := make(chan struct{})

		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(inHandler)
			<-releaseHandler
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("finished-gracefully"))
		}))
		defer backend.Close()

		var logBuf bytes.Buffer
		logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)
		next, tr := buildCatchAllHandler(t, backend.URL, 2*time.Second, &logBuf)

		srv := server.New(config.ServerConfig{
			ListenAddr:        "127.0.0.1:0",
			ShutdownTimeout:   2 * time.Second,
			ReadHeaderTimeout: 1 * time.Second,
			ReadTimeout:       2 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       10 * time.Second,
			RequestTimeout:    2 * time.Second,
		}, next, tr, logger)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- srv.Serve(ctx, ln)
		}()

		respCh := make(chan string, 1)
		reqErrCh := make(chan error, 1)
		go func() {
			resp, err := http.Get("http://" + ln.Addr().String() + "/slow")
			if err != nil {
				reqErrCh <- err
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			respCh <- string(b)
		}()

		<-inHandler
		cancel()

		// Keep backend blocked briefly after shutdown starts to prove Shutdown waits.
		time.Sleep(100 * time.Millisecond)
		close(releaseHandler)

		select {
		case err := <-reqErrCh:
			t.Fatalf("in-flight request failed during graceful shutdown: %v", err)
		case body := <-respCh:
			if body != "finished-gracefully" {
				t.Fatalf("body = %q, want finished-gracefully", body)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for in-flight response")
		}

		if err := <-serveDone; err != nil {
			t.Fatalf("Serve returned error: %v", err)
		}
	})

	t.Run("shutdown falls back to Close when ShutdownTimeout expires", func(t *testing.T) {
		inHandler := make(chan struct{})
		releaseBackend := make(chan struct{})
		defer close(releaseBackend)

		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(inHandler)
			select {
			case <-releaseBackend:
			case <-r.Context().Done():
			}
		}))
		defer backend.Close()

		var logBuf bytes.Buffer
		logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)
		next, tr := buildCatchAllHandler(t, backend.URL, 5*time.Second, &logBuf)

		shutdownTimeout := 100 * time.Millisecond
		srv := server.New(config.ServerConfig{
			ListenAddr:        "127.0.0.1:0",
			ShutdownTimeout:   shutdownTimeout,
			ReadHeaderTimeout: 1 * time.Second,
			ReadTimeout:       2 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       10 * time.Second,
			RequestTimeout:    5 * time.Second,
		}, next, tr, logger)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Listen error: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- srv.Serve(ctx, ln)
		}()

		clientDone := make(chan struct{})
		go func() {
			defer close(clientDone)
			resp, err := http.Get("http://" + ln.Addr().String() + "/hung")
			if resp != nil {
				_ = resp.Body.Close()
			}
			_ = err
		}()

		<-inHandler
		startShutdown := time.Now()
		cancel()

		select {
		case err := <-serveDone:
			elapsed := time.Since(startShutdown)
			if err == nil {
				t.Fatal("expected deadline error when ShutdownTimeout expired during active request")
			}
			if elapsed > 1*time.Second {
				t.Fatalf("shutdown took %v, exceeded bounded ShutdownTimeout (%v) by too much", elapsed, shutdownTimeout)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Serve did not terminate after ShutdownTimeout")
		}
		<-clientDone
	})
}

func TestServerAddressInUseReturnsError(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen error: %v", err)
	}
	defer occupied.Close()

	var logBuf bytes.Buffer
	logger, _ := logging.New(config.LogConfig{Level: "info", Format: "json"}, &logBuf)

	srv := server.New(config.ServerConfig{
		ListenAddr:        occupied.Addr().String(),
		ShutdownTimeout:   1 * time.Second,
		ReadHeaderTimeout: 1 * time.Second,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       5 * time.Second,
		RequestTimeout:    2 * time.Second,
	}, nil, nil, logger)

	if err := srv.Run(context.Background()); err == nil {
		t.Fatal("Run() expected error for address in use, got nil")
	}
}
