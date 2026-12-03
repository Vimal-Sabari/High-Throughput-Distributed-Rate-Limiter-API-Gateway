// Package admin serves gateway-internal Prometheus metrics (/metrics) and liveness (/healthz)
// on an isolated administrative HTTP listener separate from the public proxy pipeline.
//
// SECURITY NOTICE: The admin listener has NO authentication, connection limiter, or rate limiting.
// Bind it strictly to loopback (default 127.0.0.1:9102) or an isolated internal management network.
package admin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	// DefaultReadHeaderTimeout bounds how long /metrics clients may take sending request headers.
	DefaultReadHeaderTimeout = 5 * time.Second
	// DefaultReadTimeout bounds full request reads on the admin server.
	DefaultReadTimeout = 10 * time.Second
	// DefaultWriteTimeout bounds response writes on the admin server (Module 16 may raise this for pprof).
	DefaultWriteTimeout = 15 * time.Second
	// DefaultIdleTimeout bounds keep-alive idle connections between scrapes.
	DefaultIdleTimeout = 60 * time.Second
	// DefaultMetricsTimeout caps single /metrics gather/encode time safely below DefaultWriteTimeout.
	DefaultMetricsTimeout = 10 * time.Second
	// DefaultMaxRequestsInFlight caps concurrent /metrics scrapes to prevent scrape amplification.
	DefaultMaxRequestsInFlight = 8
)

// Config configures the isolated admin listener.
type Config struct {
	Addr            string
	ShutdownTimeout time.Duration
}

// Server wraps a standalone http.Server serving /metrics and /healthz on its own mux and port.
type Server struct {
	httpServer      *http.Server
	shutdownTimeout time.Duration
	logger          *slog.Logger
}

type slogPromLogger struct {
	logger *slog.Logger
}

func (l slogPromLogger) Println(v ...any) {
	if l.logger == nil {
		return
	}
	parts := make([]string, 0, len(v))
	for _, item := range v {
		s := strings.ReplaceAll(fmt.Sprint(item), "\n", "; ")
		parts = append(parts, s)
	}
	l.logger.Error("prometheus scrape handler error", slog.String("detail", strings.Join(parts, " ")))
}

// New constructs an isolated admin *Server backed by gatherer (typically a *prometheus.Registry).
func New(cfg Config, gatherer prometheus.Gatherer, logger *slog.Logger) (*Server, error) {
	if cfg.Addr == "" {
		return nil, errors.New("admin: Addr must not be empty")
	}
	if gatherer == nil {
		return nil, errors.New("admin: Gatherer must not be nil")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
	}

	opts := promhttp.HandlerOpts{
		ErrorLog:            slogPromLogger{logger: logger},
		ErrorHandling:       promhttp.ContinueOnError,
		MaxRequestsInFlight: DefaultMaxRequestsInFlight,
		Timeout:             DefaultMetricsTimeout,
	}
	if reg, ok := gatherer.(prometheus.Registerer); ok {
		opts.Registry = reg
	}
	metricsHandler := promhttp.HandlerFor(gatherer, opts)

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metricsHandler.ServeHTTP(w, r)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}
	})

	httpSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		ReadTimeout:       DefaultReadTimeout,
		WriteTimeout:      DefaultWriteTimeout,
		IdleTimeout:       DefaultIdleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}

	return &Server{
		httpServer:      httpSrv,
		shutdownTimeout: cfg.ShutdownTimeout,
		logger:          logger,
	}, nil
}

// Listen binds the configured TCP address before serving so startup callers fail synchronously
// on address-in-use conflicts.
func (s *Server) Listen() (net.Listener, error) {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return nil, fmt.Errorf("admin listen %s: %w", s.httpServer.Addr, err)
	}
	return ln, nil
}

// Serve accepts admin connections on ln until Close or Shutdown is invoked.
func (s *Server) Serve(ln net.Listener) error {
	err := s.httpServer.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully drains in-flight scrapes up to ShutdownTimeout, falling back to Close on expiry.
func (s *Server) Shutdown(ctx context.Context) error {
	shutCtx, cancel := context.WithTimeout(ctx, s.shutdownTimeout)
	defer cancel()

	if err := s.httpServer.Shutdown(shutCtx); err != nil {
		if closeErr := s.httpServer.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}
	return nil
}

// Close forces the admin HTTP server closed immediately.
func (s *Server) Close() error {
	return s.httpServer.Close()
}
