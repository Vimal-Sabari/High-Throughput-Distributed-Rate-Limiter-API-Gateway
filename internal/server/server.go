// Package server configures and manages the HTTP server lifecycle.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

// Server wraps http.Server with local /healthz handling, middleware wiring, connection limiting,
// MaxHeaderBytes enforcement, and graceful shutdown.
type Server struct {
	httpServer      *http.Server
	shutdownTimeout time.Duration
	maxConnections  int
	transport       *http.Transport
	logger          *slog.Logger
}

// New builds a configured *Server with explicit HTTP timeouts and middleware ordering:
// Recover -> RequestID -> AccessLog -> mux.
func New(cfg config.ServerConfig, proxyHandler http.Handler, transport *http.Transport, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if proxyHandler == nil {
		proxyHandler = http.NotFoundHandler()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			proxyHandler.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}
	})
	mux.Handle("/", proxyHandler)

	handler := middleware.Recover(logger)(
		middleware.RequestID()(
			middleware.AccessLog(logger)(mux),
		),
	)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}

	return &Server{
		httpServer:      httpSrv,
		shutdownTimeout: cfg.ShutdownTimeout,
		maxConnections:  cfg.MaxConnections,
		transport:       transport,
		logger:          logger,
	}
}

// Run binds the configured TCP address and serves HTTP traffic until ctx is canceled.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.httpServer.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections on ln (bounded by MaxConnections when > 0) until ctx is canceled,
// then drains in-flight requests up to ShutdownTimeout before falling back to Close and closing
// idle upstream connections.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	ln = overload.WrapListener(ln, s.maxConnections)
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- s.httpServer.Serve(ln)
	}()

	select {
	case err := <-serveErrCh:
		s.closeIdleConnections()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("http server serve: %w", err)

	case <-ctx.Done():
		s.logger.Info("shutting down", slog.Duration("shutdown_timeout", s.shutdownTimeout))

		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()

		var errs []error
		if err := s.httpServer.Shutdown(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("graceful shutdown: %w", err))
			if closeErr := s.httpServer.Close(); closeErr != nil {
				errs = append(errs, fmt.Errorf("force close: %w", closeErr))
			}
		}

		if serveErr := <-serveErrCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errs = append(errs, fmt.Errorf("http server serve: %w", serveErr))
		}

		s.closeIdleConnections()
		return errors.Join(errs...)
	}
}

func (s *Server) closeIdleConnections() {
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}
