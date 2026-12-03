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
	"sync/atomic"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

type connCounterBox struct {
	c overload.ConnCounter
}

// Server wraps http.Server with local /healthz handling, middleware wiring, connection limiting,
// MaxHeaderBytes enforcement, and graceful shutdown.
type Server struct {
	httpServer      *http.Server
	shutdownTimeout time.Duration
	maxConnections  int
	transport       *http.Transport
	logger          *slog.Logger
	connCounter     atomic.Pointer[connCounterBox]
}

// Options configures optional hooks and access-log behavior for NewWithOptions.
type Options struct {
	OnPanic           func()
	AccessLog         config.LogConfig
	AccessLogObserver middleware.AccessLogObserver
}

// New builds a configured *Server with explicit HTTP timeouts and middleware ordering:
// Recover -> RequestID -> AccessLog -> mux.
func New(cfg config.ServerConfig, proxyHandler http.Handler, transport *http.Transport, logger *slog.Logger) *Server {
	return NewWithOptions(cfg, proxyHandler, transport, logger, Options{})
}

// NewWithHooks works like New and invokes onPanic when Recover catches a non-abort panic.
func NewWithHooks(cfg config.ServerConfig, proxyHandler http.Handler, transport *http.Transport, logger *slog.Logger, onPanic func()) *Server {
	return NewWithOptions(cfg, proxyHandler, transport, logger, Options{OnPanic: onPanic})
}

// NewWithOptions builds a configured *Server using opts for panic hooks and access-log volume control.
func NewWithOptions(cfg config.ServerConfig, proxyHandler http.Handler, transport *http.Transport, logger *slog.Logger, opts Options) *Server {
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

	handler := middleware.RecoverWithHook(logger, opts.OnPanic)(
		middleware.RequestIDWithLogger(logger)(
			middleware.AccessLogWithOptions(logger, middleware.AccessLogOptions{
				Config:   opts.AccessLog,
				Observer: opts.AccessLogObserver,
			})(mux),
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

// Handler returns the server's HTTP handler (useful for verifying it is isolated from http.DefaultServeMux).
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// ActiveConnections returns the active accepted connection count tracked by the connection limiter,
// or 0 when connection limiting is disabled or not yet serving.
func (s *Server) ActiveConnections() int64 {
	box := s.connCounter.Load()
	if box == nil || box.c == nil {
		return 0
	}
	return box.c.Active()
}

// MaxConnections returns the configured GATEWAY_MAX_CONNECTIONS cap (0 = unlimited).
func (s *Server) MaxConnections() int {
	return s.maxConnections
}

// Listen binds the configured TCP address and returns the listener so callers can verify
// port binding before starting ancillary services.
func (s *Server) Listen() (net.Listener, error) {
	ln, err := net.Listen("tcp", s.httpServer.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", s.httpServer.Addr, err)
	}
	return ln, nil
}

// Run binds the configured TCP address and serves HTTP traffic until ctx is canceled.
func (s *Server) Run(ctx context.Context) error {
	ln, err := s.Listen()
	if err != nil {
		return err
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections on ln (bounded by MaxConnections when > 0) until ctx is canceled,
// then drains in-flight requests up to ShutdownTimeout before falling back to Close and closing
// idle upstream connections.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	ln = overload.WrapListener(ln, s.maxConnections)
	if cc, ok := ln.(overload.ConnCounter); ok {
		s.connCounter.Store(&connCounterBox{c: cc})
	} else {
		s.connCounter.Store(&connCounterBox{})
	}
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
