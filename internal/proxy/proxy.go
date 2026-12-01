package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// Proxy forwards routed HTTP requests to a healthy instance selected from the matched pool.
type Proxy struct {
	rp             *httputil.ReverseProxy
	errorHandler   func(http.ResponseWriter, *http.Request, error)
	logger         *slog.Logger
	requestTimeout time.Duration
}

// New constructs a reverse proxy using Rewrite for per-request target selection from context.
func New(requestTimeout time.Duration, transport http.RoundTripper, logger *slog.Logger) (*Proxy, error) {
	if requestTimeout <= 0 {
		return nil, errors.New("proxy: request timeout must be greater than 0")
	}
	if transport == nil {
		return nil, errors.New("proxy: transport must not be nil")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	errHandler := newErrorHandler(logger)

	rp := &httputil.ReverseProxy{
		Transport:    transport,
		ErrorHandler: errHandler,
		Rewrite: func(pr *httputil.ProxyRequest) {
			inst, ok := upstream.InstanceFromContext(pr.In.Context())
			if !ok || inst.URL == nil {
				return
			}

			// Deliberate secure default: drop client-supplied forwarding headers before
			// SetXForwarded populates authoritative values so clients cannot spoof their
			// IP, protocol, or host. Trusted-proxy support comes in a later module.
			pr.Out.Header.Del("X-Forwarded-For")
			pr.Out.Header.Del("X-Forwarded-Host")
			pr.Out.Header.Del("X-Forwarded-Proto")
			pr.Out.Header.Del("Forwarded")

			// SetURL rewrites scheme/host/path and sets pr.Out.Host to the upstream host
			// (rather than preserving the client's Host header) so virtual-hosted backends
			// and TLS SNI match the selected instance.
			pr.SetURL(inst.URL)
			pr.SetXForwarded()

			if reqID := middleware.RequestIDFromContext(pr.In.Context()); reqID != "" {
				pr.Out.Header.Set(middleware.RequestIDHeader, reqID)
			}
		},
	}

	return &Proxy{
		rp:             rp,
		errorHandler:   errHandler,
		logger:         logger,
		requestTimeout: requestTimeout,
	}, nil
}

// ServeHTTP selects a healthy instance via round-robin, stores it in context for Rewrite,
// and forwards the request with the configured request timeout.
// If no instance is healthy, it responds 503 with Retry-After: 1 without falling back to unhealthy instances.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	match, ok := router.FromContext(r.Context())
	if !ok || match.Pool == nil {
		p.errorHandler(w, r, errors.New("proxy: missing matched upstream pool in request context"))
		return
	}

	inst := match.Pool.Pick()
	if inst == nil || inst.URL == nil {
		reqID := middleware.RequestIDFromContext(r.Context())
		p.logger.WarnContext(
			r.Context(),
			"no healthy upstream instance available",
			slog.String("pool", match.Pool.Name),
			slog.String("route_id", match.RouteID),
			slog.String("request_id", reqID),
		)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(struct {
			Error     string `json:"error"`
			RequestID string `json:"request_id,omitempty"`
		}{
			Error:     "no_healthy_upstream",
			RequestID: reqID,
		})
		return
	}

	ctx := upstream.WithInstance(r.Context(), inst)
	ctx, cancel := context.WithTimeout(ctx, p.requestTimeout)
	defer cancel()

	p.rp.ServeHTTP(w, r.WithContext(ctx))
}
