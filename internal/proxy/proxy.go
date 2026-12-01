package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

// Proxy forwards routed HTTP requests to the first instance of the matched upstream pool.
type Proxy struct {
	rp             *httputil.ReverseProxy
	errorHandler   func(http.ResponseWriter, *http.Request, error)
	requestTimeout time.Duration
}

// New constructs a reverse proxy using Rewrite for per-request target selection from router context.
func New(requestTimeout time.Duration, transport http.RoundTripper, logger *slog.Logger) (*Proxy, error) {
	if requestTimeout <= 0 {
		return nil, errors.New("proxy: request timeout must be greater than 0")
	}
	if transport == nil {
		return nil, errors.New("proxy: transport must not be nil")
	}

	errHandler := newErrorHandler(logger)

	rp := &httputil.ReverseProxy{
		Transport:    transport,
		ErrorHandler: errHandler,
		Rewrite: func(pr *httputil.ProxyRequest) {
			match, ok := router.FromContext(pr.In.Context())
			if !ok || match.Pool == nil {
				return
			}
			target := match.Pool.First()
			if target == nil {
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
			// and TLS SNI match the target.
			pr.SetURL(target)
			pr.SetXForwarded()

			if reqID := middleware.RequestIDFromContext(pr.In.Context()); reqID != "" {
				pr.Out.Header.Set(middleware.RequestIDHeader, reqID)
			}
		},
	}

	return &Proxy{
		rp:             rp,
		errorHandler:   errHandler,
		requestTimeout: requestTimeout,
	}, nil
}

// ServeHTTP enforces the per-request deadline and forwards the request to the matched pool's target.
// If the deadline expires after response headers have already been flushed to the client,
// ReverseProxy cannot emit a 504 status and instead truncates the response body.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	match, ok := router.FromContext(r.Context())
	if !ok || match.Pool == nil || match.Pool.First() == nil {
		p.errorHandler(w, r, errors.New("proxy: missing matched upstream target in request context"))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), p.requestTimeout)
	defer cancel()

	p.rp.ServeHTTP(w, r.WithContext(ctx))
}
