package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
)

// Proxy forwards inbound HTTP requests to a single configured upstream URL.
type Proxy struct {
	rp             *httputil.ReverseProxy
	requestTimeout time.Duration
}

// New constructs a single-upstream reverse proxy using Rewrite and the shared transport.
func New(target *url.URL, requestTimeout time.Duration, transport http.RoundTripper, logger *slog.Logger) (*Proxy, error) {
	if target == nil {
		return nil, errors.New("proxy: target URL must not be nil")
	}
	if requestTimeout <= 0 {
		return nil, errors.New("proxy: request timeout must be greater than 0")
	}
	if transport == nil {
		return nil, errors.New("proxy: transport must not be nil")
	}

	// Copy target URL so callers cannot mutate internal proxy state after construction.
	targetCopy := *target

	rp := &httputil.ReverseProxy{
		Transport:    transport,
		ErrorHandler: newErrorHandler(logger),
		Rewrite: func(pr *httputil.ProxyRequest) {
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
			pr.SetURL(&targetCopy)
			pr.SetXForwarded()

			if reqID := middleware.RequestIDFromContext(pr.In.Context()); reqID != "" {
				pr.Out.Header.Set(middleware.RequestIDHeader, reqID)
			}
		},
	}

	return &Proxy{
		rp:             rp,
		requestTimeout: requestTimeout,
	}, nil
}

// ServeHTTP enforces the per-request deadline and delegates forwarding to ReverseProxy.
// If the deadline expires after response headers have already been flushed to the client,
// ReverseProxy cannot emit a 504 status and instead truncates the response body.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), p.requestTimeout)
	defer cancel()

	p.rp.ServeHTTP(w, r.WithContext(ctx))
}
