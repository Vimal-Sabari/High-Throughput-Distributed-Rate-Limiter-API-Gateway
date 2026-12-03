package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"strconv"
	"sync"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// Proxy forwards routed HTTP requests to a healthy, circuit-closed instance selected from
// the matched pool through RetryTransport -> BreakerTransport -> AttemptTimeoutTransport -> transport.
type Proxy struct {
	rp             *httputil.ReverseProxy
	errorHandler   func(http.ResponseWriter, *http.Request, error)
	logger         *slog.Logger
	requestTimeout time.Duration
}

// WithDefaultHeaderTimeout configures the fallback per-attempt response header timeout
// used when a matched pool does not override header_timeout.
func WithDefaultHeaderTimeout(d time.Duration) RetryOption {
	return func(rt *RetryTransport) {
		if d > 0 {
			rt.defaultHeaderTimeout = d
		}
	}
}

// New constructs a reverse proxy using Rewrite for per-request target selection from context,
// layering RetryTransport -> BreakerTransport -> AttemptTimeoutTransport over transport.
func New(requestTimeout time.Duration, transport http.RoundTripper, logger *slog.Logger, retryOpts ...RetryOption) (*Proxy, error) {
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
	attemptRT := NewAttemptTimeoutTransport(transport, 0)
	observerRT := NewAttemptObserverTransport(attemptRT, NoopUpstreamObserver{}, nil)
	breakerRT := NewBreakerTransport(observerRT)
	retryRT := NewRetryTransport(breakerRT, logger, retryOpts...)
	attemptRT.defaultHeaderTimeout = retryRT.defaultHeaderTimeout
	if retryRT.obs != nil {
		observerRT.obs = retryRT.obs
	}
	if retryRT.nowFn != nil {
		observerRT.nowFn = retryRT.nowFn
	}

	rp := &httputil.ReverseProxy{
		Transport:    retryRT,
		BufferPool:   newProxyBufferPool(),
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

	inst, pickRes := match.Pool.PickWithExclude(0)
	if inst == nil || inst.URL == nil {
		info := reqinfo.FromContext(r.Context())
		reqID := middleware.RequestIDFromContext(r.Context())
		reqLogger := logging.FromContext(r.Context(), p.logger)
		if pickRes.Status == upstream.PickCircuitOpen {
			info.SetOutcome(reqinfo.OutcomeCircuitOpen)
			retrySec := ceilSeconds(pickRes.RetryAfter)
			if retrySec < 1 {
				retrySec = 1
			}
			reqLogger.WarnContext(
				r.Context(),
				"upstream circuit breaker open",
				slog.String("pool", match.Pool.Name),
				slog.String("route_id", match.RouteID),
				slog.Int64("retry_after_seconds", retrySec),
			)
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Retry-After", strconv.FormatInt(retrySec, 10))
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(struct {
				Error     string `json:"error"`
				RequestID string `json:"request_id,omitempty"`
			}{
				Error:     "circuit_open",
				RequestID: reqID,
			})
			return
		}

		info.SetOutcome(reqinfo.OutcomeNoHealthyUpstream)
		reqLogger.WarnContext(
			r.Context(),
			"no healthy upstream instance available",
			slog.String("pool", match.Pool.Name),
			slog.String("route_id", match.RouteID),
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

	ctx := r.Context()
	if match.Pool.Retry.Enabled &&
		match.Pool.Retry.MaxAttempts > 1 &&
		match.Pool.Retry.MaxRetryBodyBytes > 0 &&
		match.Pool.Retry.Methods[r.Method] &&
		r.Body != nil && r.Body != http.NoBody &&
		r.ContentLength > 0 && r.ContentLength <= match.Pool.Retry.MaxRetryBodyBytes {
		var bodyOK bool
		var bodyBytes []byte
		r, bodyBytes, bodyOK = bufferBoundedBody(r, match.Pool.Retry.MaxRetryBodyBytes)
		if bodyOK {
			ctx = withReplayBodyInfo(ctx, replayBodyInfo{retryable: true, body: bodyBytes})
		}
	}

	permitCopy := pickRes.Permit
	ctx = upstream.WithInstance(ctx, inst)
	ctx = WithAttempt(ctx, &AttemptState{
		Instance:        inst,
		Permit:          &permitCopy,
		FailureStatuses: match.Pool.BreakerCfg.FailureStatuses,
	})
	effectiveTimeout := p.requestTimeout
	if match.Timeout > 0 {
		effectiveTimeout = match.Timeout
	}
	ctx, cancel := context.WithTimeout(ctx, effectiveTimeout)
	defer cancel()

	p.rp.ServeHTTP(w, r.WithContext(ctx))
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64((d + time.Second - 1) / time.Second)
}

const proxyCopyBufferSize = 32 * 1024

// proxyBufferPool reuses 32 KiB copy buffers for httputil.ReverseProxy so hot-path
// responses avoid per-request mallocgcLarge / mheap span lock contention.
type proxyBufferPool struct {
	pool sync.Pool
}

func newProxyBufferPool() *proxyBufferPool {
	return &proxyBufferPool{
		pool: sync.Pool{
			New: func() any {
				return make([]byte, proxyCopyBufferSize)
			},
		},
	}
}

func (p *proxyBufferPool) Get() []byte {
	b := p.pool.Get().([]byte)
	if cap(b) < proxyCopyBufferSize {
		return make([]byte, proxyCopyBufferSize)
	}
	return b[:proxyCopyBufferSize]
}

func (p *proxyBufferPool) Put(b []byte) {
	if cap(b) < proxyCopyBufferSize {
		return
	}
	p.pool.Put(b[:cap(b)])
}

func bufferBoundedBody(r *http.Request, limit int64) (*http.Request, []byte, bool) {
	orig := r.Body
	data, err := io.ReadAll(io.LimitReader(orig, limit+1))
	if err != nil {
		// Leave body wrapped so ReverseProxy handles read error naturally without retrying.
		r.Body = struct {
			io.Reader
			io.Closer
		}{
			Reader: io.MultiReader(bytes.NewReader(data), orig),
			Closer: orig,
		}
		return r, nil, false
	}
	if int64(len(data)) > limit {
		r.Body = struct {
			io.Reader
			io.Closer
		}{
			Reader: io.MultiReader(bytes.NewReader(data), orig),
			Closer: orig,
		}
		return r, nil, false
	}
	_ = orig.Close()
	r.Body = io.NopCloser(bytes.NewReader(data))
	r.ContentLength = int64(len(data))
	return r, data, true
}
