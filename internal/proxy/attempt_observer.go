package proxy

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

// UpstreamObserver receives per-attempt and retry events without importing Prometheus.
type UpstreamObserver interface {
	ObserveUpstreamAttempt(pool, codeClass string, headerArrived bool, d time.Duration)
	IncUpstreamRetry(pool string)
	IncRetryBudgetExhausted(pool string)
}

// NoopUpstreamObserver is the zero-overhead default when metrics are disabled.
type NoopUpstreamObserver struct{}

// ObserveUpstreamAttempt implements UpstreamObserver as a no-op.
func (NoopUpstreamObserver) ObserveUpstreamAttempt(string, string, bool, time.Duration) {}

// IncUpstreamRetry implements UpstreamObserver as a no-op.
func (NoopUpstreamObserver) IncUpstreamRetry(string) {}

// IncRetryBudgetExhausted implements UpstreamObserver as a no-op.
func (NoopUpstreamObserver) IncRetryBudgetExhausted(string) {}

// AttemptObserverTransport sits directly above AttemptTimeoutTransport inside the RoundTrip
// chain to record per-attempt reqinfo fields (Attempts, FirstAttempt, Upstream, UpstreamTime)
// and emit attempt metrics strictly from the request-handling goroutine.
type AttemptObserverTransport struct {
	base  http.RoundTripper
	obs   UpstreamObserver
	nowFn func() time.Time
}

// NewAttemptObserverTransport wraps base (AttemptTimeoutTransport) with per-attempt tracking.
func NewAttemptObserverTransport(base http.RoundTripper, obs UpstreamObserver, nowFn func() time.Time) *AttemptObserverTransport {
	if obs == nil {
		obs = NoopUpstreamObserver{}
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	return &AttemptObserverTransport{
		base:  base,
		obs:   obs,
		nowFn: nowFn,
	}
}

// RoundTrip invokes base.RoundTrip synchronously on the request goroutine, updating reqinfo
// and calling UpstreamObserver without holding locks or touching background goroutines.
func (t *AttemptObserverTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.base == nil {
		return nil, errors.New("proxy: AttemptObserverTransport has nil base RoundTripper")
	}

	start := t.nowFn()
	info := reqinfo.FromContext(req.Context())
	if info != nil {
		info.RecordAttemptStart(start)
		if att, ok := AttemptFromContext(req.Context()); ok && att.Instance != nil && att.Instance.URL != nil {
			info.SetUpstream(att.Instance.URL.String())
		}
	}

	var poolName string
	if match, ok := router.FromContext(req.Context()); ok && match.Pool != nil {
		poolName = match.Pool.Name
	}

	resp, err := t.base.RoundTrip(req)
	dur := t.nowFn().Sub(start)

	if err == nil && resp != nil {
		if info != nil {
			info.AddUpstreamTime(dur)
		}
		t.obs.ObserveUpstreamAttempt(poolName, attemptHTTPCodeClass(resp.StatusCode), true, dur)
		return resp, nil
	}

	class := "error"
	switch {
	case errors.Is(err, context.Canceled):
		class = "canceled"
	case errors.Is(err, ErrAttemptTimeout) || errors.Is(err, context.DeadlineExceeded):
		class = "timeout"
	}
	t.obs.ObserveUpstreamAttempt(poolName, class, false, dur)
	return resp, err
}

func attemptHTTPCodeClass(status int) string {
	switch {
	case status >= 100 && status <= 199:
		return "1xx"
	case status >= 200 && status <= 299:
		return "2xx"
	case status >= 300 && status <= 399:
		return "3xx"
	case status >= 400 && status <= 499:
		return "4xx"
	case status >= 500 && status <= 599:
		return "5xx"
	default:
		return "other"
	}
}
