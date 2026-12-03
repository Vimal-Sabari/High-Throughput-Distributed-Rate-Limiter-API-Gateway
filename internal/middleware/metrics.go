package middleware

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// HTTPObserver observes gateway HTTP request lifecycle events without coupling middleware
// to any specific telemetry backend.
type HTTPObserver interface {
	IncInFlight()
	DecInFlight()
	ObserveHTTPRequest(route, method string, status int, totalDur time.Duration, outcome reqinfo.Outcome, reachedUpstream bool, preUpstreamDur time.Duration)
}

// NoopHTTPObserver is the default zero-overhead observer used when metrics are disabled.
type NoopHTTPObserver struct{}

// IncInFlight implements HTTPObserver as a no-op.
func (NoopHTTPObserver) IncInFlight() {}

// DecInFlight implements HTTPObserver as a no-op.
func (NoopHTTPObserver) DecInFlight() {}

// ObserveHTTPRequest implements HTTPObserver as a no-op.
func (NoopHTTPObserver) ObserveHTTPRequest(string, string, int, time.Duration, reqinfo.Outcome, bool, time.Duration) {
}

// Metrics instruments non-/healthz HTTP requests with in-flight, request total, duration,
// pre-upstream overhead, and outcome metrics. Passing nil or NoopHTTPObserver returns next untouched.
func Metrics(obs HTTPObserver) func(http.Handler) http.Handler {
	return MetricsWithClock(obs, time.Now)
}

// MetricsWithClock behaves like Metrics using an injectable clock function for deterministic tests.
func MetricsWithClock(obs HTTPObserver, nowFn func() time.Time) func(http.Handler) http.Handler {
	if obs == nil {
		obs = NoopHTTPObserver{}
	}
	if _, noop := obs.(NoopHTTPObserver); noop {
		return func(next http.Handler) http.Handler { return next }
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			obs.IncInFlight()

			info := reqinfo.FromContext(r.Context())
			if info == nil {
				info = &reqinfo.Info{Start: nowFn()}
				r = r.WithContext(reqinfo.NewContext(r.Context(), info))
			} else if info.Start.IsZero() {
				info.Start = nowFn()
			}

			sr, hasSR := w.(statusReader)
			if !hasSR {
				// Fallback only when Metrics is invoked in isolation without AccessLog.
				rec := &responseRecorder{w: w}
				w = rec
				sr = rec
			}

			completed := false
			defer func() {
				obs.DecInFlight()

				end := nowFn()
				status := sr.Status()
				if !completed {
					if !sr.WroteHeader() {
						if errors.Is(r.Context().Err(), context.Canceled) {
							info.SetOutcome(reqinfo.OutcomeClientCanceled)
						} else {
							status = http.StatusInternalServerError
							info.SetOutcome(reqinfo.OutcomePanic)
						}
					} else if info.Outcome == "" && info.Attempts == 0 {
						info.SetOutcome(reqinfo.OutcomePanic)
					}
				} else if !sr.WroteHeader() {
					if r.Context().Err() == nil {
						status = http.StatusOK
					} else {
						status = 0
					}
				}

				info.SetResult(status, sr.Bytes())
				reachedUpstream := info.Attempts > 0 && !info.FirstAttempt.IsZero()
				var preUpstreamDur time.Duration
				if reachedUpstream {
					if d := info.FirstAttempt.Sub(info.Start); d >= 0 {
						preUpstreamDur = d
					}
				}
				obs.ObserveHTTPRequest(
					info.Route,
					r.Method,
					status,
					end.Sub(info.Start),
					info.ResolvedOutcome(),
					reachedUpstream,
					preUpstreamDur,
				)
			}()

			next.ServeHTTP(w, r)
			completed = true
		})
	}
}
