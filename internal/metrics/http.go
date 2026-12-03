package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// requestDurationBuckets are initial histogram boundaries in seconds; revisit after Module 17 load testing.
var requestDurationBuckets = []float64{
	0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
}

// preUpstreamDurationBuckets are log-spaced sub-millisecond to 100ms boundaries covering routing,
// rate limiting (including Redis RTT), queuing, and balancing overhead.
var preUpstreamDurationBuckets = []float64{
	0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
}

type httpMetrics struct {
	requestsTotal            *prometheus.CounterVec
	requestDuration          *prometheus.HistogramVec
	inFlight                 prometheus.Gauge
	outcomesTotal            *prometheus.CounterVec
	preUpstreamDuration      *prometheus.HistogramVec
	panicsTotal              prometheus.Counter
	accessLogSuppressedTotal *prometheus.CounterVec
}

func newHTTPMetrics(reg prometheus.Registerer) *httpMetrics {
	m := &httpMetrics{
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_http_requests_total",
			Help: "Total HTTP requests processed by the gateway excluding /healthz.",
		}, []string{"route", "method", "code_class"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_http_request_duration_seconds",
			Help:    "End-to-end gateway HTTP request latency in seconds (excluding /healthz).",
			Buckets: requestDurationBuckets,
		}, []string{"route", "code_class"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gateway_http_in_flight_requests",
			Help: "Current number of active non-/healthz HTTP requests executing in the gateway pipeline.",
		}),
		outcomesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_request_outcomes_total",
			Help: "Total HTTP requests grouped by resolved terminal gateway outcome.",
		}, []string{"route", "outcome"}),
		preUpstreamDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_pre_upstream_duration_seconds",
			Help:    "Time in seconds from request entry to start of the first upstream attempt (excludes response streaming).",
			Buckets: preUpstreamDurationBuckets,
		}, []string{"route"}),
		panicsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_panics_total",
			Help: "Total downstream handler panics recovered by Recover middleware (excluding http.ErrAbortHandler).",
		}),
		accessLogSuppressedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_access_log_suppressed_total",
			Help: "Total error access-log records suppressed by per-outcome GATEWAY_ACCESS_LOG_MAX_PER_SECOND rate caps.",
		}, []string{"outcome"}),
	}
	reg.MustRegister(
		m.requestsTotal,
		m.requestDuration,
		m.inFlight,
		m.outcomesTotal,
		m.preUpstreamDuration,
		m.panicsTotal,
		m.accessLogSuppressedTotal,
	)
	return m
}

// IncInFlight increments the active HTTP request gauge.
func (r *Registry) IncInFlight() {
	if r == nil || r.httpM == nil {
		return
	}
	r.httpM.inFlight.Inc()
}

// DecInFlight decrements the active HTTP request gauge.
func (r *Registry) DecInFlight() {
	if r == nil || r.httpM == nil {
		return
	}
	r.httpM.inFlight.Dec()
}

// IncPanic increments gateway_panics_total when Recover catches an unexpected panic.
func (r *Registry) IncPanic() {
	if r == nil || r.httpM == nil {
		return
	}
	r.httpM.panicsTotal.Inc()
}

// IncAccessLogSuppressed increments gateway_access_log_suppressed_total for outcome when
// an error access log line is dropped by the per-outcome volume cap.
func (r *Registry) IncAccessLogSuppressed(outcome reqinfo.Outcome) {
	if r == nil || r.httpM == nil {
		return
	}
	if outcome == "" {
		outcome = reqinfo.OutcomeUnknown
	}
	r.httpM.accessLogSuppressedTotal.WithLabelValues(string(outcome)).Inc()
}

// ObserveHTTPRequest records normalized route, method, status class, duration, terminal outcome,
// and (when the request reached an upstream) pre-upstream overhead latency.
func (r *Registry) ObserveHTTPRequest(route, method string, status int, totalDur time.Duration, outcome reqinfo.Outcome, reachedUpstream bool, preUpstreamDur time.Duration) {
	if r == nil || r.httpM == nil {
		return
	}
	routeLabel := NormalizeRoute(route)
	methodLabel := NormalizeMethod(method)
	classLabel := NormalizeCodeClass(status)

	r.httpM.requestsTotal.WithLabelValues(routeLabel, methodLabel, classLabel).Inc()
	r.httpM.requestDuration.WithLabelValues(routeLabel, classLabel).Observe(totalDur.Seconds())
	r.httpM.outcomesTotal.WithLabelValues(routeLabel, string(outcome)).Inc()
	if reachedUpstream && preUpstreamDur >= 0 {
		r.httpM.preUpstreamDuration.WithLabelValues(routeLabel).Observe(preUpstreamDur.Seconds())
	}
}

// NormalizeRoute guarantees unmatched or unset routes collapse onto the fixed label "unmatched".
func NormalizeRoute(route string) string {
	if route == "" {
		return "unmatched"
	}
	return route
}

// NormalizeMethod restricts the method label to a bounded HTTP verb allowlist plus "OTHER".
func NormalizeMethod(method string) string {
	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

// NormalizeCodeClass collapses HTTP status codes into bounded class buckets ("1xx".."5xx", "none", "other").
func NormalizeCodeClass(status int) string {
	switch {
	case status == 0:
		return "none"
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
