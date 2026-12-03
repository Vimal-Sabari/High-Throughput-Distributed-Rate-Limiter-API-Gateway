package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type rateLimitMetrics struct {
	decisionsTotal   *prometheus.CounterVec
	decisionDuration *prometheus.HistogramVec
}

func newRateLimitMetrics(reg prometheus.Registerer) *rateLimitMetrics {
	m := &rateLimitMetrics{
		decisionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_ratelimit_decisions_total",
			Help: "Total rate-limit evaluations partitioned by policy ID, decision result, and provenance source.",
		}, []string{"policy", "result", "source"}),
		decisionDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_ratelimit_decision_duration_seconds",
			Help:    "Time in seconds spent evaluating rate-limit policy decisions by source.",
			Buckets: preUpstreamDurationBuckets,
		}, []string{"source"}),
	}
	reg.MustRegister(m.decisionsTotal, m.decisionDuration)
	return m
}

// ObserveRateLimit records one rate-limit check outcome (routes without a policy do not invoke this).
func (r *Registry) ObserveRateLimit(policyID, result, source string, d time.Duration) {
	if r == nil || r.rateLimitM == nil {
		return
	}
	if policyID == "" {
		policyID = "none"
	}
	if source == "" {
		source = "none"
	}
	r.rateLimitM.decisionsTotal.WithLabelValues(policyID, result, source).Inc()
	r.rateLimitM.decisionDuration.WithLabelValues(source).Observe(d.Seconds())
}
