package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type upstreamMetrics struct {
	requestsTotal *prometheus.CounterVec
	headerDur     *prometheus.HistogramVec
	retriesTotal  *prometheus.CounterVec
	budgetExhaust *prometheus.CounterVec
}

func newUpstreamMetrics(reg prometheus.Registerer) *upstreamMetrics {
	m := &upstreamMetrics{
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_upstream_requests_total",
			Help: "Total upstream attempt results per pool (code_class is 1xx..5xx, error, timeout, or canceled).",
		}, []string{"pool", "code_class"}),
		headerDur: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_upstream_header_duration_seconds",
			Help:    "Time in seconds awaiting upstream response headers for attempts that returned headers.",
			Buckets: requestDurationBuckets,
		}, []string{"pool"}),
		retriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_upstream_retries_total",
			Help: "Total upstream retry attempts initiated per pool.",
		}, []string{"pool"}),
		budgetExhaust: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_upstream_retry_budget_exhausted_total",
			Help: "Total eligible retry attempts skipped because the pool retry budget was exhausted.",
		}, []string{"pool"}),
	}
	reg.MustRegister(m.requestsTotal, m.headerDur, m.retriesTotal, m.budgetExhaust)
	return m
}

// ObserveUpstreamAttempt records a single attempt outcome (codeClass in 1xx..5xx/error/timeout/canceled)
// and records header duration when headerArrived is true.
func (r *Registry) ObserveUpstreamAttempt(pool, codeClass string, headerArrived bool, d time.Duration) {
	if r == nil || r.upstreamM == nil {
		return
	}
	r.upstreamM.requestsTotal.WithLabelValues(pool, codeClass).Inc()
	if headerArrived {
		r.upstreamM.headerDur.WithLabelValues(pool).Observe(d.Seconds())
	}
}

// IncUpstreamRetry increments gateway_upstream_retries_total for pool.
func (r *Registry) IncUpstreamRetry(pool string) {
	if r == nil || r.upstreamM == nil {
		return
	}
	r.upstreamM.retriesTotal.WithLabelValues(pool).Inc()
}

// IncRetryBudgetExhausted increments gateway_upstream_retry_budget_exhausted_total for pool.
func (r *Registry) IncRetryBudgetExhausted(pool string) {
	if r == nil || r.upstreamM == nil {
		return
	}
	r.upstreamM.budgetExhaust.WithLabelValues(pool).Inc()
}

type upstreamCollector struct {
	snapshotFn func() SnapshotView

	healthyDesc      *prometheus.Desc
	breakerStateDesc *prometheus.Desc
	breakerTripsDesc *prometheus.Desc
	breakerRejDesc   *prometheus.Desc
	breakerProbeDesc *prometheus.Desc
}

func newUpstreamCollector(snapshotFn func() SnapshotView) *upstreamCollector {
	labels := []string{"pool", "upstream"}
	return &upstreamCollector{
		snapshotFn: snapshotFn,
		healthyDesc: prometheus.NewDesc(
			"gateway_upstream_healthy",
			"Whether an upstream instance is marked healthy by active health checks (1 = healthy, 0 = unhealthy).",
			labels, nil,
		),
		breakerStateDesc: prometheus.NewDesc(
			"gateway_circuit_breaker_state",
			"Current per-instance circuit breaker state (0 = closed, 1 = open, 2 = half_open).",
			labels, nil,
		),
		breakerTripsDesc: prometheus.NewDesc(
			"gateway_circuit_breaker_trips_total",
			"Total circuit breaker trips from closed to open per upstream instance.",
			labels, nil,
		),
		breakerRejDesc: prometheus.NewDesc(
			"gateway_circuit_breaker_rejections_total",
			"Total attempts rejected by an open or saturated half-open circuit breaker per upstream instance.",
			labels, nil,
		),
		breakerProbeDesc: prometheus.NewDesc(
			"gateway_circuit_breaker_half_open_probes_total",
			"Total half-open recovery probes permitted per upstream instance.",
			labels, nil,
		),
	}
}

func (c *upstreamCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.healthyDesc
	ch <- c.breakerStateDesc
	ch <- c.breakerTripsDesc
	ch <- c.breakerRejDesc
	ch <- c.breakerProbeDesc
}

func (c *upstreamCollector) Collect(ch chan<- prometheus.Metric) {
	if c.snapshotFn == nil {
		return
	}
	snap := c.snapshotFn()
	for _, pool := range snap.Pools {
		for _, inst := range pool.Instances {
			hVal := 0.0
			if inst.Healthy {
				hVal = 1.0
			}
			ch <- prometheus.MustNewConstMetric(c.healthyDesc, prometheus.GaugeValue, hVal, pool.Name, inst.URL)
			ch <- prometheus.MustNewConstMetric(c.breakerStateDesc, prometheus.GaugeValue, float64(inst.BreakerState), pool.Name, inst.URL)
			ch <- prometheus.MustNewConstMetric(c.breakerTripsDesc, prometheus.CounterValue, float64(inst.BreakerTrips), pool.Name, inst.URL)
			ch <- prometheus.MustNewConstMetric(c.breakerRejDesc, prometheus.CounterValue, float64(inst.BreakerRejections), pool.Name, inst.URL)
			ch <- prometheus.MustNewConstMetric(c.breakerProbeDesc, prometheus.CounterValue, float64(inst.BreakerHalfOpenProbes), pool.Name, inst.URL)
		}
	}
}
