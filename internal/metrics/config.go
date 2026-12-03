package metrics

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type configMetrics struct {
	reloadTotal    *prometheus.CounterVec
	lastSuccessSec atomic.Uint64
}

func newConfigMetrics(reg prometheus.Registerer) *configMetrics {
	m := &configMetrics{
		reloadTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_config_reload_total",
			Help: "Total dynamic route/policy reload attempts partitioned by result (success or failure).",
		}, []string{"result"}),
	}
	m.setLastSuccess(time.Now())
	reg.MustRegister(m.reloadTotal)
	return m
}

func (m *configMetrics) setLastSuccess(ts time.Time) {
	if m == nil {
		return
	}
	sec := float64(ts.UnixNano()) / 1e9
	m.lastSuccessSec.Store(math.Float64bits(sec))
}

func (m *configMetrics) getLastSuccess() float64 {
	if m == nil {
		return 0
	}
	return math.Float64frombits(m.lastSuccessSec.Load())
}

// ObserveConfigReload records a reload result ("success" or "failure") and updates
// last_success_timestamp_seconds only when ok is true.
func (r *Registry) ObserveConfigReload(ok bool, ts time.Time) {
	if r == nil || r.configM == nil {
		return
	}
	if ok {
		r.configM.reloadTotal.WithLabelValues("success").Inc()
		if ts.IsZero() {
			ts = time.Now()
		}
		r.configM.setLastSuccess(ts)
		return
	}
	r.configM.reloadTotal.WithLabelValues("failure").Inc()
}

type configCollector struct {
	snapshotFn  func() SnapshotView
	configM     *configMetrics
	routesDesc  *prometheus.Desc
	poolsDesc   *prometheus.Desc
	lastSuccSec *prometheus.Desc
}

func newConfigCollector(snapshotFn func() SnapshotView, cfgM *configMetrics) *configCollector {
	return &configCollector{
		snapshotFn: snapshotFn,
		configM:    cfgM,
		routesDesc: prometheus.NewDesc(
			"gateway_config_routes",
			"Number of active compiled routes in the current routing snapshot.",
			nil, nil,
		),
		poolsDesc: prometheus.NewDesc(
			"gateway_config_pools",
			"Number of active upstream pools in the current routing snapshot.",
			nil, nil,
		),
		lastSuccSec: prometheus.NewDesc(
			"gateway_config_last_success_timestamp_seconds",
			"Unix timestamp of the last successful configuration load or reload.",
			nil, nil,
		),
	}
}

func (c *configCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.routesDesc
	ch <- c.poolsDesc
	ch <- c.lastSuccSec
}

func (c *configCollector) Collect(ch chan<- prometheus.Metric) {
	if c.snapshotFn != nil {
		snap := c.snapshotFn()
		ch <- prometheus.MustNewConstMetric(c.routesDesc, prometheus.GaugeValue, float64(snap.RouteCount))
		ch <- prometheus.MustNewConstMetric(c.poolsDesc, prometheus.GaugeValue, float64(snap.PoolCount))
	}
	ch <- prometheus.MustNewConstMetric(c.lastSuccSec, prometheus.GaugeValue, c.configM.getLastSuccess())
}
