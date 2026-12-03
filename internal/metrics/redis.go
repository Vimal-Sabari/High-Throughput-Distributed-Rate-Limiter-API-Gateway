package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var redisOpDurationBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
}

type redisMetrics struct {
	opDuration *prometheus.HistogramVec
}

func newRedisMetrics(reg prometheus.Registerer) *redisMetrics {
	m := &redisMetrics{
		opDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_redis_operation_duration_seconds",
			Help:    "Client-observed duration of actual Redis rate-limit operations (tb, swl, lease), including pool wait.",
			Buckets: redisOpDurationBuckets,
		}, []string{"op", "outcome"}),
	}
	reg.MustRegister(m.opDuration)
	return m
}

// ObserveRedisOp records a single Redis Lua limiter or lease operation executed inside the fallback Guard.
func (r *Registry) ObserveRedisOp(op, outcome string, d time.Duration) {
	if r == nil || r.redisM == nil {
		return
	}
	r.redisM.opDuration.WithLabelValues(op, outcome).Observe(d.Seconds())
}

type redisCollector struct {
	detectorFn  func() DetectorView
	redisPoolFn func() RedisPoolView

	stateDesc       *prometheus.Desc
	transitionsDesc *prometheus.Desc
	probesDesc      *prometheus.Desc
	consecFailDesc  *prometheus.Desc
	hitsDesc        *prometheus.Desc
	missesDesc      *prometheus.Desc
	timeoutsDesc    *prometheus.Desc
	connsDesc       *prometheus.Desc
}

func newRedisCollector(detectorFn func() DetectorView, poolFn func() RedisPoolView) *redisCollector {
	return &redisCollector{
		detectorFn:  detectorFn,
		redisPoolFn: poolFn,
		stateDesc: prometheus.NewDesc(
			"gateway_redis_state",
			"Redis health detector state for this gateway process (1 = healthy, 0 = degraded).",
			nil, nil,
		),
		transitionsDesc: prometheus.NewDesc(
			"gateway_redis_state_transitions_total",
			"Total Redis detector state transitions partitioned by destination state.",
			[]string{"to"}, nil,
		),
		probesDesc: prometheus.NewDesc(
			"gateway_redis_probes_total",
			"Total recovery probes issued while Redis was degraded, partitioned by result.",
			[]string{"result"}, nil,
		),
		consecFailDesc: prometheus.NewDesc(
			"gateway_redis_consecutive_failures",
			"Current consecutive Redis failure count observed by the health detector.",
			nil, nil,
		),
		hitsDesc: prometheus.NewDesc(
			"gateway_redis_pool_hits_total",
			"Total times a free Redis connection was found in the go-redis pool.",
			nil, nil,
		),
		missesDesc: prometheus.NewDesc(
			"gateway_redis_pool_misses_total",
			"Total times no free Redis connection was available in the go-redis pool.",
			nil, nil,
		),
		timeoutsDesc: prometheus.NewDesc(
			"gateway_redis_pool_timeouts_total",
			"Total times acquiring a Redis connection timed out waiting on the pool.",
			nil, nil,
		),
		connsDesc: prometheus.NewDesc(
			"gateway_redis_pool_conns",
			"Current number of connections in the go-redis pool partitioned by state.",
			[]string{"state"}, nil,
		),
	}
}

func (c *redisCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.stateDesc
	ch <- c.transitionsDesc
	ch <- c.probesDesc
	ch <- c.consecFailDesc
	ch <- c.hitsDesc
	ch <- c.missesDesc
	ch <- c.timeoutsDesc
	ch <- c.connsDesc
}

func (c *redisCollector) Collect(ch chan<- prometheus.Metric) {
	if c.detectorFn != nil {
		dv := c.detectorFn()
		sVal := 0.0
		if dv.Healthy {
			sVal = 1.0
		}
		ch <- prometheus.MustNewConstMetric(c.stateDesc, prometheus.GaugeValue, sVal)
		ch <- prometheus.MustNewConstMetric(c.transitionsDesc, prometheus.CounterValue, float64(dv.TransitionsToDegraded), "degraded")
		ch <- prometheus.MustNewConstMetric(c.transitionsDesc, prometheus.CounterValue, float64(dv.TransitionsToHealthy), "healthy")
		ch <- prometheus.MustNewConstMetric(c.probesDesc, prometheus.CounterValue, float64(dv.ProbesSucceeded), "success")
		ch <- prometheus.MustNewConstMetric(c.probesDesc, prometheus.CounterValue, float64(dv.ProbesFailed), "failure")
		ch <- prometheus.MustNewConstMetric(c.consecFailDesc, prometheus.GaugeValue, float64(dv.ConsecutiveFailures))
	}
	if c.redisPoolFn != nil {
		pv := c.redisPoolFn()
		ch <- prometheus.MustNewConstMetric(c.hitsDesc, prometheus.CounterValue, float64(pv.Hits))
		ch <- prometheus.MustNewConstMetric(c.missesDesc, prometheus.CounterValue, float64(pv.Misses))
		ch <- prometheus.MustNewConstMetric(c.timeoutsDesc, prometheus.CounterValue, float64(pv.Timeouts))
		ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(pv.TotalConns), "total")
		ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(pv.IdleConns), "idle")
	}
}
