package metrics

import "github.com/prometheus/client_golang/prometheus"

type overloadCollector struct {
	globalFn   func() OverloadView
	snapshotFn func() SnapshotView
	connsFn    func() (active int64, limit int)

	globalInFlightDesc      *prometheus.Desc
	globalQueuedDesc        *prometheus.Desc
	globalShedDesc          *prometheus.Desc
	globalQueueTimeoutsDesc *prometheus.Desc
	globalCanceledDesc      *prometheus.Desc
	globalLimitDesc         *prometheus.Desc

	poolInFlightDesc      *prometheus.Desc
	poolQueuedDesc        *prometheus.Desc
	poolShedDesc          *prometheus.Desc
	poolQueueTimeoutsDesc *prometheus.Desc
	poolCanceledDesc      *prometheus.Desc
	poolLimitDesc         *prometheus.Desc

	connsActiveDesc *prometheus.Desc
	connsLimitDesc  *prometheus.Desc
}

func newOverloadCollector(
	globalFn func() OverloadView,
	snapshotFn func() SnapshotView,
	connsFn func() (int64, int),
) *overloadCollector {
	poolLabels := []string{"pool"}
	return &overloadCollector{
		globalFn:   globalFn,
		snapshotFn: snapshotFn,
		connsFn:    connsFn,
		globalInFlightDesc: prometheus.NewDesc(
			"gateway_overload_in_flight",
			"Current requests holding a global concurrency slot.",
			nil, nil,
		),
		globalQueuedDesc: prometheus.NewDesc(
			"gateway_overload_queued",
			"Current requests waiting in the global overload queue.",
			nil, nil,
		),
		globalShedDesc: prometheus.NewDesc(
			"gateway_overload_shed_total",
			"Total requests immediately shed at the global concurrency limiter.",
			nil, nil,
		),
		globalQueueTimeoutsDesc: prometheus.NewDesc(
			"gateway_overload_queue_timeouts_total",
			"Total requests timed out waiting in the global overload queue.",
			nil, nil,
		),
		globalCanceledDesc: prometheus.NewDesc(
			"gateway_overload_canceled_in_queue_total",
			"Total requests canceled by clients while waiting in the global overload queue.",
			nil, nil,
		),
		globalLimitDesc: prometheus.NewDesc(
			"gateway_overload_in_flight_limit",
			"Configured global max in-flight concurrency limit (0 = unlimited).",
			nil, nil,
		),
		poolInFlightDesc: prometheus.NewDesc(
			"gateway_pool_overload_in_flight",
			"Current requests holding a per-pool bulkhead slot.",
			poolLabels, nil,
		),
		poolQueuedDesc: prometheus.NewDesc(
			"gateway_pool_overload_queued",
			"Current requests waiting in a per-pool bulkhead queue.",
			poolLabels, nil,
		),
		poolShedDesc: prometheus.NewDesc(
			"gateway_pool_overload_shed_total",
			"Total requests immediately shed by a per-pool bulkhead.",
			poolLabels, nil,
		),
		poolQueueTimeoutsDesc: prometheus.NewDesc(
			"gateway_pool_overload_queue_timeouts_total",
			"Total requests timed out waiting in a per-pool bulkhead queue.",
			poolLabels, nil,
		),
		poolCanceledDesc: prometheus.NewDesc(
			"gateway_pool_overload_canceled_in_queue_total",
			"Total requests canceled by clients while waiting in a per-pool bulkhead queue.",
			poolLabels, nil,
		),
		poolLimitDesc: prometheus.NewDesc(
			"gateway_pool_overload_in_flight_limit",
			"Configured per-pool bulkhead concurrency limit (0 = unlimited).",
			poolLabels, nil,
		),
		connsActiveDesc: prometheus.NewDesc(
			"gateway_connections_active",
			"Current active accepted TCP client connections when MAX_CONNECTIONS > 0.",
			nil, nil,
		),
		connsLimitDesc: prometheus.NewDesc(
			"gateway_connections_limit",
			"Configured GATEWAY_MAX_CONNECTIONS cap (0 = unlimited).",
			nil, nil,
		),
	}
}

func (c *overloadCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.globalInFlightDesc
	ch <- c.globalQueuedDesc
	ch <- c.globalShedDesc
	ch <- c.globalQueueTimeoutsDesc
	ch <- c.globalCanceledDesc
	ch <- c.globalLimitDesc
	ch <- c.poolInFlightDesc
	ch <- c.poolQueuedDesc
	ch <- c.poolShedDesc
	ch <- c.poolQueueTimeoutsDesc
	ch <- c.poolCanceledDesc
	ch <- c.poolLimitDesc
	ch <- c.connsActiveDesc
	ch <- c.connsLimitDesc
}

func (c *overloadCollector) Collect(ch chan<- prometheus.Metric) {
	if c.globalFn != nil {
		gv := c.globalFn()
		ch <- prometheus.MustNewConstMetric(c.globalInFlightDesc, prometheus.GaugeValue, float64(gv.InFlight))
		ch <- prometheus.MustNewConstMetric(c.globalQueuedDesc, prometheus.GaugeValue, float64(gv.Queued))
		ch <- prometheus.MustNewConstMetric(c.globalShedDesc, prometheus.CounterValue, float64(gv.Shed))
		ch <- prometheus.MustNewConstMetric(c.globalQueueTimeoutsDesc, prometheus.CounterValue, float64(gv.QueueTimeouts))
		ch <- prometheus.MustNewConstMetric(c.globalCanceledDesc, prometheus.CounterValue, float64(gv.CanceledInQueue))
		ch <- prometheus.MustNewConstMetric(c.globalLimitDesc, prometheus.GaugeValue, float64(gv.Limit))
	}

	if c.snapshotFn != nil {
		snap := c.snapshotFn()
		for _, pool := range snap.Pools {
			bv := pool.Bulkhead
			ch <- prometheus.MustNewConstMetric(c.poolInFlightDesc, prometheus.GaugeValue, float64(bv.InFlight), pool.Name)
			ch <- prometheus.MustNewConstMetric(c.poolQueuedDesc, prometheus.GaugeValue, float64(bv.Queued), pool.Name)
			ch <- prometheus.MustNewConstMetric(c.poolShedDesc, prometheus.CounterValue, float64(bv.Shed), pool.Name)
			ch <- prometheus.MustNewConstMetric(c.poolQueueTimeoutsDesc, prometheus.CounterValue, float64(bv.QueueTimeouts), pool.Name)
			ch <- prometheus.MustNewConstMetric(c.poolCanceledDesc, prometheus.CounterValue, float64(bv.CanceledInQueue), pool.Name)
			ch <- prometheus.MustNewConstMetric(c.poolLimitDesc, prometheus.GaugeValue, float64(bv.Limit), pool.Name)
		}
	}

	if c.connsFn != nil {
		active, limit := c.connsFn()
		ch <- prometheus.MustNewConstMetric(c.connsActiveDesc, prometheus.GaugeValue, float64(active))
		ch <- prometheus.MustNewConstMetric(c.connsLimitDesc, prometheus.GaugeValue, float64(limit))
	}
}
