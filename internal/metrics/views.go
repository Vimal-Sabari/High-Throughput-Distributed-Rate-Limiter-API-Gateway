// Package metrics provides isolated Prometheus direct instrumentation and scrape-time collectors
// backed by a per-process prometheus.Registry (never using the global default registry).
package metrics

// InstanceView is a read-only point-in-time snapshot of one upstream backend instance.
type InstanceView struct {
	URL                   string
	Healthy               bool
	BreakerState          uint8 // 0 = closed, 1 = open, 2 = half_open
	BreakerTrips          uint64
	BreakerRejections     uint64
	BreakerHalfOpenProbes uint64
}

// OverloadView is a read-only snapshot of global or per-pool concurrency limiter stats.
type OverloadView struct {
	InFlight        int64
	Queued          int64
	Shed            uint64
	QueueTimeouts   uint64
	CanceledInQueue uint64
	Limit           int
}

// PoolView is a read-only snapshot of one upstream pool's instances and optional bulkhead.
type PoolView struct {
	Name        string
	Instances   []InstanceView
	HasBulkhead bool
	Bulkhead    OverloadView
}

// SnapshotView is a read-only snapshot of compiled routing, upstream, and bulkhead state.
type SnapshotView struct {
	Pools      []PoolView
	RouteCount int
	PoolCount  int
}

// DetectorView is a read-only snapshot of Redis health detector state and counters.
type DetectorView struct {
	Healthy               bool
	ConsecutiveFailures   int64
	TransitionsToDegraded uint64
	TransitionsToHealthy  uint64
	ProbesSucceeded       uint64
	ProbesFailed          uint64
}

// RedisPoolView is a read-only snapshot of go-redis connection pool statistics.
type RedisPoolView struct {
	Hits       uint32
	Misses     uint32
	Timeouts   uint32
	TotalConns uint32
	IdleConns  uint32
}
