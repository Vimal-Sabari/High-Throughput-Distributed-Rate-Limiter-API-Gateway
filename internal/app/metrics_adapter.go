package app

import (
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

// snapshotToView converts an immutable router.Snapshot into a metrics.SnapshotView without
// holding locks or taking dependencies from internal/metrics back to router/upstream.
func snapshotToView(snap *router.Snapshot) metrics.SnapshotView {
	if snap == nil {
		return metrics.SnapshotView{}
	}
	pools := make([]metrics.PoolView, 0, len(snap.Pools))
	for _, p := range snap.Pools {
		if p == nil {
			continue
		}
		instViews := make([]metrics.InstanceView, 0, len(p.Instances))
		for _, inst := range p.Instances {
			if inst == nil || inst.URL == nil {
				continue
			}
			iv := metrics.InstanceView{
				URL:     inst.URL.String(),
				Healthy: inst.IsHealthy(),
			}
			if inst.Breaker != nil {
				bs := inst.Breaker.Stats()
				iv.BreakerState = uint8(bs.State)
				iv.BreakerTrips = bs.Trips
				iv.BreakerRejections = bs.Rejections
				iv.BreakerHalfOpenProbes = bs.HalfOpenProbes
			}
			instViews = append(instViews, iv)
		}

		pv := metrics.PoolView{
			Name:      p.Name,
			Instances: instViews,
		}
		if p.Bulkhead != nil {
			pv.HasBulkhead = true
			pv.Bulkhead = overloadToView(p.Bulkhead.Stats(), p.BulkheadCfg.MaxConcurrent)
		}
		pools = append(pools, pv)
	}
	return metrics.SnapshotView{
		Pools:      pools,
		RouteCount: snap.RouteCount,
		PoolCount:  snap.PoolCount,
	}
}

func overloadToView(st overload.Stats, limit int) metrics.OverloadView {
	return metrics.OverloadView{
		InFlight:        st.InFlight,
		Queued:          st.Queued,
		Shed:            st.Shed,
		QueueTimeouts:   st.QueueTimeouts,
		CanceledInQueue: st.CanceledInQueue,
		Limit:           limit,
	}
}

func detectorToView(d *fallback.Detector) metrics.DetectorView {
	if d == nil {
		return metrics.DetectorView{}
	}
	st := d.Stats()
	return metrics.DetectorView{
		Healthy:               st.State == fallback.StateHealthy,
		ConsecutiveFailures:   st.ConsecutiveFailures,
		TransitionsToDegraded: st.TransitionsToDegraded,
		TransitionsToHealthy:  st.TransitionsToHealthy,
		ProbesSucceeded:       st.ProbesSucceeded,
		ProbesFailed:          st.ProbesFailed,
	}
}

func redisPoolToView(c *redisstore.Client) metrics.RedisPoolView {
	if c == nil {
		return metrics.RedisPoolView{}
	}
	st := c.PoolStats()
	return metrics.RedisPoolView{
		Hits:       st.Hits,
		Misses:     st.Misses,
		Timeouts:   st.Timeouts,
		TotalConns: st.TotalConns,
		IdleConns:  st.IdleConns,
	}
}
