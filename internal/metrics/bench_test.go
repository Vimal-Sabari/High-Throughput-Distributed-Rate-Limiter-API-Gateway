package metrics_test

import (
	"fmt"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/metrics"
)

func BenchmarkGatherSnapshot20x8(b *testing.B) {
	pools := make([]metrics.PoolView, 20)
	for p := range pools {
		insts := make([]metrics.InstanceView, 8)
		for i := range insts {
			insts[i] = metrics.InstanceView{
				URL:                   fmt.Sprintf("http://10.0.%d.%d:9000", p, i+1),
				Healthy:               i%2 == 0,
				BreakerState:          uint8(i % 3),
				BreakerTrips:          uint64(p + i),
				BreakerRejections:     uint64(i * 2),
				BreakerHalfOpenProbes: uint64(p),
			}
		}
		pools[p] = metrics.PoolView{
			Name:        fmt.Sprintf("pool-%02d", p),
			Instances:   insts,
			HasBulkhead: true,
			Bulkhead: metrics.OverloadView{
				InFlight: 5, Queued: 1, Shed: 3, Limit: 50,
			},
		}
	}
	view := metrics.SnapshotView{
		Pools:      pools,
		PoolCount:  20,
		RouteCount: 40,
	}

	reg := metrics.New(metrics.Options{
		Version:          "bench",
		SnapshotFn:       func() metrics.SnapshotView { return view },
		GlobalOverloadFn: func() metrics.OverloadView { return metrics.OverloadView{InFlight: 25, Limit: 5000} },
		ConnectionsFn:    func() (int64, int) { return 40, 10000 },
	})

	gatherer := reg.Gatherer()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := gatherer.Gather(); err != nil {
			b.Fatal(err)
		}
	}
}
