package upstream

import "sync/atomic"

// Balancer distributes requests across healthy instances using lock-free round-robin.
type Balancer struct {
	instances []*Instance
	counter   atomic.Uint64
}

// NewBalancer constructs a round-robin Balancer over the provided instances slice.
func NewBalancer(instances []*Instance) *Balancer {
	return &Balancer{instances: instances}
}

// Pick selects the next healthy instance in round-robin order without allocating or locking.
// Starting at counter%n, it scans at most n instances and returns nil if none are healthy.
func (b *Balancer) Pick() *Instance {
	if b == nil {
		return nil
	}
	n := uint64(len(b.instances))
	if n == 0 {
		return nil
	}

	start := (b.counter.Add(1) - 1) % n
	for offset := uint64(0); offset < n; offset++ {
		inst := b.instances[(start+offset)%n]
		if inst.IsHealthy() {
			return inst
		}
	}
	return nil
}
