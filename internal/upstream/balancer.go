package upstream

import (
	"sync/atomic"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
)

// PickStatus distinguishes why a Balancer/Pool pick succeeded or failed.
type PickStatus uint8

const (
	// PickOK indicates an eligible instance was selected and its breaker permit granted.
	PickOK PickStatus = iota
	// PickNoHealthy indicates no unexcluded instance passed active health checks.
	PickNoHealthy
	// PickCircuitOpen indicates at least one healthy instance was skipped due to an Open
	// or HalfOpen-saturated circuit breaker and no other healthy instance was usable.
	PickCircuitOpen
)

// PickResult returns the outcome of PickWithExclude along with the acquired breaker Permit
// (when Status == PickOK) or minimum remaining Open timeout (when Status == PickCircuitOpen).
type PickResult struct {
	Status     PickStatus
	Permit     breaker.Permit
	RetryAfter time.Duration
}

// Balancer distributes requests across healthy, circuit-closed instances using lock-free round-robin.
type Balancer struct {
	instances []*Instance
	counter   atomic.Uint64
}

// NewBalancer constructs a round-robin Balancer over the provided instances slice.
func NewBalancer(instances []*Instance) *Balancer {
	return &Balancer{instances: instances}
}

// Pick selects the next healthy instance in round-robin order without exclusions.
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

// PickWithExclude selects the next eligible instance whose index bit is not set in exclude,
// checking active health AND calling Breaker.Allow ONLY on candidates that are immediately
// returned when allowed (never leaking half-open permits on skipped instances).
func (b *Balancer) PickWithExclude(exclude uint64, now time.Time) (*Instance, PickResult) {
	if b == nil {
		return nil, PickResult{Status: PickNoHealthy}
	}
	n := uint64(len(b.instances))
	if n == 0 {
		return nil, PickResult{Status: PickNoHealthy}
	}

	start := (b.counter.Add(1) - 1) % n
	sawOpen := false
	var minRetryIn time.Duration

	for offset := uint64(0); offset < n; offset++ {
		inst := b.instances[(start+offset)%n]
		if exclude&(uint64(1)<<uint(inst.Index)) != 0 {
			continue
		}
		if !inst.IsHealthy() {
			continue
		}
		if inst.Breaker == nil {
			return inst, PickResult{Status: PickOK}
		}
		permit, ok := inst.Breaker.Allow()
		if ok {
			// Immediately return so the acquired permit always belongs to the chosen instance.
			return inst, PickResult{Status: PickOK, Permit: permit}
		}
		sawOpen = true
		if ri := inst.Breaker.RetryIn(now); ri > 0 && (minRetryIn == 0 || ri < minRetryIn) {
			minRetryIn = ri
		}
	}

	if sawOpen {
		return nil, PickResult{
			Status:     PickCircuitOpen,
			RetryAfter: minRetryIn,
		}
	}
	return nil, PickResult{Status: PickNoHealthy}
}
