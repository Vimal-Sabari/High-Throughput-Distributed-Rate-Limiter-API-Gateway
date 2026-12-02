package upstream

import (
	"context"
	"net/url"
	"sync/atomic"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
)

// Instance represents a single backend endpoint, its active health state, and its circuit breaker.
//
// Active health consecutive success/failure counters are owned exclusively by the single
// health-checker goroutine; Breaker handles request-path failure tracking independently.
type Instance struct {
	URL      *url.URL
	Index    int
	PoolName string
	Breaker  *breaker.Breaker
	healthy  atomic.Bool
}

// NewInstance creates an Instance initialized as optimistically healthy with a nil (always-closed) breaker.
func NewInstance(u *url.URL) *Instance {
	inst := &Instance{URL: u}
	inst.healthy.Store(true)
	return inst
}

// IsHealthy reports whether the instance is currently eligible to receive traffic.
func (i *Instance) IsHealthy() bool {
	if i == nil {
		return false
	}
	return i.healthy.Load()
}

// SetHealthy updates the instance's health state atomically.
func (i *Instance) SetHealthy(healthy bool) {
	if i == nil {
		return
	}
	i.healthy.Store(healthy)
}

type selectedInstanceKey struct{}

// WithInstance stores the selected upstream Instance in ctx for ReverseProxy.Rewrite.
func WithInstance(ctx context.Context, inst *Instance) context.Context {
	return context.WithValue(ctx, selectedInstanceKey{}, inst)
}

// InstanceFromContext extracts the selected upstream Instance from ctx.
func InstanceFromContext(ctx context.Context) (*Instance, bool) {
	if ctx == nil {
		return nil, false
	}
	inst, ok := ctx.Value(selectedInstanceKey{}).(*Instance)
	return inst, ok && inst != nil
}
