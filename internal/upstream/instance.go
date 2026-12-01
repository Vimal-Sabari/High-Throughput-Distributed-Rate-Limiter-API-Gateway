package upstream

import (
	"context"
	"net/url"
	"sync/atomic"
)

// Instance represents a single backend endpoint and its current health state.
//
// Consecutive success/failure counters are intentionally NOT stored here; they are
// owned exclusively by that instance's single health-checker goroutine so no mutex
// is ever needed for state transitions or request-path reads.
type Instance struct {
	URL     *url.URL
	healthy atomic.Bool
}

// NewInstance creates an Instance initialized as optimistically healthy.
// Optimistic startup avoids initial 503s while probes warm up, at the trade-off
// of a brief window where a dead instance could receive traffic before failing probes.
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
