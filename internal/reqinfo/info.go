package reqinfo

import (
	"context"
	"time"
)

type ctxKey struct{}

// Info is a mutable per-request metadata record created once by the outermost observing middleware
// (AccessLog) and enriched monotonically by inner routing, rate-limit, overload, and proxy layers.
//
// Concurrency contract: Info is written ONLY by the single request-handling goroutine
// (middlewares, ReverseProxy.Rewrite, and RoundTripper wrappers running synchronously on that
// goroutine). Background goroutines such as time.AfterFunc timers or retry sleep helpers must
// NEVER read or mutate Info.
type Info struct {
	Start          time.Time
	FirstAttempt   time.Time
	Route          string
	Pool           string
	Upstream       string
	Policy         string
	ClientType     string // "key" | "ip" | ""
	KeyLabel       string // configured key label; never raw key or hash
	Decision       string // "allowed" | "denied" | "unauthorized" | "error" | ""
	DecisionSource string
	Outcome        Outcome
	Attempts       int
	UpstreamTime   time.Duration // sum of time-to-response-headers across upstream attempts
	Status         int
	Bytes          int64
}

// NewContext attaches info to ctx using a single context value key for the lifetime of the request.
func NewContext(ctx context.Context, info *Info) context.Context {
	if info == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKey{}, info)
}

// FromContext returns the request's Info pointer, or nil if none was attached.
func FromContext(ctx context.Context) *Info {
	if ctx == nil {
		return nil
	}
	info, _ := ctx.Value(ctxKey{}).(*Info)
	return info
}

// SetRoutePool records the matched route ID and target pool name. Nil-safe.
func (i *Info) SetRoutePool(route, pool string) {
	if i == nil {
		return
	}
	i.Route = route
	i.Pool = pool
}

// SetUpstream records the configured URL of the most recently targeted upstream instance. Nil-safe.
func (i *Info) SetUpstream(upstreamURL string) {
	if i == nil {
		return
	}
	i.Upstream = upstreamURL
}

// SetRateLimit records rate-limit identification and evaluation metadata without exposing raw secrets. Nil-safe.
func (i *Info) SetRateLimit(policyID, clientType, keyLabel, decision, source string) {
	if i == nil {
		return
	}
	i.Policy = policyID
	i.ClientType = clientType
	i.KeyLabel = keyLabel
	i.Decision = decision
	i.DecisionSource = source
}

// SetOutcome records the terminal Outcome for the request. Nil-safe.
func (i *Info) SetOutcome(outcome Outcome) {
	if i == nil {
		return
	}
	i.Outcome = outcome
}

// RecordAttemptStart records the start timestamp of the first upstream attempt and increments Attempts. Nil-safe.
func (i *Info) RecordAttemptStart(now time.Time) {
	if i == nil {
		return
	}
	if i.FirstAttempt.IsZero() {
		i.FirstAttempt = now
	}
	i.Attempts++
}

// AddUpstreamTime accumulates time spent awaiting upstream response headers for one attempt. Nil-safe.
func (i *Info) AddUpstreamTime(d time.Duration) {
	if i == nil {
		return
	}
	i.UpstreamTime += d
}

// SetResult copies the final HTTP status code and response byte count into Info. Nil-safe.
func (i *Info) SetResult(status int, written int64) {
	if i == nil {
		return
	}
	i.Status = status
	i.Bytes = written
}

// ResolvedOutcome returns Outcome if explicitly set, or derives the fallback classification:
// Attempts > 0 => OutcomeProxied; Status == 0 => OutcomeClientCanceled; otherwise OutcomeUnknown.
func (i *Info) ResolvedOutcome() Outcome {
	if i == nil {
		return OutcomeUnknown
	}
	if i.Outcome != "" {
		return i.Outcome
	}
	if i.Attempts > 0 {
		return OutcomeProxied
	}
	if i.Status == 0 {
		return OutcomeClientCanceled
	}
	return OutcomeUnknown
}
