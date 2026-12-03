// Package fallback provides Redis outage detection, per-policy failure handling guards,
// conservative local fallback sizing, and token-lease caching.
package fallback

// State represents the detector's view of Redis health for one gateway process.
type State int32

const (
	// StateHealthy indicates Redis requests are routed to the primary store.
	StateHealthy State = 0
	// StateDegraded indicates Redis is bypassed by all callers except one prober per interval.
	StateDegraded State = 1
)

// String returns the canonical lowercase label for s.
func (s State) String() string {
	if s == StateDegraded {
		return "degraded"
	}
	return "healthy"
}

// DetectorStats captures atomic in-memory telemetry for a Detector without pulling
// metrics dependencies into Module 11.
type DetectorStats struct {
	State                 State
	ConsecutiveFailures   int64
	TransitionsToDegraded uint64
	TransitionsToHealthy  uint64
	ProbesAttempted       uint64
	ProbesSucceeded       uint64
	ProbesFailed          uint64
}
