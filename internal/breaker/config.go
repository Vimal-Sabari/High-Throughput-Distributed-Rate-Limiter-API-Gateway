// Package breaker implements a per-instance sliding-window ratio circuit breaker.
package breaker

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

// State represents the operational state of a circuit breaker.
type State uint8

const (
	// StateClosed allows all traffic and tracks failure ratio over the rolling window.
	StateClosed State = 0
	// StateOpen short-circuits all requests until OpenTimeout elapses.
	StateOpen State = 1
	// StateHalfOpen admits up to HalfOpenMaxRequests concurrent probes to test recovery.
	StateHalfOpen State = 2
)

// String returns the canonical lowercase name of s.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// Config configures a per-instance circuit breaker.
type Config struct {
	Enabled             bool
	Window              time.Duration
	MinRequests         int
	FailureRatio        float64
	OpenTimeout         time.Duration
	MaxOpenTimeout      time.Duration
	HalfOpenMaxRequests int
	HalfOpenSuccesses   int
	FailureStatuses     []int
	Now                 func() time.Time
	OnStateChange       func(from, to State, reason string)
}

// DefaultConfig returns the default circuit breaker configuration.
func DefaultConfig() Config {
	return Config{
		Enabled:             true,
		Window:              10 * time.Second,
		MinRequests:         20,
		FailureRatio:        0.5,
		OpenTimeout:         10 * time.Second,
		MaxOpenTimeout:      60 * time.Second,
		HalfOpenMaxRequests: 1,
		HalfOpenSuccesses:   2,
		FailureStatuses:     []int{502, 503, 504},
	}
}

// Validate checks every field of c and aggregates any errors using errors.Join.
func (c Config) Validate() error {
	if !c.Enabled {
		// Disabled breakers bypass runtime gating, though if thresholds are invalid when
		// provided explicitly or defaults applied, keep validation strict on numeric bounds.
	}
	var errs []error
	if c.Window < 10*time.Nanosecond {
		errs = append(errs, fmt.Errorf("breaker: window (%s) must be >= 10ns", c.Window))
	}
	if c.MinRequests < 1 {
		errs = append(errs, fmt.Errorf("breaker: min_requests (%d) must be >= 1", c.MinRequests))
	}
	if math.IsNaN(c.FailureRatio) || c.FailureRatio <= 0 || c.FailureRatio > 1 {
		errs = append(errs, fmt.Errorf("breaker: failure_ratio (%v) must be in (0, 1]", c.FailureRatio))
	}
	if c.OpenTimeout <= 0 {
		errs = append(errs, fmt.Errorf("breaker: open_timeout (%s) must be > 0", c.OpenTimeout))
	}
	if c.MaxOpenTimeout < c.OpenTimeout {
		errs = append(errs, fmt.Errorf("breaker: max_open_timeout (%s) must be >= open_timeout (%s)", c.MaxOpenTimeout, c.OpenTimeout))
	}
	if c.HalfOpenMaxRequests < 1 {
		errs = append(errs, fmt.Errorf("breaker: half_open_max_requests (%d) must be >= 1", c.HalfOpenMaxRequests))
	}
	if c.HalfOpenSuccesses < 1 {
		errs = append(errs, fmt.Errorf("breaker: half_open_successes (%d) must be >= 1", c.HalfOpenSuccesses))
	}
	for i, code := range c.FailureStatuses {
		if code < 100 || code > 599 {
			errs = append(errs, fmt.Errorf("breaker: failure_statuses[%d]=%d must be in 100-599", i, code))
		}
	}
	return errors.Join(errs...)
}

// Equal reports whether c and other have identical behavior-affecting configuration values
// (ignoring injected Now and OnStateChange callbacks). Used to decide breaker carry-over on reload.
func (c Config) Equal(other Config) bool {
	if c.Enabled != other.Enabled ||
		c.Window != other.Window ||
		c.MinRequests != other.MinRequests ||
		c.FailureRatio != other.FailureRatio ||
		c.OpenTimeout != other.OpenTimeout ||
		c.MaxOpenTimeout != other.MaxOpenTimeout ||
		c.HalfOpenMaxRequests != other.HalfOpenMaxRequests ||
		c.HalfOpenSuccesses != other.HalfOpenSuccesses {
		return false
	}
	if len(c.FailureStatuses) != len(other.FailureStatuses) {
		return false
	}
	a := slices.Clone(c.FailureStatuses)
	b := slices.Clone(other.FailureStatuses)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}
