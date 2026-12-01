package upstream

import "time"

const (
	// DefaultHealthCheckEnabled enables active health checking by default.
	DefaultHealthCheckEnabled = true
	// DefaultHealthCheckPath is the default HTTP path probed on each instance.
	DefaultHealthCheckPath = "/healthz"
	// DefaultHealthCheckInterval is the default interval between health probes.
	DefaultHealthCheckInterval = 5 * time.Second
	// DefaultHealthCheckTimeout is the default per-probe HTTP timeout.
	DefaultHealthCheckTimeout = 2 * time.Second
	// DefaultUnhealthyThreshold is the default consecutive failure count before marking unhealthy.
	DefaultUnhealthyThreshold = 3
	// DefaultHealthyThreshold is the default consecutive success count before marking healthy.
	DefaultHealthyThreshold = 2
)

// HealthCheckConfig holds resolved active health-check settings for a pool.
type HealthCheckConfig struct {
	Enabled            bool
	Path               string
	Interval           time.Duration
	Timeout            time.Duration
	UnhealthyThreshold int
	HealthyThreshold   int
}

// DefaultHealthCheckConfig returns the default active health-check settings.
func DefaultHealthCheckConfig() HealthCheckConfig {
	return HealthCheckConfig{
		Enabled:            DefaultHealthCheckEnabled,
		Path:               DefaultHealthCheckPath,
		Interval:           DefaultHealthCheckInterval,
		Timeout:            DefaultHealthCheckTimeout,
		UnhealthyThreshold: DefaultUnhealthyThreshold,
		HealthyThreshold:   DefaultHealthyThreshold,
	}
}
