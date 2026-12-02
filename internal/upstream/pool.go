package upstream

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

// MaxPoolInstances caps the number of instances per pool so exclusion bitmasks fit in uint64.
const MaxPoolInstances = 64

// RetryPolicy holds validated per-pool retry and budget parameters.
type RetryPolicy struct {
	Enabled            bool
	MaxAttempts        int
	BackoffBase        time.Duration
	BackoffMax         time.Duration
	BudgetRatio        float64
	BudgetMinPerSecond int
	Methods            map[string]bool
	Statuses           map[int]bool
	MaxRetryBodyBytes  int64
}

// Pool is an immutable named group of backend instances with round-robin balancing,
// active health-check config, per-instance circuit breakers, retry settings,
// optional attempt header timeout, and optional per-pool bulkhead limiter.
type Pool struct {
	Name          string
	Instances     []*Instance
	HealthCheck   HealthCheckConfig
	BreakerCfg    breaker.Config
	Retry         RetryPolicy
	HeaderTimeout time.Duration
	BulkheadCfg   overload.Config
	Bulkhead      *overload.Limiter
	balancer      *Balancer
}

// PoolOptions bundles all resilience, timeout, and bulkhead settings for Pool construction.
type PoolOptions struct {
	HealthCheck   HealthCheckConfig
	BreakerCfg    breaker.Config
	Retry         RetryPolicy
	HeaderTimeout time.Duration
	BulkheadCfg   overload.Config
}

// NewPool validates pool name and instance URLs and constructs a Pool with default circuit breakers
// and retries disabled.
func NewPool(name string, rawURLs []string, hc HealthCheckConfig) (*Pool, error) {
	return NewPoolWithResilience(name, rawURLs, hc, breaker.DefaultConfig(), RetryPolicy{})
}

// NewPoolWithResilience validates pool name, instance URLs (max 64), and resilience configs,
// initializing per-instance circuit breakers and round-robin balancing.
func NewPoolWithResilience(name string, rawURLs []string, hc HealthCheckConfig, brCfg breaker.Config, retry RetryPolicy) (*Pool, error) {
	return NewPoolWithOptions(name, rawURLs, PoolOptions{
		HealthCheck: hc,
		BreakerCfg:  brCfg,
		Retry:       retry,
	})
}

// NewPoolWithOptions validates pool name, instance URLs (max 64), resilience, header timeout,
// and bulkhead settings.
func NewPoolWithOptions(name string, rawURLs []string, opts PoolOptions) (*Pool, error) {
	var errs []error

	if strings.TrimSpace(name) == "" {
		errs = append(errs, errors.New("pool name must not be empty"))
	}
	if len(rawURLs) == 0 {
		errs = append(errs, fmt.Errorf("pool %q: must have at least 1 instance", name))
	} else if len(rawURLs) > MaxPoolInstances {
		errs = append(errs, fmt.Errorf("pool %q: has %d instances, maximum supported is %d (uint64 exclusion bitmask limit)", name, len(rawURLs), MaxPoolInstances))
	}
	if err := opts.BreakerCfg.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("pool %q circuit_breaker: %w", name, err))
	}
	if opts.HeaderTimeout < 0 {
		errs = append(errs, fmt.Errorf("pool %q header_timeout (%s) must be >= 0", name, opts.HeaderTimeout))
	}
	if err := opts.BulkheadCfg.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("pool %q bulkhead: %w", name, err))
	}

	var bulkhead *overload.Limiter
	if opts.BulkheadCfg.MaxConcurrent > 0 && len(errs) == 0 {
		var err error
		bulkhead, err = overload.New(opts.BulkheadCfg)
		if err != nil {
			errs = append(errs, fmt.Errorf("pool %q bulkhead: %w", name, err))
		}
	}

	instances := make([]*Instance, 0, len(rawURLs))
	seen := make(map[string]struct{}, len(rawURLs))

	for i, raw := range rawURLs {
		u, err := ParseInstanceURL(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("pool %q instance[%d]: %w", name, i, err))
			continue
		}

		canonical := CanonicalURLKey(u)
		if _, exists := seen[canonical]; exists {
			errs = append(errs, fmt.Errorf("pool %q instance[%d]: duplicate instance url %q", name, i, raw))
			continue
		}
		seen[canonical] = struct{}{}

		inst := NewInstance(u)
		inst.Index = len(instances)
		inst.PoolName = name
		if err == nil && len(errs) == 0 {
			br, bErr := breaker.New(opts.BreakerCfg)
			if bErr != nil {
				errs = append(errs, fmt.Errorf("pool %q instance[%d] breaker: %w", name, i, bErr))
				continue
			}
			inst.Breaker = br
		}
		instances = append(instances, inst)
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return &Pool{
		Name:          name,
		Instances:     instances,
		HealthCheck:   opts.HealthCheck,
		BreakerCfg:    opts.BreakerCfg,
		Retry:         opts.Retry,
		HeaderTimeout: opts.HeaderTimeout,
		BulkheadCfg:   opts.BulkheadCfg,
		Bulkhead:      bulkhead,
		balancer:      NewBalancer(instances),
	}, nil
}

// Pick returns the next healthy instance in round-robin order, or nil if all instances are unhealthy.
func (p *Pool) Pick() *Instance {
	if p == nil || p.balancer == nil {
		return nil
	}
	return p.balancer.Pick()
}

// PickWithExclude selects the next eligible instance not masked in exclude, acquiring its
// circuit breaker permit atomically only when selected.
func (p *Pool) PickWithExclude(exclude uint64) (*Instance, PickResult) {
	if p == nil || p.balancer == nil {
		return nil, PickResult{Status: PickNoHealthy}
	}
	now := time.Now()
	if p.BreakerCfg.Now != nil {
		now = p.BreakerCfg.Now()
	}
	return p.balancer.PickWithExclude(exclude, now)
}

// CanonicalURLKey returns a lowercase scheme+host identifier for deduplication and health carryover.
func CanonicalURLKey(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}
