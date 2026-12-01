package upstream

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Pool is an immutable named group of backend instances with a round-robin balancer
// and active health-check configuration.
type Pool struct {
	Name        string
	Instances   []*Instance
	HealthCheck HealthCheckConfig
	balancer    *Balancer
}

// NewPool validates pool name and instance URLs and constructs a Pool with round-robin balancing.
func NewPool(name string, rawURLs []string, hc HealthCheckConfig) (*Pool, error) {
	var errs []error

	if strings.TrimSpace(name) == "" {
		errs = append(errs, errors.New("pool name must not be empty"))
	}
	if len(rawURLs) == 0 {
		errs = append(errs, fmt.Errorf("pool %q: must have at least 1 instance", name))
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
		instances = append(instances, NewInstance(u))
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return &Pool{
		Name:        name,
		Instances:   instances,
		HealthCheck: hc,
		balancer:    NewBalancer(instances),
	}, nil
}

// Pick returns the next healthy instance in round-robin order, or nil if all instances are unhealthy.
func (p *Pool) Pick() *Instance {
	if p == nil || p.balancer == nil {
		return nil
	}
	return p.balancer.Pick()
}

// CanonicalURLKey returns a lowercase scheme+host identifier for deduplication and health carryover.
func CanonicalURLKey(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}
