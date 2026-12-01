package upstream

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Instance represents a single validated backend endpoint.
type Instance struct {
	URL *url.URL
}

// Pool is an immutable named group of backend instances.
type Pool struct {
	Name      string
	Instances []Instance
}

// NewPool validates pool name and instance URLs and constructs an immutable Pool.
func NewPool(name string, rawURLs []string) (*Pool, error) {
	var errs []error

	if strings.TrimSpace(name) == "" {
		errs = append(errs, errors.New("pool name must not be empty"))
	}
	if len(rawURLs) == 0 {
		errs = append(errs, fmt.Errorf("pool %q: must have at least 1 instance", name))
	}

	instances := make([]Instance, 0, len(rawURLs))
	seen := make(map[string]struct{}, len(rawURLs))

	for i, raw := range rawURLs {
		u, err := ParseInstanceURL(raw)
		if err != nil {
			errs = append(errs, fmt.Errorf("pool %q instance[%d]: %w", name, i, err))
			continue
		}

		canonical := canonicalURLKey(u)
		if _, exists := seen[canonical]; exists {
			errs = append(errs, fmt.Errorf("pool %q instance[%d]: duplicate instance url %q", name, i, raw))
			continue
		}
		seen[canonical] = struct{}{}
		instances = append(instances, Instance{URL: u})
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return &Pool{
		Name:      name,
		Instances: instances,
	}, nil
}

// First returns the first configured instance URL in the pool.
// Temporary Module 03 behavior: load balancing and health checks are deferred to a later module,
// so requests targeting this pool always route to Instances[0].
func (p *Pool) First() *url.URL {
	if p == nil || len(p.Instances) == 0 {
		return nil
	}
	return p.Instances[0].URL
}

func canonicalURLKey(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}
