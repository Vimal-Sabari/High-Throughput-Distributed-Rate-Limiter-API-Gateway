// Package upstream models validated backend pools and target instances.
package upstream

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// ParseInstanceURL validates and parses a single upstream instance URL.
// An instance URL must be an absolute http or https URL with a host and
// no userinfo, path, query string, or fragment.
func ParseInstanceURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, errors.New("instance url must not be empty")
	}

	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid instance url %q: %w", raw, err)
	}

	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("instance url %q: scheme must be http or https", raw)
	}
	if u.Hostname() == "" {
		return nil, fmt.Errorf("instance url %q: host is required", raw)
	}
	if port := u.Port(); port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil {
			return nil, fmt.Errorf("instance url %q: invalid port %q: %w", raw, port, err)
		}
	}
	if u.User != nil {
		return nil, fmt.Errorf("instance url %q: userinfo is not allowed", raw)
	}
	if u.Path != "" || u.RawPath != "" {
		return nil, fmt.Errorf("instance url %q: path is not allowed", raw)
	}
	if u.RawQuery != "" || u.ForceQuery {
		return nil, fmt.Errorf("instance url %q: query is not allowed", raw)
	}
	if u.Fragment != "" || u.RawFragment != "" || strings.Contains(raw, "#") {
		return nil, fmt.Errorf("instance url %q: fragment is not allowed", raw)
	}

	return u, nil
}
