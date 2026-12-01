package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

// InstanceConfig describes a single upstream backend instance in the routes file.
type InstanceConfig struct {
	URL string `json:"url"`
}

// PoolConfig describes a named pool of backend instances.
type PoolConfig struct {
	Name      string           `json:"name"`
	Instances []InstanceConfig `json:"instances"`
}

// RouteConfig describes a single host/path-prefix routing rule targeting a pool.
type RouteConfig struct {
	ID         string `json:"id"`
	Host       string `json:"host,omitempty"`
	PathPrefix string `json:"path_prefix"`
	Pool       string `json:"pool"`
}

// RoutesConfig is the top-level schema of the JSON routes configuration file.
type RoutesConfig struct {
	Pools  []PoolConfig  `json:"pools"`
	Routes []RouteConfig `json:"routes"`
}

// LoadRoutesFile reads and decodes a JSON routes file without validating semantic rules.
func LoadRoutesFile(path string) (RoutesConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return RoutesConfig{}, fmt.Errorf("open routes file %q: %w", path, err)
	}
	defer f.Close()

	cfg, err := DecodeRoutes(f)
	if err != nil {
		return RoutesConfig{}, fmt.Errorf("routes file %q: %w", path, err)
	}
	return cfg, nil
}

// DecodeRoutes decodes a single JSON document into RoutesConfig, rejecting unknown fields
// and any trailing data after the JSON object.
func DecodeRoutes(r io.Reader) (RoutesConfig, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()

	var cfg RoutesConfig
	if err := dec.Decode(&cfg); err != nil {
		return RoutesConfig{}, fmt.Errorf("decode routes json: %w", err)
	}

	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return RoutesConfig{}, errors.New("decode routes json: unexpected trailing data after JSON document")
		}
		return RoutesConfig{}, fmt.Errorf("decode routes json: trailing data: %w", err)
	}

	return cfg, nil
}

type routeConflictKey struct {
	host       string
	pathPrefix string
}

// Validate checks all pools, instances, and routes in cfg and returns every problem joined together.
func Validate(cfg RoutesConfig) error {
	var errs []error

	poolNames := make(map[string]struct{}, len(cfg.Pools))
	for i, pool := range cfg.Pools {
		poolLabel := pool.Name
		if strings.TrimSpace(pool.Name) == "" {
			poolLabel = fmt.Sprintf("pool[%d]", i)
			errs = append(errs, fmt.Errorf("%s: pool name must not be empty", poolLabel))
		} else {
			if _, exists := poolNames[pool.Name]; exists {
				errs = append(errs, fmt.Errorf("pool %q: duplicate pool name", pool.Name))
			}
			poolNames[pool.Name] = struct{}{}
		}

		if len(pool.Instances) == 0 {
			errs = append(errs, fmt.Errorf("pool %q: must have at least 1 instance", poolLabel))
			continue
		}

		seenURLs := make(map[string]struct{}, len(pool.Instances))
		for j, inst := range pool.Instances {
			u, err := upstream.ParseInstanceURL(inst.URL)
			if err != nil {
				errs = append(errs, fmt.Errorf("pool %q instance[%d]: %w", poolLabel, j, err))
				continue
			}

			canonical := canonicalURL(u)
			if _, dup := seenURLs[canonical]; dup {
				errs = append(errs, fmt.Errorf("pool %q instance[%d]: duplicate instance url %q", poolLabel, j, inst.URL))
				continue
			}
			seenURLs[canonical] = struct{}{}
		}
	}

	routeIDs := make(map[string]struct{}, len(cfg.Routes))
	seenKeys := make(map[routeConflictKey]string, len(cfg.Routes))

	for i, rt := range cfg.Routes {
		routeLabel := rt.ID
		if strings.TrimSpace(rt.ID) == "" {
			routeLabel = fmt.Sprintf("route[%d]", i)
			errs = append(errs, fmt.Errorf("%s: route id must not be empty", routeLabel))
		} else {
			if _, exists := routeIDs[rt.ID]; exists {
				errs = append(errs, fmt.Errorf("route %q: duplicate route id", rt.ID))
			}
			routeIDs[rt.ID] = struct{}{}
		}

		prefixValid := true
		if err := validatePathPrefix(rt.PathPrefix); err != nil {
			prefixValid = false
			errs = append(errs, fmt.Errorf("route %q: %w", routeLabel, err))
		}

		hostValid := true
		if rt.Host != "" {
			if err := validateRouteHost(rt.Host); err != nil {
				hostValid = false
				errs = append(errs, fmt.Errorf("route %q: %w", routeLabel, err))
			}
		}

		if strings.TrimSpace(rt.Pool) == "" {
			errs = append(errs, fmt.Errorf("route %q: pool must not be empty", routeLabel))
		} else if _, exists := poolNames[rt.Pool]; !exists {
			errs = append(errs, fmt.Errorf("route %q: references unknown pool %q", routeLabel, rt.Pool))
		}

		if prefixValid && hostValid {
			key := routeConflictKey{
				host:       rt.Host,
				pathPrefix: normalizePrefix(rt.PathPrefix),
			}
			if otherID, conflict := seenKeys[key]; conflict {
				errs = append(errs, fmt.Errorf(
					"route %q: conflicts with route %q on (host=%q, path_prefix=%q)",
					routeLabel, otherID, rt.Host, rt.PathPrefix,
				))
			} else {
				seenKeys[key] = routeLabel
			}
		}
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func validatePathPrefix(prefix string) error {
	if !strings.HasPrefix(prefix, "/") {
		return fmt.Errorf("path_prefix %q must start with \"/\"", prefix)
	}
	for _, forbidden := range []string{"..", "//", "?", "#"} {
		if strings.Contains(prefix, forbidden) {
			return fmt.Errorf("path_prefix %q must not contain %q", prefix, forbidden)
		}
	}
	return nil
}

func validateRouteHost(host string) error {
	if strings.TrimSpace(host) != host {
		return fmt.Errorf("host %q must not contain leading or trailing whitespace", host)
	}
	if strings.Contains(host, "://") {
		return fmt.Errorf("host %q must not include a scheme", host)
	}
	if strings.Contains(host, ":") {
		return fmt.Errorf("host %q must not include a port", host)
	}
	if strings.ContainsAny(host, "/?# ") {
		return fmt.Errorf("host %q must be a bare hostname", host)
	}
	if host != strings.ToLower(host) {
		return fmt.Errorf("host %q must be lowercase-normalized", host)
	}
	return nil
}

func normalizePrefix(prefix string) string {
	if len(prefix) > 1 {
		return strings.TrimRight(prefix, "/")
	}
	return prefix
}

func canonicalURL(u *url.URL) string {
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host)
}
