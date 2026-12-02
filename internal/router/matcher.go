package router

import (
	"cmp"
	"net"
	"path"
	"slices"
	"strings"
)

// Matcher resolves (host, path) pairs onto compiled routes deterministically.
//
// Design choice: routes are grouped into a per-host map (plus a host-less fallback slice)
// with each slice sorted by PathPrefix length descending. That gives an O(1) host lookup
// followed by a zero-allocation linear scan where the first match is guaranteed to be the
// longest prefix, avoiding the complexity of a radix trie while staying fast and predictable.
type Matcher struct {
	byHost   map[string][]Route
	hostless []Route
}

// NewMatcher builds an immutable Matcher from compiled routes.
func NewMatcher(routes []Route) *Matcher {
	byHost := make(map[string][]Route)
	var hostless []Route

	for _, r := range routes {
		if len(r.PathPrefix) > 1 {
			r.PathPrefix = strings.TrimRight(r.PathPrefix, "/")
		}
		if r.Host == "" {
			hostless = append(hostless, r)
			continue
		}
		byHost[r.Host] = append(byHost[r.Host], r)
	}

	sortRoutes := func(rs []Route) {
		slices.SortFunc(rs, func(a, b Route) int {
			if c := cmp.Compare(len(b.PathPrefix), len(a.PathPrefix)); c != 0 {
				return c
			}
			return cmp.Compare(a.ID, b.ID)
		})
	}

	sortRoutes(hostless)
	for host, rs := range byHost {
		sortRoutes(rs)
		byHost[host] = rs
	}

	return &Matcher{
		byHost:   byHost,
		hostless: hostless,
	}
}

// Match normalizes host and path, then selects the highest-precedence matching route:
// 1. Host-specific routes beat host-less routes.
// 2. Within a tier, the longest path_prefix on a segment boundary wins.
func (m *Matcher) Match(rawHost, rawPath string) (Match, bool) {
	if m == nil {
		return Match{}, false
	}

	cleanedPath := CleanPath(rawPath)
	host := NormalizeHost(rawHost)

	if host != "" {
		if r, ok := matchSlice(m.byHost[host], cleanedPath); ok {
			return Match{
				RouteID:       r.ID,
				Host:          r.Host,
				PathPrefix:    r.PathPrefix,
				Pool:          r.Pool,
				DefaultPolicy: r.DefaultPolicy,
				CleanedPath:   cleanedPath,
			}, true
		}
	}

	if r, ok := matchSlice(m.hostless, cleanedPath); ok {
		return Match{
			RouteID:       r.ID,
			Host:          r.Host,
			PathPrefix:    r.PathPrefix,
			Pool:          r.Pool,
			DefaultPolicy: r.DefaultPolicy,
			CleanedPath:   cleanedPath,
		}, true
	}

	return Match{}, false
}

// CleanPath normalizes a request path with path.Clean before matching.
// We also forward this cleaned path upstream so there is never a discrepancy
// between the path evaluated by the gateway (routing/policy) and the path
// interpreted by the backend (for example, "/public/../admin" -> "/admin").
func CleanPath(raw string) string {
	if raw == "" {
		return "/"
	}
	if !strings.HasPrefix(raw, "/") {
		raw = "/" + raw
	}
	return path.Clean(raw)
}

// NormalizeHost lowercases an inbound HTTP Host value and strips any port suffix.
func NormalizeHost(rawHost string) string {
	h := strings.TrimSpace(rawHost)
	if h == "" {
		return ""
	}
	if strings.Contains(h, ":") {
		if host, _, err := net.SplitHostPort(h); err == nil {
			h = host
		} else if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
			h = h[1 : len(h)-1]
		}
	}
	return strings.ToLower(h)
}

func matchSlice(routes []Route, cleanedPath string) (Route, bool) {
	for _, r := range routes {
		if matchSegmentPrefix(cleanedPath, r.PathPrefix) {
			return r, true
		}
	}
	return Route{}, false
}

func matchSegmentPrefix(reqPath, prefix string) bool {
	if prefix == "/" {
		return true
	}
	if reqPath == prefix {
		return true
	}
	return len(reqPath) > len(prefix) && strings.HasPrefix(reqPath, prefix) && reqPath[len(prefix)] == '/'
}
