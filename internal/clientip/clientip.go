// Package clientip extracts the authoritative client IP address from HTTP requests
// while preventing X-Forwarded-For spoofing.
package clientip

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// ParseTrustedCIDRs parses a comma-separated list of IPv4/IPv6 CIDR prefixes.
func ParseTrustedCIDRs(raw string) ([]netip.Prefix, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}

	parts := strings.Split(raw, ",")
	prefixes := make([]netip.Prefix, 0, len(parts))
	for _, part := range parts {
		token := strings.TrimSpace(part)
		if token == "" {
			return nil, fmt.Errorf("empty CIDR entry in %q", raw)
		}
		p, err := netip.ParsePrefix(token)
		if err != nil {
			return nil, fmt.Errorf("invalid CIDR %q: %w", token, err)
		}
		// Normalize IPv4-mapped IPv6 prefixes (::ffff:a.b.c.d/96+k) to pure IPv4 prefixes
		// so unmapped IPv4 addresses match consistently.
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		prefixes = append(prefixes, p.Masked())
	}
	return prefixes, nil
}

// Extract determines the client IP for r given the configured trusted proxy CIDRs.
//
// Security rationale:
// Clients can forge arbitrary leftmost values in X-Forwarded-For. Trusted proxies only
// append the immediate peer address on the right. Therefore:
//   - If trusted is empty or r.RemoteAddr is not in a trusted CIDR, X-Forwarded-For is
//     ignored completely and r.RemoteAddr's IP is returned.
//   - Otherwise, X-Forwarded-For entries are walked from RIGHT to LEFT, returning the
//     first valid IP not belonging to a trusted CIDR. If the header is missing, contains
//     unparseable garbage, or every hop is trusted, we fall back safely to r.RemoteAddr.
func Extract(r *http.Request, trusted []netip.Prefix) string {
	if r == nil {
		return ""
	}
	remoteIP, ok := parseAddrToken(r.RemoteAddr)
	if !ok {
		return ""
	}

	if len(trusted) == 0 || !isTrusted(remoteIP, trusted) {
		return remoteIP.String()
	}

	xffValues := r.Header.Values("X-Forwarded-For")
	if len(xffValues) == 0 {
		return remoteIP.String()
	}

	var hops []string
	for _, line := range xffValues {
		for _, part := range strings.Split(line, ",") {
			hops = append(hops, part)
		}
	}

	for i := len(hops) - 1; i >= 0; i-- {
		tok := strings.TrimSpace(hops[i])
		if tok == "" {
			return remoteIP.String()
		}
		ip, valid := parseAddrToken(tok)
		if !valid {
			return remoteIP.String()
		}
		if !isTrusted(ip, trusted) {
			return ip.String()
		}
	}

	return remoteIP.String()
}

func parseAddrToken(raw string) (netip.Addr, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return netip.Addr{}, false
	}

	// Try bare IP first (handles IPv4 and unbracketed IPv6 like "::1").
	if addr, err := netip.ParseAddr(s); err == nil {
		return addr.Unmap(), true
	}

	// Try IP:port or [IPv6]:port.
	if ap, err := netip.ParseAddrPort(s); err == nil {
		return ap.Addr().Unmap(), true
	}

	// Handle bracketed IPv6 without port like "[::1]" or zone/host:port via SplitHostPort.
	if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
		if addr, err := netip.ParseAddr(s[1 : len(s)-1]); err == nil {
			return addr.Unmap(), true
		}
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		if addr, err := netip.ParseAddr(host); err == nil {
			return addr.Unmap(), true
		}
	}

	return netip.Addr{}, false
}

func isTrusted(ip netip.Addr, trusted []netip.Prefix) bool {
	for _, p := range trusted {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}
