package clientip_test

import (
	"net/http"
	"net/netip"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/clientip"
)

func mustCIDRs(t *testing.T, raw string) []netip.Prefix {
	t.Helper()
	p, err := clientip.ParseTrustedCIDRs(raw)
	if err != nil {
		t.Fatalf("ParseTrustedCIDRs(%q) error: %v", raw, err)
	}
	return p
}

func TestParseTrustedCIDRs(t *testing.T) {
	if p, err := clientip.ParseTrustedCIDRs(""); err != nil || len(p) != 0 {
		t.Fatalf("empty input = (%v, %v), want nil, nil", p, err)
	}
	p := mustCIDRs(t, "10.0.0.0/8, 192.168.1.0/24, ::1/128, ::ffff:172.16.0.0/108")
	if len(p) != 4 {
		t.Fatalf("len = %d, want 4", len(p))
	}
	for _, bad := range []string{"not-a-cidr", "10.0.0.0/8,", "10.0.0.1"} {
		if _, err := clientip.ParseTrustedCIDRs(bad); err == nil {
			t.Errorf("ParseTrustedCIDRs(%q) expected error, got nil", bad)
		}
	}
}

func TestExtractClientIP(t *testing.T) {
	trusted := mustCIDRs(t, "10.0.0.0/8, 127.0.0.1/32, fc00::/7")

	tests := []struct {
		name       string
		remoteAddr string
		xff        []string
		trusted    []netip.Prefix
		want       string
	}{
		{
			name:       "no trusted proxies ignores spoofed XFF",
			remoteAddr: "203.0.113.5:12345",
			xff:        []string{"1.2.3.4, 5.6.7.8"},
			trusted:    nil,
			want:       "203.0.113.5",
		},
		{
			name:       "untrusted remoteAddr ignores XFF even when trusted list configured",
			remoteAddr: "198.51.100.2:4444",
			xff:        []string{"1.2.3.4"},
			trusted:    trusted,
			want:       "198.51.100.2",
		},
		{
			name:       "trusted proxy picks rightmost untrusted ignoring spoofed leftmost",
			remoteAddr: "10.0.0.5:8080",
			xff:        []string{"1.1.1.1, 198.51.100.77, 10.2.3.4"},
			trusted:    trusted,
			want:       "198.51.100.77",
		},
		{
			name:       "multiple XFF header lines walked right to left",
			remoteAddr: "10.0.0.5:8080",
			xff:        []string{"1.1.1.1, 203.0.113.9", "10.1.1.1, 10.1.1.2"},
			trusted:    trusted,
			want:       "203.0.113.9",
		},
		{
			name:       "all entries trusted falls back to RemoteAddr",
			remoteAddr: "10.0.0.5:8080",
			xff:        []string{"127.0.0.1, 10.1.2.3"},
			trusted:    trusted,
			want:       "10.0.0.5",
		},
		{
			name:       "missing XFF from trusted proxy falls back to RemoteAddr",
			remoteAddr: "10.0.0.5:8080",
			xff:        nil,
			trusted:    trusted,
			want:       "10.0.0.5",
		},
		{
			name:       "garbage in XFF falls back safely to RemoteAddr",
			remoteAddr: "10.0.0.5:8080",
			xff:        []string{"1.2.3.4, not_an_ip, 10.1.1.1"},
			trusted:    trusted,
			want:       "10.0.0.5",
		},
		{
			name:       "IPv6 with ports and whitespace",
			remoteAddr: "[fd00::1]:9000",
			xff:        []string{" [2001:db8::42]:5555 , fd00::2 "},
			trusted:    trusted,
			want:       "2001:db8::42",
		},
		{
			name:       "IPv4-mapped IPv6 normalized to IPv4",
			remoteAddr: "[::ffff:10.0.0.9]:5000",
			xff:        []string{"::ffff:203.0.113.88, ::ffff:127.0.0.1"},
			trusted:    trusted,
			want:       "203.0.113.88",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, "http://gateway.test/", nil)
			req.RemoteAddr = tc.remoteAddr
			for _, h := range tc.xff {
				req.Header.Add("X-Forwarded-For", h)
			}
			got := clientip.Extract(req, tc.trusted)
			if got != tc.want {
				t.Fatalf("Extract() = %q, want %q", got, tc.want)
			}
		})
	}
}
