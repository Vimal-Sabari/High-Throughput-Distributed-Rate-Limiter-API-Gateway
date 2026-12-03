package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/netip"
	"net/textproto"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/clientip"
)

var canonicalAPIKeyHeader = textproto.CanonicalMIMEHeaderKey(APIKeyHeader)

const (
	// APIKeyHeader is the HTTP header used for API key authentication.
	APIKeyHeader = "X-API-Key"
	// MaxAPIKeyBytes caps accepted X-API-Key header lengths.
	MaxAPIKeyBytes = 256

	// ClientTypeKey identifies a request authenticated via X-API-Key.
	ClientTypeKey = "key"
	// ClientTypeIP identifies an anonymous request limited by client IP.
	ClientTypeIP = "ip"
)

// ErrInvalidAPIKey is returned when X-API-Key is present but empty, oversized, or unknown.
var ErrInvalidAPIKey = errors.New("invalid api key")

// ClientID identifies a rate-limited actor by type ("key" or "ip") and identifier.
type ClientID struct {
	Type string
	ID   string
}

// Hash returns a fixed-length, delimiter-safe, truncated (128-bit) SHA-256 hex digest
// of "<type>:<id>". Raw API keys and raw IPs never appear in limiter keys or Redis keys.
func (c ClientID) Hash() string {
	sum := sha256.Sum256([]byte(c.Type + ":" + c.ID))
	return hex.EncodeToString(sum[:16])
}

// IdentifiedClient holds the resolved policy and hashed limiter key for a request.
type IdentifiedClient struct {
	ClientID ClientID
	Hash     string
	PolicyID string
	Label    string // non-empty only for API-key clients
}

// Identify resolves the client identity and rate-limit policy for r.
//
// Security note on hash-keyed map lookup vs. subtle.ConstantTimeCompare:
// Raw API keys are never stored in memory or compared directly. The inbound key is hashed
// with SHA-256 and looked up in a map keyed by [32]byte digest. Because SHA-256 is
// preimage-resistant and randomizes inputs uniformly across 256 bits, Go map bucket probing
// timing leaks no information about raw key bytes or prefix matches.
//
// Returns (client, true, nil) when the request must be rate-limited,
// (zero, false, nil) when no X-API-Key is present and the route has no default policy,
// or (zero, false, ErrInvalidAPIKey) when X-API-Key is present but invalid (no IP fallback).
func Identify(
	r *http.Request,
	defaultPolicyID string,
	apiKeys map[[32]byte]APIKeyEntry,
	trustedProxies []netip.Prefix,
) (IdentifiedClient, bool, error) {
	if vals := r.Header[canonicalAPIKeyHeader]; len(vals) > 0 {
		if len(vals) > 1 {
			return IdentifiedClient{}, false, ErrInvalidAPIKey
		}
		rawKey := vals[0]
		if len(rawKey) == 0 || len(rawKey) > MaxAPIKeyBytes {
			return IdentifiedClient{}, false, ErrInvalidAPIKey
		}

		var keyBuf [MaxAPIKeyBytes]byte
		n := copy(keyBuf[:], rawKey)
		sum := sha256.Sum256(keyBuf[:n])
		entry, ok := apiKeys[sum]
		if !ok {
			return IdentifiedClient{}, false, ErrInvalidAPIKey
		}

		cid := ClientID{Type: ClientTypeKey, ID: entry.Label}
		hash := entry.ClientHash
		if hash == "" {
			hash = cid.Hash()
		}
		return IdentifiedClient{
			ClientID: cid,
			Hash:     hash,
			PolicyID: entry.PolicyID,
			Label:    entry.Label,
		}, true, nil
	}

	if defaultPolicyID == "" {
		return IdentifiedClient{}, false, nil
	}

	ip := clientip.Extract(r, trustedProxies)
	cid := ClientID{Type: ClientTypeIP, ID: ip}
	return IdentifiedClient{
		ClientID: cid,
		Hash:     cid.Hash(),
		PolicyID: defaultPolicyID,
	}, true, nil
}
