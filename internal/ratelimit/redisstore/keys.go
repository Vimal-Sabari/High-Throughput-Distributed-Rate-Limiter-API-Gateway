package redisstore

import (
	"errors"
	"fmt"
	"regexp"
)

// Algo identifies the rate-limiting algorithm in Redis keys.
type Algo string

const (
	// AlgoTokenBucket is the Redis key tag for token bucket state.
	AlgoTokenBucket Algo = "tb"
	// AlgoSlidingWindow is the Redis key tag for sliding window log state.
	AlgoSlidingWindow Algo = "swl"
)

var (
	keyPrefixRegexp = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)
	policyIDRegexp  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

	// ErrInvalidKeyComponent indicates an invalid prefix, policy ID, algorithm, or client hash.
	ErrInvalidKeyComponent = errors.New("redisstore: invalid key component")
)

// KeyBuilder constructs collision-safe, Redis-Cluster-friendly keys with a fixed schema:
// <prefix>:v1:{<clientHash>}:<policyID>:<algo>.
//
// All segments are validated at construction time except clientHash, which is checked per call
// so hot-path key construction performs at most one string allocation.
type KeyBuilder struct {
	head string // "<prefix>:v1:{"
	tail string // "}:<policyID>:<algo>"
}

// NewKeyBuilder validates prefix, policyID, and algo and returns a reusable KeyBuilder.
func NewKeyBuilder(prefix, policyID string, algo Algo) (*KeyBuilder, error) {
	if !keyPrefixRegexp.MatchString(prefix) {
		return nil, fmt.Errorf("%w: prefix %q must match ^[a-z0-9][a-z0-9_-]{0,31}$", ErrInvalidKeyComponent, prefix)
	}
	if !policyIDRegexp.MatchString(policyID) {
		return nil, fmt.Errorf("%w: policyID %q must match ^[a-z0-9][a-z0-9_-]{0,63}$", ErrInvalidKeyComponent, policyID)
	}
	switch algo {
	case AlgoTokenBucket, AlgoSlidingWindow:
	default:
		return nil, fmt.Errorf("%w: unsupported algorithm %q", ErrInvalidKeyComponent, algo)
	}

	return &KeyBuilder{
		head: prefix + ":v1:{",
		tail: "}:" + policyID + ":" + string(algo),
	}, nil
}

// Key returns the Redis key for clientHash under this builder's prefix, policy, and algorithm.
// Placing clientHash inside {...} guarantees Redis Cluster hash-slot co-location across policies
// for the same client while remaining safe against delimiter injection.
func (b *KeyBuilder) Key(clientHash string) (string, error) {
	if b == nil {
		return "", fmt.Errorf("%w: nil KeyBuilder", ErrInvalidKeyComponent)
	}
	if err := validateClientHash(clientHash); err != nil {
		return "", err
	}
	return b.head + clientHash + b.tail, nil
}

func validateClientHash(s string) error {
	if len(s) == 0 {
		return fmt.Errorf("%w: clientHash must be non-empty", ErrInvalidKeyComponent)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c <= ' ' || c >= 0x7f || c == ':' || c == '{' || c == '}' {
			return fmt.Errorf("%w: clientHash contains forbidden byte %q", ErrInvalidKeyComponent, c)
		}
	}
	return nil
}
