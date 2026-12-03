// Package policy models rate-limit policies, API-key bindings, client identification,
// and per-snapshot limiter registries.
package policy

import (
	"encoding/hex"
	"fmt"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
)

const (
	// AlgorithmTokenBucket selects the token-bucket rate limiter.
	AlgorithmTokenBucket = "token_bucket"
	// AlgorithmSlidingWindow selects the sliding-window-log rate limiter.
	AlgorithmSlidingWindow = "sliding_window"
)

// Policy is a comparable, immutable rate-limiting policy definition.
// Because all fields are comparable values, policy equality checks during hot reload
// can determine directly whether an existing limiter instance can be preserved.
type Policy struct {
	ID          string
	Algorithm   string
	Limit       int
	Per         time.Duration
	Burst       int
	Window      time.Duration
	FailureMode string
}

// APIKeyEntry maps a SHA-256 API key digest to a policy ID and human-readable log label.
type APIKeyEntry struct {
	KeySHA256  [32]byte
	PolicyID   string
	Label      string
	ClientHash string
}

// ParsePolicy converts a validated config.PolicyConfig into a typed Policy.
func ParsePolicy(pc config.PolicyConfig) (Policy, error) {
	failureMode := pc.FailureMode
	if failureMode == "" {
		failureMode = config.FailureModeFailClosed
	}
	p := Policy{
		ID:          pc.ID,
		Algorithm:   pc.Algorithm,
		Limit:       pc.Limit,
		Burst:       pc.Burst,
		FailureMode: failureMode,
	}

	switch pc.Algorithm {
	case AlgorithmTokenBucket:
		d, err := time.ParseDuration(pc.Per)
		if err != nil {
			return Policy{}, fmt.Errorf("policy %q: parse per %q: %w", pc.ID, pc.Per, err)
		}
		p.Per = d
	case AlgorithmSlidingWindow:
		d, err := time.ParseDuration(pc.Window)
		if err != nil {
			return Policy{}, fmt.Errorf("policy %q: parse window %q: %w", pc.ID, pc.Window, err)
		}
		p.Window = d
	default:
		return Policy{}, fmt.Errorf("policy %q: unknown algorithm %q", pc.ID, pc.Algorithm)
	}

	return p, nil
}

// ParseAPIKey decodes a validated config.APIKeyConfig into an APIKeyEntry.
func ParseAPIKey(ak config.APIKeyConfig) (APIKeyEntry, error) {
	raw, err := hex.DecodeString(ak.KeySHA256)
	if err != nil || len(raw) != 32 {
		return APIKeyEntry{}, fmt.Errorf("api_key %q: invalid key_sha256", ak.Label)
	}
	var sum [32]byte
	copy(sum[:], raw)
	return APIKeyEntry{
		KeySHA256:  sum,
		PolicyID:   ak.Policy,
		Label:      ak.Label,
		ClientHash: (ClientID{Type: ClientTypeKey, ID: ak.Label}).Hash(),
	}, nil
}
