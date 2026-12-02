package redisstore_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func TestNewKeyBuilderValidation(t *testing.T) {
	valid := []struct {
		prefix   string
		policyID string
		algo     redisstore.Algo
	}{
		{"rl", "free", redisstore.AlgoTokenBucket},
		{"gw_prod-1", "pro_tier-2", redisstore.AlgoSlidingWindow},
		{strings.Repeat("a", 32), strings.Repeat("b", 64), redisstore.AlgoTokenBucket},
	}
	for _, tc := range valid {
		if _, err := redisstore.NewKeyBuilder(tc.prefix, tc.policyID, tc.algo); err != nil {
			t.Fatalf("NewKeyBuilder(%q, %q, %q) unexpected error: %v", tc.prefix, tc.policyID, tc.algo, err)
		}
	}

	invalid := []struct {
		name     string
		prefix   string
		policyID string
		algo     redisstore.Algo
	}{
		{"empty prefix", "", "free", redisstore.AlgoTokenBucket},
		{"prefix colon", "rl:v1", "free", redisstore.AlgoTokenBucket},
		{"prefix brace", "rl{a}", "free", redisstore.AlgoTokenBucket},
		{"prefix upper", "RL", "free", redisstore.AlgoTokenBucket},
		{"prefix too long", strings.Repeat("a", 33), "free", redisstore.AlgoTokenBucket},
		{"empty policy", "rl", "", redisstore.AlgoTokenBucket},
		{"policy leading dash", "rl", "-free", redisstore.AlgoTokenBucket},
		{"policy colon", "rl", "free:tier", redisstore.AlgoTokenBucket},
		{"policy brace", "rl", "{free}", redisstore.AlgoTokenBucket},
		{"policy too long", "rl", strings.Repeat("a", 65), redisstore.AlgoTokenBucket},
		{"invalid algo", "rl", "free", redisstore.Algo("lease")},
		{"empty algo", "rl", "free", redisstore.Algo("")},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := redisstore.NewKeyBuilder(tc.prefix, tc.policyID, tc.algo)
			if err == nil {
				t.Fatalf("NewKeyBuilder(%q, %q, %q) expected error, got nil", tc.prefix, tc.policyID, tc.algo)
			}
			if !errors.Is(err, redisstore.ErrInvalidKeyComponent) {
				t.Errorf("error %v should wrap ErrInvalidKeyComponent", err)
			}
		})
	}
}

func TestKeyBuilderFormatAndSafety(t *testing.T) {
	b, err := redisstore.NewKeyBuilder("rl", "free-tier", redisstore.AlgoTokenBucket)
	if err != nil {
		t.Fatalf("NewKeyBuilder: %v", err)
	}

	got, err := b.Key("9f86d081884c7d65")
	if err != nil {
		t.Fatalf("Key: %v", err)
	}
	want := "rl:v1:{9f86d081884c7d65}:free-tier:tb"
	if got != want {
		t.Fatalf("Key() = %q, want %q", got, want)
	}

	// Sliding window shares the exact {clientHash} slot tag for Cluster co-location.
	swl, err := redisstore.NewKeyBuilder("rl", "free-tier", redisstore.AlgoSlidingWindow)
	if err != nil {
		t.Fatalf("NewKeyBuilder swl: %v", err)
	}
	gotSWL, err := swl.Key("9f86d081884c7d65")
	if err != nil {
		t.Fatalf("Key swl: %v", err)
	}
	if gotSWL != "rl:v1:{9f86d081884c7d65}:free-tier:swl" {
		t.Fatalf("swl Key() = %q", gotSWL)
	}

	for _, badHash := range []string{"", "abc:def", "abc{def}", "has space", "line\nbreak", "tab\there", "x\x7fy"} {
		if _, err := b.Key(badHash); err == nil {
			t.Errorf("Key(%q) expected error, got nil", badHash)
		} else if !errors.Is(err, redisstore.ErrInvalidKeyComponent) {
			t.Errorf("Key(%q) error %v should wrap ErrInvalidKeyComponent", badHash, err)
		}
	}

	var nilBuilder *redisstore.KeyBuilder
	if _, err := nilBuilder.Key("abc"); !errors.Is(err, redisstore.ErrInvalidKeyComponent) {
		t.Errorf("nil KeyBuilder.Key error = %v, want ErrInvalidKeyComponent", err)
	}
}

func TestKeyBuilderSingleAllocation(t *testing.T) {
	b, err := redisstore.NewKeyBuilder("rl", "pro", redisstore.AlgoSlidingWindow)
	if err != nil {
		t.Fatalf("NewKeyBuilder: %v", err)
	}
	hash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	allocs := testing.AllocsPerRun(100, func() {
		k, err := b.Key(hash)
		if err != nil || len(k) == 0 {
			t.Fatalf("unexpected result: k=%q err=%v", k, err)
		}
	})
	if allocs > 1 {
		t.Fatalf("Key() allocs = %v, want <= 1", allocs)
	}
}
