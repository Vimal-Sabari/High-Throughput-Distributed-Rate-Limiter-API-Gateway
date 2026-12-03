package policy_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
)

func sha256Hex(raw string) string {
	s := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(s[:])
}

func TestIdentifyClient(t *testing.T) {
	secret := "acme-secret-token"
	hash := sha256Hex(secret)
	entry, err := policy.ParseAPIKey(config.APIKeyConfig{
		KeySHA256: hash,
		Policy:    "pro",
		Label:     "acme-prod",
	})
	if err != nil {
		t.Fatalf("ParseAPIKey error: %v", err)
	}
	apiKeys := map[[32]byte]policy.APIKeyEntry{
		entry.KeySHA256: entry,
	}

	t.Run("valid API key uses key policy not route default", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, "http://gw/", nil)
		req.RemoteAddr = "203.0.113.10:1234"
		req.Header.Set("X-API-Key", secret)

		c, limit, err := policy.Identify(req, "free", apiKeys, nil)
		if err != nil || !limit {
			t.Fatalf("Identify = (%+v, %v, %v), want limited=true nil err", c, limit, err)
		}
		if c.ClientID.Type != "key" || c.PolicyID != "pro" || c.Label != "acme-prod" {
			t.Fatalf("unexpected IdentifiedClient: %+v", c)
		}
		if len(c.Hash) != 32 || strings.Contains(c.Hash, secret) {
			t.Fatalf("unexpected ClientID hash: %q", c.Hash)
		}
		if entry.ClientHash == "" || c.Hash != entry.ClientHash || c.Hash != c.ClientID.Hash() {
			t.Fatalf("ClientHash mismatch: got %q, entry %q, computed %q", c.Hash, entry.ClientHash, c.ClientID.Hash())
		}
	})

	t.Run("unknown API key returns ErrInvalidAPIKey without IP fallback", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, "http://gw/", nil)
		req.RemoteAddr = "203.0.113.10:1234"
		req.Header.Set("X-API-Key", "wrong-key")

		_, _, err := policy.Identify(req, "free", apiKeys, nil)
		if !errors.Is(err, policy.ErrInvalidAPIKey) {
			t.Fatalf("expected ErrInvalidAPIKey, got %v", err)
		}
	})

	t.Run("empty or oversized API key returns ErrInvalidAPIKey", func(t *testing.T) {
		for _, bad := range []string{"", strings.Repeat("x", 257)} {
			req, _ := http.NewRequest(http.MethodGet, "http://gw/", nil)
			req.Header.Set("X-API-Key", bad)
			if _, _, err := policy.Identify(req, "free", apiKeys, nil); !errors.Is(err, policy.ErrInvalidAPIKey) {
				t.Errorf("key len=%d expected ErrInvalidAPIKey, got %v", len(bad), err)
			}
		}
	})

	t.Run("no API key uses IP policy when route has default policy", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, "http://gw/", nil)
		req.RemoteAddr = "203.0.113.10:1234"

		c, limit, err := policy.Identify(req, "free", apiKeys, nil)
		if err != nil || !limit {
			t.Fatalf("Identify = (%+v, %v, %v)", c, limit, err)
		}
		if c.ClientID.Type != "ip" || c.ClientID.ID != "203.0.113.10" || c.PolicyID != "free" {
			t.Fatalf("unexpected IdentifiedClient: %+v", c)
		}
	})

	t.Run("no API key and no route policy skips rate limiting", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, "http://gw/", nil)
		req.RemoteAddr = "203.0.113.10:1234"

		_, limit, err := policy.Identify(req, "", apiKeys, nil)
		if err != nil || limit {
			t.Fatalf("expected unlimited (false, nil), got (%v, %v)", limit, err)
		}
	})
}

func TestRegistryReuseAndResetOnReload(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	cfg1 := config.RoutesConfig{
		Pools: []config.PoolConfig{{Name: "p", Instances: []config.InstanceConfig{{URL: "http://localhost:9001"}}}},
		Policies: []config.PolicyConfig{
			{ID: "unchanged", Algorithm: "token_bucket", Limit: 10, Per: "1m", Burst: 2},
			{ID: "changed", Algorithm: "token_bucket", Limit: 10, Per: "1m", Burst: 2},
		},
		Routes: []config.RouteConfig{{ID: "r", PathPrefix: "/", Pool: "p", Policy: "unchanged"}},
	}

	reg1, err := policy.BuildRegistry(cfg1, 1000, nil, clk)
	if err != nil {
		t.Fatalf("BuildRegistry(1) error: %v", err)
	}
	defer reg1.CloseAll()

	ctx := context.Background()
	lUnchanged1, _ := reg1.Limiter("unchanged")
	lChanged1, _ := reg1.Limiter("changed")

	// Drain 2 burst tokens on both policies.
	_, _ = lUnchanged1.Allow(ctx, "client")
	_, _ = lUnchanged1.Allow(ctx, "client")
	_, _ = lChanged1.Allow(ctx, "client")
	_, _ = lChanged1.Allow(ctx, "client")

	// Reload: "unchanged" keeps exact config, "changed" changes Burst 2 -> 3.
	cfg2 := config.RoutesConfig{
		Pools: cfg1.Pools,
		Policies: []config.PolicyConfig{
			{ID: "unchanged", Algorithm: "token_bucket", Limit: 10, Per: "1m", Burst: 2},
			{ID: "changed", Algorithm: "token_bucket", Limit: 10, Per: "1m", Burst: 3},
		},
		Routes: cfg1.Routes,
	}

	reg2, err := policy.BuildRegistry(cfg2, 1000, reg1, clk)
	if err != nil {
		t.Fatalf("BuildRegistry(2) error: %v", err)
	}
	defer reg2.CloseAll()
	reg1.CloseUnused(reg2)

	lUnchanged2, _ := reg2.Limiter("unchanged")
	lChanged2, _ := reg2.Limiter("changed")

	// Unchanged policy must preserve exhausted state -> 3rd call denied!
	if d, _ := lUnchanged2.Allow(ctx, "client"); d.Allowed {
		t.Fatal("expected unchanged policy limiter to preserve exhausted state across reload")
	}

	// Changed policy gets fresh limiter -> full Burst=3 allowed!
	if d, _ := lChanged2.Allow(ctx, "client"); !d.Allowed || d.Remaining != 2 {
		t.Fatalf("expected changed policy limiter to reset with Burst=3, got %+v", d)
	}
}
