package redisstore

import (
	"strings"
	"sync"
	"testing"
)

func TestNonceGenConcurrencyAndCrossInstanceUniqueness(t *testing.T) {
	g1, err := newNonceGen()
	if err != nil {
		t.Fatalf("newNonceGen g1: %v", err)
	}
	g2, err := newNonceGen()
	if err != nil {
		t.Fatalf("newNonceGen g2: %v", err)
	}
	if g1.prefix == g2.prefix {
		t.Fatalf("expected distinct random prefixes, both got %s", g1.prefix)
	}

	const workers = 32
	const perWorker = 500
	results := make([][]string, workers*2)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			out := make([]string, perWorker)
			for i := 0; i < perWorker; i++ {
				out[i] = g1.next()
			}
			results[idx] = out
		}(w)
		go func(idx int) {
			defer wg.Done()
			out := make([]string, perWorker)
			for i := 0; i < perWorker; i++ {
				out[i] = g2.next()
			}
			results[idx] = out
		}(workers + w)
	}
	wg.Wait()

	seen := make(map[string]struct{}, workers*2*perWorker)
	for _, batch := range results {
		for _, n := range batch {
			if !strings.Contains(n, "-") || len(n) < 18 {
				t.Fatalf("unexpected nonce format %q", n)
			}
			if _, dup := seen[n]; dup {
				t.Fatalf("duplicate nonce detected: %q", n)
			}
			seen[n] = struct{}{}
		}
	}
}

func TestNonceGenLowAlloc(t *testing.T) {
	g, err := newNonceGen()
	if err != nil {
		t.Fatalf("newNonceGen: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		s := g.next()
		if len(s) == 0 {
			t.Fatal("empty nonce")
		}
	})
	if allocs > 1 {
		t.Fatalf("next() allocs = %v, want <= 1", allocs)
	}
}
