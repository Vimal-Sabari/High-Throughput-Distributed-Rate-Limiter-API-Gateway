package upstream_test

import (
	"net/url"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

func mustInstances(t *testing.T, urls ...string) []*upstream.Instance {
	t.Helper()
	out := make([]*upstream.Instance, 0, len(urls))
	for _, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q) error: %v", raw, err)
		}
		out = append(out, upstream.NewInstance(u))
	}
	return out
}

func TestBalancerRoundRobinAndHealthFiltering(t *testing.T) {
	t.Run("even distribution across 3 healthy instances for 3000 sequential picks", func(t *testing.T) {
		insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003")
		b := upstream.NewBalancer(insts)

		counts := make(map[*upstream.Instance]int, 3)
		for i := 0; i < 3000; i++ {
			got := b.Pick()
			if got == nil {
				t.Fatalf("pick %d returned nil", i)
			}
			counts[got]++
		}

		for idx, inst := range insts {
			if counts[inst] != 1000 {
				t.Errorf("instance[%d] got %d picks, want exactly 1000", idx, counts[inst])
			}
		}
	})

	t.Run("skips unhealthy instances", func(t *testing.T) {
		insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003")
		insts[1].SetHealthy(false)
		b := upstream.NewBalancer(insts)

		counts := make(map[*upstream.Instance]int, 3)
		for i := 0; i < 100; i++ {
			got := b.Pick()
			if got == nil {
				t.Fatal("unexpected nil pick")
			}
			counts[got]++
		}
		if counts[insts[1]] != 0 {
			t.Errorf("unhealthy instance received %d picks, want 0", counts[insts[1]])
		}
		if counts[insts[0]] == 0 || counts[insts[2]] == 0 || counts[insts[0]]+counts[insts[2]] != 100 {
			t.Errorf("expected all 100 picks across healthy instances, got %d and %d", counts[insts[0]], counts[insts[2]])
		}
	})

	t.Run("one healthy receives everything", func(t *testing.T) {
		insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003")
		insts[0].SetHealthy(false)
		insts[2].SetHealthy(false)
		b := upstream.NewBalancer(insts)

		for i := 0; i < 50; i++ {
			if got := b.Pick(); got != insts[1] {
				t.Fatalf("pick %d = %v, want %v", i, got, insts[1])
			}
		}
	})

	t.Run("all unhealthy returns nil", func(t *testing.T) {
		insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002")
		insts[0].SetHealthy(false)
		insts[1].SetHealthy(false)
		b := upstream.NewBalancer(insts)

		if got := b.Pick(); got != nil {
			t.Fatalf("expected nil when all instances unhealthy, got %v", got)
		}
	})
}

func TestBalancerZeroAllocs(t *testing.T) {
	insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003")
	b := upstream.NewBalancer(insts)

	allocs := testing.AllocsPerRun(200, func() {
		if got := b.Pick(); got == nil {
			t.Fatal("unexpected nil pick")
		}
	})
	if allocs != 0 {
		t.Fatalf("Pick() allocated %.2f times per call, want 0", allocs)
	}
}

func TestBalancerConcurrentPicksEvenUnderRace(t *testing.T) {
	insts := mustInstances(t, "http://127.0.0.1:9001", "http://127.0.0.1:9002", "http://127.0.0.1:9003")
	b := upstream.NewBalancer(insts)

	var counts [3]atomic.Int64
	const workers = 30
	const picksPerWorker = 100

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < picksPerWorker; i++ {
				got := b.Pick()
				for idx, inst := range insts {
					if got == inst {
						counts[idx].Add(1)
						break
					}
				}
			}
		}()
	}
	wg.Wait()

	total := int64(workers * picksPerWorker)
	var sum int64
	for i := range counts {
		c := counts[i].Load()
		sum += c
		// Because each goroutine calls counter.Add(1) before scanning, picks remain exact/near-exact.
		if c < 950 || c > 1050 {
			t.Errorf("instance[%d] concurrent count = %d, expected ~1000", i, c)
		}
	}
	if sum != total {
		t.Fatalf("total picks = %d, want %d", sum, total)
	}
}
