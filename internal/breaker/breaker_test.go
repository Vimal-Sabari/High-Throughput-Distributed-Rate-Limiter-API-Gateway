package breaker_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
)

func TestConfigValidationAndEquality(t *testing.T) {
	def := breaker.DefaultConfig()
	if err := def.Validate(); err != nil {
		t.Fatalf("DefaultConfig().Validate(): %v", err)
	}
	if !def.Equal(breaker.DefaultConfig()) {
		t.Fatal("DefaultConfig should equal copy")
	}

	def2 := def
	def2.FailureStatuses = []int{504, 502, 503}
	if !def.Equal(def2) {
		t.Fatal("Equal should ignore FailureStatuses order")
	}
	def2.MinRequests++
	if def.Equal(def2) {
		t.Fatal("Equal should detect MinRequests difference")
	}

	bad := []func(*breaker.Config){
		func(c *breaker.Config) { c.Window = 0 },
		func(c *breaker.Config) { c.MinRequests = 0 },
		func(c *breaker.Config) { c.FailureRatio = 0 },
		func(c *breaker.Config) { c.FailureRatio = 1.1 },
		func(c *breaker.Config) { c.OpenTimeout = 0 },
		func(c *breaker.Config) { c.MaxOpenTimeout = c.OpenTimeout - time.Second },
		func(c *breaker.Config) { c.HalfOpenMaxRequests = 0 },
		func(c *breaker.Config) { c.HalfOpenSuccesses = 0 },
		func(c *breaker.Config) { c.FailureStatuses = []int{99} },
	}
	for i, mutate := range bad {
		cfg := breaker.DefaultConfig()
		mutate(&cfg)
		if err := cfg.Validate(); err == nil {
			t.Errorf("case %d: expected validation error, got nil", i)
		}
	}
}

func TestBreakerStateMachineTransitionsAndBounds(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var b *breaker.Breaker
	var transitions []string
	cfg := breaker.Config{
		Enabled:             true,
		Window:              10 * time.Second,
		MinRequests:         10,
		FailureRatio:        0.5,
		OpenTimeout:         5 * time.Second,
		MaxOpenTimeout:      20 * time.Second,
		HalfOpenMaxRequests: 1,
		HalfOpenSuccesses:   2,
		FailureStatuses:     []int{502, 503, 504},
		Now:                 nowFn,
		OnStateChange: func(from, to breaker.State, reason string) {
			// Deadlock test: safe to query breaker methods inside callback.
			_ = b.State()
			_ = b.Stats()
			_ = b.RetryIn(nowFn())
			transitions = append(transitions, from.String()+"->"+to.String()+":"+reason)
		},
	}
	var err error
	b, err = breaker.New(cfg)
	if err != nil {
		t.Fatalf("breaker.New: %v", err)
	}

	// 1. Stays Closed below MinRequests even at 100% failures.
	for i := 0; i < 9; i++ {
		p, ok := b.Allow()
		if !ok {
			t.Fatalf("below MinRequests rejected at %d", i)
		}
		p.Done(breaker.OutcomeFailure)
	}
	if b.State() != breaker.StateClosed {
		t.Fatalf("state=%v below MinRequests, want Closed", b.State())
	}

	// Double Done is a no-op; old failures age out when window rolls.
	advance(11 * time.Second)
	pRoll, ok := b.Allow()
	if !ok {
		t.Fatal("expected Allow after window rolled")
	}
	pRoll.Done(breaker.OutcomeFailure)
	pRoll.Done(breaker.OutcomeFailure) // second call must not count twice
	if b.State() != breaker.StateClosed {
		t.Fatalf("state=%v after old failures expired, want Closed", b.State())
	}

	// Acquire a stale Closed permit now before tripping.
	staleClosed, ok := b.Allow()
	if !ok {
		t.Fatal("expected staleClosed Allow")
	}

	// Trip at MinRequests=10 with ratio 0.5 (5 successes, 5 failures).
	for i := 0; i < 5; i++ {
		p, _ := b.Allow()
		p.Done(breaker.OutcomeSuccess)
	}
	for i := 0; i < 5; i++ {
		p, _ := b.Allow()
		p.Done(breaker.OutcomeFailure)
	}
	if b.State() != breaker.StateOpen {
		t.Fatalf("state=%v after 50%% failures on 10 reqs, want Open", b.State())
	}

	// Open rejects until OpenTimeout elapses; RetryIn tracks remaining time.
	if got := b.RetryIn(nowFn()); got != 5*time.Second {
		t.Fatalf("RetryIn = %v, want 5s", got)
	}
	if _, ok := b.Allow(); ok {
		t.Fatal("expected Open Allow=false")
	}
	advance(5*time.Second - time.Millisecond)
	if _, ok := b.Allow(); ok {
		t.Fatal("expected Open Allow=false 1ms before timeout")
	}

	// Exactly at OpenTimeout, next Allow transitions Open->HalfOpen and acquires probe permit.
	advance(time.Millisecond)
	probe1, ok := b.Allow()
	if !ok || b.State() != breaker.StateHalfOpen {
		t.Fatalf("at OpenTimeout ok=%v state=%v, want true/HalfOpen", ok, b.State())
	}
	// Concurrent second Allow rejected while HalfOpenMaxRequests=1 in flight.
	if _, ok := b.Allow(); ok {
		t.Fatal("second concurrent HalfOpen Allow should fail")
	}
	// Stale permit from Closed generation must not disrupt HalfOpen!
	staleClosed.Done(breaker.OutcomeFailure)
	if b.State() != breaker.StateHalfOpen {
		t.Fatalf("stale Closed permit altered HalfOpen state to %v", b.State())
	}

	// OutcomeIgnore releases HalfOpen slot without counting.
	probe1.Done(breaker.OutcomeIgnore)
	probe2, ok := b.Allow()
	if !ok || b.State() != breaker.StateHalfOpen {
		t.Fatalf("after OutcomeIgnore expected fresh HalfOpen probe, ok=%v state=%v", ok, b.State())
	}

	// Failure in HalfOpen re-opens and doubles OpenTimeout (5s -> 10s).
	probe2.Done(breaker.OutcomeFailure)
	if b.State() != breaker.StateOpen || b.RetryIn(nowFn()) != 10*time.Second {
		t.Fatalf("after HalfOpen failure state=%v RetryIn=%v, want Open / 10s", b.State(), b.RetryIn(nowFn()))
	}

	// Advance 10s, fail again -> caps at MaxOpenTimeout (10s -> 20s -> 20s).
	advance(10 * time.Second)
	pCap, _ := b.Allow()
	pCap.Done(breaker.OutcomeFailure)
	if b.RetryIn(nowFn()) != 20*time.Second {
		t.Fatalf("doubled RetryIn=%v, want 20s", b.RetryIn(nowFn()))
	}
	advance(20 * time.Second)
	pCap2, _ := b.Allow()
	pCap2.Done(breaker.OutcomeFailure)
	if b.RetryIn(nowFn()) != 20*time.Second {
		t.Fatalf("capped RetryIn=%v, want 20s", b.RetryIn(nowFn()))
	}

	// Half-open generation expiry (leaked permit whose Done is never called) returns to Open after max(open_timeout, 30s).
	advance(20 * time.Second)
	leaked, ok := b.Allow()
	if !ok || b.State() != breaker.StateHalfOpen {
		t.Fatalf("expected HalfOpen probe, ok=%v state=%v", ok, b.State())
	}
	advance(30 * time.Second)
	if _, ok := b.Allow(); ok || b.State() != breaker.StateOpen {
		t.Fatalf("expired HalfOpen generation should re-open and reject, ok=%v state=%v", ok, b.State())
	}
	// Late Done on expired generation must be ignored cleanly.
	leaked.Done(breaker.OutcomeSuccess)

	// Recover with HalfOpenSuccesses=2 consecutive successes -> closes & resets OpenTimeout to base (5s).
	advance(20 * time.Second)
	for s := 0; s < 2; s++ {
		p, ok := b.Allow()
		if !ok {
			t.Fatalf("recovery probe %d denied", s)
		}
		p.Done(breaker.OutcomeSuccess)
	}
	if b.State() != breaker.StateClosed {
		t.Fatalf("expected Closed after 2 successes, got %v", b.State())
	}

	// Trip again and verify OpenTimeout reset back to base 5s.
	for i := 0; i < 10; i++ {
		p, _ := b.Allow()
		p.Done(breaker.OutcomeFailure)
	}
	if b.State() != breaker.StateOpen || b.RetryIn(nowFn()) != 5*time.Second {
		t.Fatalf("after close+re-trip RetryIn=%v, want base 5s", b.RetryIn(nowFn()))
	}
	if len(transitions) == 0 || b.Stats().Trips < 2 || b.Stats().Rejections == 0 {
		t.Fatalf("unexpected stats/transitions: stats=%+v transitions=%v", b.Stats(), transitions)
	}
}

func TestBreakerHalfOpenConcurrency100Goroutines(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	b, err := breaker.New(breaker.Config{
		Enabled:             true,
		Window:              10 * time.Second,
		MinRequests:         2,
		FailureRatio:        0.5,
		OpenTimeout:         time.Second,
		MaxOpenTimeout:      10 * time.Second,
		HalfOpenMaxRequests: 3,
		HalfOpenSuccesses:   3,
		Now:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 2; i++ {
		p, _ := b.Allow()
		p.Done(breaker.OutcomeFailure)
	}
	now = now.Add(time.Second)

	const goroutines = 100
	var admitted atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	permits := make(chan breaker.Permit, goroutines)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if p, ok := b.Allow(); ok {
				admitted.Add(1)
				permits <- p
			}
		}()
	}
	close(start)
	wg.Wait()
	close(permits)

	if admitted.Load() != 3 {
		t.Fatalf("HalfOpen admitted %d goroutines, want exact HalfOpenMaxRequests=3", admitted.Load())
	}
	for p := range permits {
		p.Done(breaker.OutcomeSuccess)
	}
	if b.State() != breaker.StateClosed {
		t.Fatalf("expected Closed after 3 HalfOpen successes, got %v", b.State())
	}
}

func TestBreakerClosedFastPathZeroAllocs(t *testing.T) {
	b, err := breaker.New(breaker.DefaultConfig())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		p, ok := b.Allow()
		if !ok {
			t.Fatal("expected Allow=true")
		}
		p.Done(breaker.OutcomeSuccess)
	})
	if allocs != 0 {
		t.Fatalf("Closed Allow+Done allocs = %v, want 0", allocs)
	}
}
