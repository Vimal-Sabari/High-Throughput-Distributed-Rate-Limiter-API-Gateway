package overload_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
)

type fakeTimer struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func (f *fakeTimer) C() <-chan time.Time { return f.ch }
func (f *fakeTimer) Stop() bool          { return f.stopped.CompareAndSwap(false, true) }

func TestLimiterConfigValidationAndUnlimited(t *testing.T) {
	if _, err := overload.New(overload.Config{MaxConcurrent: -1}); err == nil {
		t.Fatal("expected error for negative max_concurrent")
	}
	if _, err := overload.New(overload.Config{QueueSize: -1}); err == nil {
		t.Fatal("expected error for negative queue_size")
	}
	if _, err := overload.New(overload.Config{QueueSize: 1, QueueTimeout: 0}); err == nil {
		t.Fatal("expected error when queue_size > 0 and queue_timeout <= 0")
	}

	lim, err := overload.New(overload.Config{MaxConcurrent: 0})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var permits []overload.Permit
	for i := 0; i < 20; i++ {
		p, err := lim.Acquire(context.Background())
		if err != nil {
			t.Fatalf("unlimited Acquire %d failed: %v", i, err)
		}
		permits = append(permits, p)
	}
	st := lim.Stats()
	if st.InFlight != 20 || st.Peak != 20 || st.Shed != 0 {
		t.Fatalf("unexpected unlimited stats: %+v", st)
	}
	for i := range permits {
		permits[i].Release()
		permits[i].Release()
	}
	if st := lim.Stats(); st.InFlight != 0 || st.Peak != 20 {
		t.Fatalf("unexpected post-release stats: %+v", st)
	}
}

func TestLimiterImmediateShedAndIdempotentRelease(t *testing.T) {
	lim, err := overload.New(overload.Config{MaxConcurrent: 3})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	ctx := context.Background()

	p1, err := lim.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire 1 error: %v", err)
	}
	p2, err := lim.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire 2 error: %v", err)
	}
	p3, err := lim.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire 3 error: %v", err)
	}

	if _, err := lim.Acquire(ctx); !errors.Is(err, overload.ErrShed) {
		t.Fatalf("Acquire 4 got %v, want ErrShed", err)
	}

	// Idempotent Release on p1 must free only ONE slot.
	p1.Release()
	p1.Release()

	p4, err := lim.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire after release failed: %v", err)
	}
	if _, err := lim.Acquire(ctx); !errors.Is(err, overload.ErrShed) {
		t.Fatalf("expected 5th concurrent Acquire to shed after single slot freed, got %v", err)
	}

	p2.Release()
	p3.Release()
	p4.Release()

	st := lim.Stats()
	if st.InFlight != 0 || st.Peak != 3 || st.Shed != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestLimiterQueueAdmitFullTimeoutAndCancel(t *testing.T) {
	var createdMu sync.Mutex
	var timers []*fakeTimer
	timerCreated := make(chan struct{}, 16)

	lim, err := overload.New(overload.Config{
		MaxConcurrent: 1,
		QueueSize:     2,
		QueueTimeout:  time.Second,
		NewTimer: func(time.Duration) overload.Timer {
			ft := &fakeTimer{ch: make(chan time.Time, 1)}
			createdMu.Lock()
			timers = append(timers, ft)
			createdMu.Unlock()
			timerCreated <- struct{}{}
			return ft
		},
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}

	// Hold the single active slot.
	holder, err := lim.Acquire(context.Background())
	if err != nil {
		t.Fatalf("holder Acquire failed: %v", err)
	}

	// Waiter 1 (will succeed when holder releases)
	w1Res := make(chan overload.Permit, 1)
	w1Err := make(chan error, 1)
	go func() {
		p, err := lim.Acquire(context.Background())
		if err != nil {
			w1Err <- err
			return
		}
		w1Res <- p
	}()
	<-timerCreated

	// Waiter 2 (will be canceled cleanly in queue)
	ctx2, cancel2 := context.WithCancel(context.Background())
	w2Err := make(chan error, 1)
	go func() {
		_, err := lim.Acquire(ctx2)
		w2Err <- err
	}()
	<-timerCreated

	// Queue is now full (cap 2): 3rd waiter is rejected IMMEDIATELY with ErrShed without blocking.
	if _, err := lim.Acquire(context.Background()); !errors.Is(err, overload.ErrShed) {
		t.Fatalf("queue-full Acquire got %v, want ErrShed", err)
	}

	// Cancel waiter 2 -> leaves queue at once, releases nothing it never held.
	cancel2()
	if err := <-w2Err; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter got %v, want context.Canceled", err)
	}

	// Enqueue waiter 3 (slot in queue freed by w2's cancel) and fire its injected timer -> ErrQueueTimeout.
	w3Err := make(chan error, 1)
	go func() {
		_, err := lim.Acquire(context.Background())
		w3Err <- err
	}()
	<-timerCreated

	createdMu.Lock()
	ft3 := timers[2]
	createdMu.Unlock()
	ft3.ch <- time.Now()
	if err := <-w3Err; !errors.Is(err, overload.ErrQueueTimeout) {
		t.Fatalf("timed-out waiter got %v, want ErrQueueTimeout", err)
	}

	// Now release holder -> waiter 1 acquires the slot.
	holder.Release()
	select {
	case p := <-w1Res:
		p.Release()
	case err := <-w1Err:
		t.Fatalf("waiter 1 failed unexpectedly: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for waiter 1 handoff")
	}

	st := lim.Stats()
	if st.InFlight != 0 || st.Queued != 0 || st.Shed != 1 || st.QueueTimeouts != 1 || st.CanceledInQueue != 1 {
		t.Fatalf("unexpected stats after queue operations: %+v", st)
	}
}

func TestLimiterReleaseOnPanic(t *testing.T) {
	lim, _ := overload.New(overload.Config{MaxConcurrent: 1})
	func() {
		defer func() { _ = recover() }()
		p, err := lim.Acquire(context.Background())
		if err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
		defer p.Release()
		panic("boom")
	}()

	p2, err := lim.Acquire(context.Background())
	if err != nil {
		t.Fatalf("expected slot freed after panic, got %v", err)
	}
	p2.Release()
	if st := lim.Stats(); st.InFlight != 0 {
		t.Fatalf("InFlight = %d, want 0", st.InFlight)
	}
}

func TestLimiterHammerConcurrencyLimit(t *testing.T) {
	const (
		limit      = 10
		goroutines = 200
		iters      = 25
	)
	lim, err := overload.New(overload.Config{
		MaxConcurrent: limit,
		QueueSize:     20,
		QueueTimeout:  50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}

	var active atomic.Int64
	var observedMax atomic.Int64
	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				p, err := lim.Acquire(context.Background())
				if err != nil {
					if !errors.Is(err, overload.ErrShed) && !errors.Is(err, overload.ErrQueueTimeout) {
						t.Errorf("unexpected error: %v", err)
					}
					continue
				}
				func() {
					defer p.Release()
					cur := active.Add(1)
					for {
						prev := observedMax.Load()
						if cur <= prev || observedMax.CompareAndSwap(prev, cur) {
							break
						}
					}
					if cur > limit {
						t.Errorf("active concurrency %d exceeded limit %d", cur, limit)
					}
					time.Sleep(100 * time.Microsecond)
					active.Add(-1)
				}()
			}
		}()
	}
	wg.Wait()

	st := lim.Stats()
	if st.InFlight != 0 || st.Queued != 0 {
		t.Fatalf("non-zero post-hammer counts: %+v", st)
	}
	if observedMax.Load() > limit {
		t.Fatalf("observedMax %d > %d", observedMax.Load(), limit)
	}
	if st.Peak != observedMax.Load() && st.Peak > limit {
		t.Fatalf("peak %d inconsistent with limit=%d observed=%d", st.Peak, limit, observedMax.Load())
	}
	if st.Peak < observedMax.Load() {
		t.Fatalf("limiter peak %d < observedMax %d", st.Peak, observedMax.Load())
	}
}

func TestLimiterFastPathZeroAllocs(t *testing.T) {
	lim, err := overload.New(overload.Config{MaxConcurrent: 1000})
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	ctx := context.Background()

	allocsDirect := testing.AllocsPerRun(500, func() {
		p, err := lim.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p.Release()
	})
	if allocsDirect != 0 {
		t.Fatalf("direct fast path allocs = %v, want 0", allocsDirect)
	}

	allocsDefer := testing.AllocsPerRun(500, func() {
		p, err := lim.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Release()
	})
	if allocsDefer != 0 {
		t.Fatalf("defer fast path allocs = %v, want 0", allocsDefer)
	}
}
