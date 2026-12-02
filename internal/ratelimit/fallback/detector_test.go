package fallback_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func TestDetectorThresholdsResetCanceledAndSeeded(t *testing.T) {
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

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	d, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 3,
		ProbeInterval:    time.Second,
		ProbeMaxInterval: 8 * time.Second,
		InstanceID:       "gw-det-1",
		Logger:           logger,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}

	// KindCanceled never counts toward threshold.
	for i := 0; i < 10; i++ {
		d.Report(context.Canceled, false)
		d.Report(fmt.Errorf("wrapped: %w", context.Canceled), false)
	}
	if d.State() != fallback.StateHealthy || d.Stats().ConsecutiveFailures != 0 {
		t.Fatalf("canceled calls modified detector: %+v", d.Stats())
	}

	// N-1 failures do not trip; success resets counter.
	d.Report(context.DeadlineExceeded, false)
	d.Report(redisstore.ErrUnexpectedReply, false)
	if d.State() != fallback.StateHealthy || d.Stats().ConsecutiveFailures != 2 {
		t.Fatalf("expected 2 failures still Healthy, got %+v", d.Stats())
	}
	d.Report(nil, false)
	if d.Stats().ConsecutiveFailures != 0 {
		t.Fatalf("success did not reset consecutive failures: %+v", d.Stats())
	}

	// N consecutive failures trip Healthy -> Degraded and schedule first probe at now + 1s.
	for i := 0; i < 3; i++ {
		d.Report(redisstore.ErrUnexpectedReply, false)
	}
	st := d.Stats()
	if st.State != fallback.StateDegraded || st.TransitionsToDegraded != 1 || st.ConsecutiveFailures != 3 {
		t.Fatalf("expected Degraded after 3 failures, got %+v", st)
	}
	if d.Admit(nowFn()) != fallback.Skip {
		t.Fatal("expected Skip immediately after trip")
	}

	// Probe interval backoff doubles up to max (1s -> 2s -> 4s -> 8s -> 8s).
	expectedIntervals := []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		8 * time.Second,
	}
	for i, wait := range expectedIntervals {
		advance(wait - time.Millisecond)
		if act := d.Admit(nowFn()); act != fallback.Skip {
			t.Fatalf("step %d before due: Admit=%v, want Skip", i, act)
		}
		advance(time.Millisecond)
		if act := d.Admit(nowFn()); act != fallback.Probe {
			t.Fatalf("step %d at due: Admit=%v, want Probe", i, act)
		}
		if i == 1 {
			// Verify canceled probe immediately releases the claim so next caller probes without backoff wait!
			d.Report(context.Canceled, true)
			if act := d.Admit(nowFn()); act != fallback.Probe {
				t.Fatalf("after canceled probe expected immediate Probe, got %v", act)
			}
		}
		d.Report(context.DeadlineExceeded, true)
	}

	// Successful probe recovers to Healthy and resets interval back to base (1s).
	advance(8 * time.Second)
	if act := d.Admit(nowFn()); act != fallback.Probe {
		t.Fatalf("recovery probe expected Probe, got %v", act)
	}
	d.Report(nil, true)
	if d.State() != fallback.StateHealthy || d.Stats().TransitionsToHealthy != 1 {
		t.Fatalf("expected Healthy after successful probe, got %+v", d.Stats())
	}

	// Verify transition log lines carry instance and do NOT contain client/key noise.
	logs := logBuf.String()
	if !strings.Contains(logs, `"instance":"gw-det-1"`) ||
		!strings.Contains(logs, "transitioned to degraded") ||
		!strings.Contains(logs, "recovered to healthy") {
		t.Fatalf("unexpected transition logs:\n%s", logs)
	}

	// Seeded Degraded starts Degraded with immediate probe due.
	seeded, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 5,
		ProbeInterval:    time.Second,
		ProbeMaxInterval: 10 * time.Second,
		InitialDegraded:  true,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("seeded NewDetector: %v", err)
	}
	if seeded.State() != fallback.StateDegraded || seeded.Admit(nowFn()) != fallback.Probe {
		t.Fatal("seeded Degraded detector must allow immediate first probe")
	}
}

func TestDetectorProbeSingleFlight64Goroutines(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	d, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 1,
		ProbeInterval:    time.Second,
		ProbeMaxInterval: 10 * time.Second,
		Now:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	d.Report(context.DeadlineExceeded, false)

	due := now.Add(time.Second)
	var probes atomic.Int64
	var skips atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			switch d.Admit(due) {
			case fallback.Probe:
				probes.Add(1)
			case fallback.Skip:
				skips.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if probes.Load() != 1 || skips.Load() != 63 {
		t.Fatalf("single-flight violation: probes=%d skips=%d, want 1 and 63", probes.Load(), skips.Load())
	}
}

func TestDetectorHealthyAdmitZeroAllocs(t *testing.T) {
	d, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 5,
		ProbeInterval:    time.Second,
		ProbeMaxInterval: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	now := time.Now()
	allocs := testing.AllocsPerRun(100, func() {
		if d.Admit(now) != fallback.UseRedis {
			t.Fatal("expected UseRedis")
		}
	})
	if allocs != 0 {
		t.Fatalf("Admit healthy fast path allocs = %v, want 0", allocs)
	}
}

func TestDetectorConcurrentAdmitReportRace(t *testing.T) {
	d, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 2,
		ProbeInterval:    5 * time.Millisecond,
		ProbeMaxInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				act := d.Admit(time.Now())
				switch act {
				case fallback.UseRedis, fallback.Probe:
					if (i+id)%3 == 0 {
						d.Report(context.DeadlineExceeded, act == fallback.Probe)
					} else {
						d.Report(nil, act == fallback.Probe)
					}
				}
				_ = d.Stats()
			}
		}(g)
	}
	wg.Wait()
}
