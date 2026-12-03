package fallback_test

import (
	"context"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

type spyOpObs struct {
	calls int
	last  string
}

func (s *spyOpObs) ObserveRedisOp(op, outcome string, _ time.Duration) {
	s.calls++
	s.last = op + ":" + outcome
}

type stubRedisLim struct {
	err error
}

func (s stubRedisLim) Allow(context.Context, string) (ratelimit.Decision, error) {
	if s.err != nil {
		return ratelimit.Decision{}, s.err
	}
	return ratelimit.Decision{Allowed: true, Limit: 10, Remaining: 9, Source: ratelimit.SourceRedis}, nil
}

func TestGuardInstrumentedSkipsRedisMetricsWhenDegraded(t *testing.T) {
	det, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 1,
		ProbeInterval:    time.Hour,
		ProbeMaxInterval: time.Hour,
		InitialDegraded:  false,
	})
	if err != nil {
		t.Fatalf("NewDetector error: %v", err)
	}

	obs := &spyOpObs{}
	inner := stubRedisLim{err: context.DeadlineExceeded}
	primary := redisstore.WrapLimiter("tb", inner, obs, nil)

	g, err := fallback.NewGuard(fallback.GuardConfig{
		Primary:     primary,
		Detector:    det,
		FailureMode: config.FailureModeFailOpen,
	})
	if err != nil {
		t.Fatalf("NewGuard error: %v", err)
	}

	// Call 1 while Healthy -> hits Primary -> records 1 timeout observation and trips Degraded.
	dec1, err := g.Allow(context.Background(), "k1")
	if err != nil || !dec1.Allowed || dec1.Source != ratelimit.SourceFailOpen {
		t.Fatalf("call 1 got dec=%+v err=%v", dec1, err)
	}
	if obs.calls != 1 || obs.last != "tb:timeout" {
		t.Fatalf("after call 1 obs=(%d, %q), want (1, tb:timeout)", obs.calls, obs.last)
	}

	// Calls 2..5 while Degraded (ProbeInterval=1h => Skip!) must NOT invoke Primary or increment obs!
	for i := 0; i < 4; i++ {
		dec, err := g.Allow(context.Background(), "k1")
		if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceFailOpen {
			t.Fatalf("skip call %d got dec=%+v err=%v", i, dec, err)
		}
	}
	if obs.calls != 1 {
		t.Fatalf("expected 0 extra Redis observations during Degraded Skip, got total=%d", obs.calls)
	}
}
