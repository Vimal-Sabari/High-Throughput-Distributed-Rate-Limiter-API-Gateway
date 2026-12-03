package redisstore_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

type fakeRedisLim struct {
	dec ratelimit.Decision
	err error
}

func (f fakeRedisLim) Allow(context.Context, string) (ratelimit.Decision, error) {
	return f.dec, f.err
}

type recordedRedisOp struct {
	op      string
	outcome string
	dur     time.Duration
}

type spyRedisObs struct {
	mu  sync.Mutex
	ops []recordedRedisOp
}

func (s *spyRedisObs) ObserveRedisOp(op, outcome string, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ops = append(s.ops, recordedRedisOp{op: op, outcome: outcome, dur: d})
}

type fakeRedisProtocolErr string

func (e fakeRedisProtocolErr) Error() string { return string(e) }
func (e fakeRedisProtocolErr) RedisError()   {}

func TestInstrumentedLimiterOutcomesAndNoop(t *testing.T) {
	noop := redisstore.WrapLimiter("tb", fakeRedisLim{}, redisstore.NoopOpObserver{}, nil)
	if _, ok := noop.(fakeRedisLim); !ok {
		t.Fatal("expected WrapLimiter with NoopOpObserver to return inner limiter directly")
	}

	tick := time.Unix(1700000000, 0)
	step := 0
	nowFn := func() time.Time {
		step++
		if step%2 == 0 {
			return tick.Add(7 * time.Millisecond)
		}
		return tick
	}

	cases := []struct {
		name        string
		err         error
		wantOutcome string
	}{
		{"success", nil, "success"},
		{"timeout", context.DeadlineExceeded, "timeout"},
		{"canceled", context.Canceled, "canceled"},
		{"unavailable", &net.OpError{Op: "dial", Err: errors.New("refused")}, "unavailable"},
		{"pool_closed", redis.ErrClosed, "unavailable"},
		{"other", errors.New("arbitrary local error"), "other"},
		{"server", fakeRedisProtocolErr("READONLY You can't write against a read only replica."), "server"},
	}

	obs := &spyRedisObs{}
	for _, tc := range cases {
		wrapped := redisstore.WrapLimiter("swl", fakeRedisLim{dec: ratelimit.Decision{Allowed: tc.err == nil}, err: tc.err}, obs, nowFn)
		_, _ = wrapped.Allow(context.Background(), "key")
	}

	if len(obs.ops) != len(cases) {
		t.Fatalf("recorded %d ops, want %d", len(obs.ops), len(cases))
	}
	for i, tc := range cases {
		if obs.ops[i].op != "swl" || obs.ops[i].outcome != tc.wantOutcome || obs.ops[i].dur != 7*time.Millisecond {
			t.Errorf("case %s got %+v, want outcome=%s dur=7ms", tc.name, obs.ops[i], tc.wantOutcome)
		}
	}
}
