package fallback_test

import (
	"context"
	"errors"
	"net"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/tokenbucket"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/faultproxy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/testutil/redistest"
)

type fakePrimary struct {
	calls atomic.Int64
	fn    func(ctx context.Context, key string) (ratelimit.Decision, error)
}

func (p *fakePrimary) Allow(ctx context.Context, key string) (ratelimit.Decision, error) {
	p.calls.Add(1)
	return p.fn(ctx, key)
}

type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (e fakeRedisErr) RedisError()   {}

type fakeLeaseAcquirer struct {
	calls atomic.Int64
	fn    func(ctx context.Context, key string) (redisstore.LeaseGrant, error)
}

func (a *fakeLeaseAcquirer) Acquire(ctx context.Context, key string) (redisstore.LeaseGrant, error) {
	a.calls.Add(1)
	return a.fn(ctx, key)
}

func TestGuardModesAndOutcomeKinds(t *testing.T) {
	errorKinds := []struct {
		name string
		err  error
	}{
		{"timeout", redisstore.Wrap(context.DeadlineExceeded)},
		{"unavailable", redisstore.Wrap(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused")})},
		{"server", redisstore.Wrap(fakeRedisErr("LOADING Redis is loading the dataset in memory"))},
		{"unexpected_reply", redisstore.ErrUnexpectedReply},
	}

	for _, ek := range errorKinds {
		t.Run("fail_closed/"+ek.name, func(t *testing.T) {
			now := time.Unix(1_700_000_000, 0)
			d, _ := fallback.NewDetector(fallback.DetectorConfig{
				FailureThreshold: 2,
				ProbeInterval:    time.Second,
				ProbeMaxInterval: 4 * time.Second,
				Now:              func() time.Time { return now },
			})
			var retErr error = ek.err
			prim := &fakePrimary{fn: func(ctx context.Context, key string) (ratelimit.Decision, error) {
				if retErr == nil {
					return ratelimit.Decision{Allowed: true, Limit: 5, Remaining: 4, Source: ratelimit.SourceRedis}, nil
				}
				return ratelimit.Decision{}, retErr
			}}
			g, err := fallback.NewGuard(fallback.GuardConfig{
				Primary:     prim,
				Detector:    d,
				FailureMode: config.FailureModeFailClosed,
				Now:         func() time.Time { return now },
			})
			if err != nil {
				t.Fatalf("NewGuard: %v", err)
			}

			// First two calls hit primary and trip detector; even the tripping calls return ErrLimiterUnavailable.
			for i := 0; i < 2; i++ {
				if _, err := g.Allow(context.Background(), "c1"); !errors.Is(err, fallback.ErrLimiterUnavailable) {
					t.Fatalf("call %d err=%v, want ErrLimiterUnavailable", i, err)
				}
			}
			if d.State() != fallback.StateDegraded || prim.calls.Load() != 2 {
				t.Fatalf("state=%v calls=%d", d.State(), prim.calls.Load())
			}

			// While Degraded before probe interval, non-probers NEVER touch primary.
			for i := 0; i < 5; i++ {
				if _, err := g.Allow(context.Background(), "c1"); !errors.Is(err, fallback.ErrLimiterUnavailable) {
					t.Fatalf("skip call %d err=%v, want ErrLimiterUnavailable", i, err)
				}
			}
			if prim.calls.Load() != 2 {
				t.Fatalf("primary called %d times while Skipped, want 2", prim.calls.Load())
			}

			// Context canceled never applies failure policy even under Degraded.
			cctx, cancel := context.WithCancel(context.Background())
			cancel()
			if dec, err := g.Allow(cctx, "c1"); !errors.Is(err, context.Canceled) || dec != (ratelimit.Decision{}) {
				t.Fatalf("canceled Allow got (%+v, %v)", dec, err)
			}

			// After probe interval, one probe recovers cleanly.
			retErr = nil
			now = now.Add(time.Second)
			dec, err := g.Allow(context.Background(), "c1")
			if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceRedis {
				t.Fatalf("recovery got (%+v, %v)", dec, err)
			}
		})

		t.Run("fail_open/"+ek.name, func(t *testing.T) {
			now := time.Unix(1_700_000_000, 0)
			d, _ := fallback.NewDetector(fallback.DetectorConfig{
				FailureThreshold: 1,
				ProbeInterval:    time.Second,
				ProbeMaxInterval: 4 * time.Second,
				Now:              func() time.Time { return now },
			})
			prim := &fakePrimary{fn: func(ctx context.Context, key string) (ratelimit.Decision, error) {
				return ratelimit.Decision{}, ek.err
			}}
			g, _ := fallback.NewGuard(fallback.GuardConfig{
				Primary:     prim,
				Detector:    d,
				FailureMode: config.FailureModeFailOpen,
				Now:         func() time.Time { return now },
			})
			dec, err := g.Allow(context.Background(), "c1")
			if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceFailOpen {
				t.Fatalf("fail_open got (%+v, %v)", dec, err)
			}
			// Canceled ctx returns error without applying fail_open!
			cctx, cancel := context.WithCancel(context.Background())
			cancel()
			if dec, err := g.Allow(cctx, "c1"); !errors.Is(err, context.Canceled) || dec != (ratelimit.Decision{}) {
				t.Fatalf("fail_open canceled got (%+v, %v)", dec, err)
			}
		})
	}

	t.Run("bounded_local_persists_across_outage_episodes_and_err_too_many_keys", func(t *testing.T) {
		clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
		d, _ := fallback.NewDetector(fallback.DetectorConfig{
			FailureThreshold: 1,
			ProbeInterval:    time.Second,
			ProbeMaxInterval: 4 * time.Second,
			Now:              clk.Now,
		})
		var primHealthy atomic.Bool
		prim := &fakePrimary{fn: func(ctx context.Context, key string) (ratelimit.Decision, error) {
			if primHealthy.Load() {
				return ratelimit.Decision{Allowed: true, Limit: 10, Remaining: 9, Source: ratelimit.SourceRedis}, nil
			}
			return ratelimit.Decision{}, context.DeadlineExceeded
		}}
		localLim, err := tokenbucket.New(tokenbucket.Config{
			Rate:    1,
			Per:     time.Hour,
			Burst:   2,
			MaxKeys: 128,
			Clock:   clk,
		})
		if err != nil {
			t.Fatalf("tokenbucket.New: %v", err)
		}
		defer localLim.Close()

		g, _ := fallback.NewGuard(fallback.GuardConfig{
			Primary:     prim,
			Detector:    d,
			FailureMode: config.FailureModeBoundedLocal,
			Local:       localLim,
			Now:         clk.Now,
		})

		// Outage #1: drain both local tokens (burst=2).
		for i := 0; i < 2; i++ {
			dec, err := g.Allow(context.Background(), "client_a")
			if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceLocal {
				t.Fatalf("outage #1 allow %d got (%+v, %v)", i, dec, err)
			}
		}
		// Recover briefly via probe.
		primHealthy.Store(true)
		clk.Advance(time.Second)
		dec, err := g.Allow(context.Background(), "client_a")
		if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceRedis {
			t.Fatalf("recovery got (%+v, %v)", dec, err)
		}

		// Outage #2 shortly after: local bucket MUST remain drained (persisted across flap!).
		primHealthy.Store(false)
		dec2, err := g.Allow(context.Background(), "client_a")
		if err != nil || dec2.Allowed || dec2.Source != ratelimit.SourceLocal {
			t.Fatalf("outage #2 must remain drained: got (%+v, %v)", dec2, err)
		}

		// ErrTooManyKeys from tiny MaxKeys fails closed with ErrLimiterUnavailable.
		tinyLocal, _ := tokenbucket.New(tokenbucket.Config{
			Rate: 1, Per: time.Hour, Burst: 2, MaxKeys: 1, Shards: 1, Clock: clk,
		})
		defer tinyLocal.Close()
		gTiny, _ := fallback.NewGuard(fallback.GuardConfig{
			Primary: prim, Detector: d, FailureMode: config.FailureModeBoundedLocal, Local: tinyLocal, Now: clk.Now,
		})
		if _, err := gTiny.Allow(context.Background(), "k1"); err != nil {
			t.Fatalf("k1 should fit: %v", err)
		}
		if _, err := gTiny.Allow(context.Background(), "k2"); !errors.Is(err, fallback.ErrLimiterUnavailable) {
			t.Fatalf("k2 over MaxKeys err=%v, want ErrLimiterUnavailable", err)
		}
	})
}

func TestLeaseLimiterUnitAndShutdownNoLeak(t *testing.T) {
	clk := ratelimit.NewFakeClock(time.Unix(1_700_000_000, 0))
	d, _ := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 1,
		ProbeInterval:    time.Second,
		ProbeMaxInterval: 4 * time.Second,
		Now:              clk.Now,
	})

	var nextGrant redisstore.LeaseGrant
	var nextErr error
	acq := &fakeLeaseAcquirer{fn: func(ctx context.Context, key string) (redisstore.LeaseGrant, error) {
		return nextGrant, nextErr
	}}

	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	ll, err := fallback.NewLeaseLimiter(fallback.LeaseLimiterConfig{
		Acquirer:        acq,
		Detector:        d,
		Burst:           10,
		MaxKeys:         128,
		LeaseTTL:        2 * time.Second,
		JanitorInterval: 50 * time.Millisecond,
		Now:             clk.Now,
	})
	if err != nil {
		t.Fatalf("NewLeaseLimiter: %v", err)
	}

	// Acquire chunk of 3 -> 1st spends immediately, next 2 spend locally with ZERO Redis calls!
	nextGrant = redisstore.LeaseGrant{Granted: 3, Remaining: 7}
	for i := 0; i < 3; i++ {
		dec, err := ll.Allow(context.Background(), "c1")
		if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceLease {
			t.Fatalf("spend %d got (%+v, %v)", i, dec, err)
		}
	}
	if acq.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 Redis Acquire call for chunk=3, got %d", acq.calls.Load())
	}

	// Install another chunk of 3, spend 1, then advance past LeaseTTL -> unspent 2 tokens expire cleanly!
	nextGrant = redisstore.LeaseGrant{Granted: 3, Remaining: 4}
	if dec, err := ll.Allow(context.Background(), "c2"); err != nil || !dec.Allowed {
		t.Fatalf("c2 1st got (%+v, %v)", dec, err)
	}
	clk.Advance(2*time.Second + time.Millisecond)

	// Denied when Acquirer returns granted=0.
	nextGrant = redisstore.LeaseGrant{Granted: 0, RetryAfter: 350 * time.Millisecond}
	denied, err := ll.Allow(context.Background(), "c2")
	if err != nil || denied.Allowed || denied.Source != ratelimit.SourceLease || denied.RetryAfter != 350*time.Millisecond {
		t.Fatalf("granted=0 got (%+v, %v)", denied, err)
	}

	// Failure with no live lease -> ErrLimiterUnavailable.
	nextErr = context.DeadlineExceeded
	if _, err := ll.Allow(context.Background(), "c2"); !errors.Is(err, fallback.ErrLimiterUnavailable) {
		t.Fatalf("failed Acquire err=%v, want ErrLimiterUnavailable", err)
	}

	// Bounded MaxKeys enforcement.
	llTiny, err := fallback.NewLeaseLimiter(fallback.LeaseLimiterConfig{
		Acquirer: &fakeLeaseAcquirer{fn: func(ctx context.Context, key string) (redisstore.LeaseGrant, error) {
			return redisstore.LeaseGrant{Granted: 3}, nil
		}},
		Detector: d,
		Burst:    10,
		MaxKeys:  1,
		Shards:   1,
		LeaseTTL: time.Second,
		Now:      clk.Now,
	})
	if err != nil {
		t.Fatalf("llTiny: %v", err)
	}
	d.Report(nil, true) // reset healthy
	if _, err := llTiny.Allow(context.Background(), "k1"); err != nil {
		t.Fatalf("k1 should succeed: %v", err)
	}
	if _, err := llTiny.Allow(context.Background(), "k2"); !errors.Is(err, fallback.ErrLimiterUnavailable) {
		t.Fatalf("k2 over MaxKeys err=%v, want ErrLimiterUnavailable", err)
	}
	llTiny.Close()
	ll.Close()

	deadline := time.Now().Add(500 * time.Millisecond)
	for runtime.NumGoroutine() > baseline+1 && time.Now().Before(deadline) {
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+1 {
		t.Fatalf("LeaseLimiter janitor goroutines leaked: baseline=%d after=%d", baseline, got)
	}
}

func TestInProcessFaultProxyWithRealRedis(t *testing.T) {
	realClient, _ := redistest.Connect(t)
	realCfg := realClient.Config()

	px, err := faultproxy.New(realCfg.Addr)
	if err != nil {
		t.Fatalf("faultproxy.New: %v", err)
	}
	defer px.Close()

	proxyCfg := realCfg
	proxyCfg.Addr = px.Addr()
	proxyCfg.DialTimeout = 80 * time.Millisecond
	proxyCfg.ReadTimeout = 80 * time.Millisecond
	proxyCfg.WriteTimeout = 80 * time.Millisecond
	proxyCfg.PoolTimeout = 60 * time.Millisecond
	proxyCfg.OpTimeout = 80 * time.Millisecond

	proxyClient, err := redisstore.New(proxyCfg)
	if err != nil {
		t.Fatalf("redisstore.New proxyClient: %v", err)
	}
	defer proxyClient.Close()

	detector, err := fallback.NewDetector(fallback.DetectorConfig{
		FailureThreshold: 3,
		ProbeInterval:    150 * time.Millisecond,
		ProbeMaxInterval: 600 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}

	prim, err := redisstore.NewTokenBucket(proxyClient, redisstore.TokenBucketConfig{
		Rate:     1000,
		Per:      time.Second,
		Burst:    1000,
		PolicyID: "fp_inproc",
	})
	if err != nil {
		t.Fatalf("NewTokenBucket: %v", err)
	}
	guard, err := fallback.NewGuard(fallback.GuardConfig{
		Primary:     prim,
		Detector:    detector,
		FailureMode: config.FailureModeFailOpen,
	})
	if err != nil {
		t.Fatalf("NewGuard: %v", err)
	}

	// Client cancellations while Redis is healthy NEVER trip the detector.
	for i := 0; i < 20; i++ {
		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _ = guard.Allow(cctx, "cancel_client")
	}
	if detector.State() != fallback.StateHealthy || detector.Stats().ConsecutiveFailures != 0 {
		t.Fatalf("cancellations tripped detector: %+v", detector.Stats())
	}

	// Blackhole -> trips after threshold; post-trip non-probe calls return << OpTimeout/2!
	px.SetMode(faultproxy.Blackhole)
	for i := 0; i < 10 && detector.State() != fallback.StateDegraded; i++ {
		_, _ = guard.Allow(context.Background(), "c_bh")
	}
	if detector.State() != fallback.StateDegraded {
		t.Fatalf("detector did not trip under Blackhole: %+v", detector.Stats())
	}

	// Measure 25 consecutive calls inside probe interval: p95 must be well below OpTimeout/2 (40ms).
	durs := make([]time.Duration, 25)
	for i := range durs {
		start := time.Now()
		dec, err := guard.Allow(context.Background(), "c_bh")
		durs[i] = time.Since(start)
		if err != nil || !dec.Allowed || dec.Source != ratelimit.SourceFailOpen {
			t.Fatalf("unexpected blackhole decision: (%+v, %v)", dec, err)
		}
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	p95 := durs[(len(durs)*95)/100]
	if p95 >= proxyCfg.OpTimeout/2 {
		t.Fatalf("post-trip p95 latency %v >= OpTimeout/2 (%v)", p95, proxyCfg.OpTimeout/2)
	}

	// Pass -> recovers cleanly back to SourceRedis within ProbeInterval + tolerance.
	px.SetMode(faultproxy.Pass)
	deadline := time.Now().Add(2 * time.Second)
	recovered := false
	for time.Now().Before(deadline) {
		dec, err := guard.Allow(context.Background(), "c_recov")
		if err == nil && dec.Source == ratelimit.SourceRedis {
			recovered = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !recovered || detector.State() != fallback.StateHealthy {
		t.Fatalf("detector failed to recover after Pass: stats=%+v", detector.Stats())
	}

	// Refuse -> trips cleanly; Latency > OpTimeout -> trips cleanly.
	px.SetMode(faultproxy.Refuse)
	for i := 0; i < 5 && detector.State() != fallback.StateDegraded; i++ {
		_, _ = guard.Allow(context.Background(), "c_ref")
	}
	if detector.State() != fallback.StateDegraded {
		t.Fatalf("detector did not trip on Refuse: %+v", detector.Stats())
	}
	px.SetMode(faultproxy.Pass)
	time.Sleep(250 * time.Millisecond)
	_, _ = guard.Allow(context.Background(), "c_recov2")

	px.SetMode(faultproxy.Latency(proxyCfg.OpTimeout + 60*time.Millisecond))
	for i := 0; i < 5 && detector.State() != fallback.StateDegraded; i++ {
		_, _ = guard.Allow(context.Background(), "c_lat")
	}
	if detector.State() != fallback.StateDegraded {
		t.Fatalf("detector did not trip on high Latency: %+v", detector.Stats())
	}
}

func TestLeaseLimiter3Replicas64GoroutinesRealRedis(t *testing.T) {
	if os.Getenv("GATEWAY_TEST_REDIS_ADDR") == "" {
		t.Skip("GATEWAY_TEST_REDIS_ADDR not set; skipping live Redis lease concurrency test")
	}
	base, prefix := redistest.Connect(t)
	ctx := context.Background()

	const chunk = 5
	const burst = 100
	const rate = 1
	const per = time.Hour

	leases := make([]*fallback.LeaseLimiter, 3)
	for i := 0; i < 3; i++ {
		c, err := redisstore.New(base.Config())
		if err != nil {
			t.Fatalf("redisstore.New replica %d: %v", i, err)
		}
		defer c.Close()

		d, _ := fallback.NewDetector(fallback.DetectorConfig{
			FailureThreshold: 3, ProbeInterval: time.Second, ProbeMaxInterval: 5 * time.Second,
		})
		acq, err := redisstore.NewLeaseAcquirer(c, redisstore.LeaseConfig{
			Rate: rate, Per: per, Burst: burst, Want: chunk, PolicyID: "lease_conc", KeyPrefix: prefix,
		})
		if err != nil {
			t.Fatalf("NewLeaseAcquirer: %v", err)
		}
		ll, err := fallback.NewLeaseLimiter(fallback.LeaseLimiterConfig{
			Acquirer: acq, Detector: d, Burst: burst, MaxKeys: 128, LeaseTTL: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewLeaseLimiter: %v", err)
		}
		defer ll.Close()
		leases[i] = ll
	}

	const workers = 64
	const callsPerWorker = 4
	var admitted atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	runStart := time.Now()
	for w := 0; w < workers; w++ {
		lim := leases[w%3]
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < callsPerWorker; i++ {
				dec, err := lim.Allow(ctx, "shared_lease_key")
				if err != nil {
					t.Errorf("lease Allow: %v", err)
					return
				}
				if dec.Allowed {
					admitted.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	span := time.Since(runStart)

	bound := quotacheck.LeaseTokenBucketBound(3, burst, rate, per, span, chunk)
	// Never exceeds global burst + refill bound (note test started empty so +0 pre-span anyway).
	if got := int(admitted.Load()); got > bound || got == 0 {
		t.Fatalf("64-goroutine 3-replica lease admitted=%d, bound=%d", got, bound)
	}
}
