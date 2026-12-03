package reqinfo_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

func TestInfoNilSafetyAndDefaults(t *testing.T) {
	var nilInfo *reqinfo.Info
	nilInfo.SetRoutePool("r", "p")
	nilInfo.SetUpstream("http://127.0.0.1:9001")
	nilInfo.SetRateLimit("free", "ip", "", "allowed", "local")
	nilInfo.SetOutcome(reqinfo.OutcomeProxied)
	nilInfo.RecordAttemptStart(time.Now())
	nilInfo.AddUpstreamTime(10 * time.Millisecond)
	nilInfo.SetResult(200, 42)

	if got := nilInfo.ResolvedOutcome(); got != reqinfo.OutcomeUnknown {
		t.Fatalf("nilInfo.ResolvedOutcome() = %q, want %q", got, reqinfo.OutcomeUnknown)
	}
	if got := reqinfo.FromContext(context.Background()); got != nil {
		t.Fatalf("FromContext(empty) = %v, want nil", got)
	}
	if got := reqinfo.FromContext(nil); got != nil { //nolint:staticcheck // intentionally test nil ctx
		t.Fatalf("FromContext(nil) = %v, want nil", got)
	}

	ctx := reqinfo.NewContext(context.Background(), nil)
	if reqinfo.FromContext(ctx) != nil {
		t.Fatal("NewContext(ctx, nil) should not attach info")
	}

	// Fallback outcome resolution rules:
	zero := &reqinfo.Info{}
	if got := zero.ResolvedOutcome(); got != reqinfo.OutcomeClientCanceled {
		t.Fatalf("unset Status=0 outcome = %q, want client_canceled", got)
	}
	zero.SetResult(500, 0)
	if got := zero.ResolvedOutcome(); got != reqinfo.OutcomeUnknown {
		t.Fatalf("unset Status=500 Attempts=0 outcome = %q, want unknown", got)
	}
	zero.RecordAttemptStart(time.Now())
	if got := zero.ResolvedOutcome(); got != reqinfo.OutcomeProxied {
		t.Fatalf("unset Attempts=1 outcome = %q, want proxied", got)
	}
}

func TestInfoContextRoundTripAndRequestGoroutineConcurrencyContract(t *testing.T) {
	t0 := time.Now()
	info := &reqinfo.Info{Start: t0}
	root := reqinfo.NewContext(context.Background(), info)

	// Simulate inner middlewares deriving child contexts; outer reference continues observing updates.
	childCtx, cancel := context.WithTimeout(root, 2*time.Second)
	defer cancel()

	inner := reqinfo.FromContext(childCtx)
	if inner != info {
		t.Fatal("FromContext on derived child context did not return original Info pointer")
	}

	// Simulate an attempt with a background timer goroutine (e.g. attempt_timeout) and retry sleep
	// confirming ONLY the request-handling goroutine touches Info under -race.
	var wg sync.WaitGroup
	for attempt := 1; attempt <= 2; attempt++ {
		inner.SetRoutePool("users-api", "users")
		inner.SetUpstream("http://127.0.0.1:9001")
		inner.RecordAttemptStart(t0.Add(time.Duration(attempt) * time.Millisecond))

		timerDone := make(chan struct{})
		wg.Add(1)
		tmr := time.AfterFunc(200*time.Millisecond, func() {
			defer wg.Done()
			// Background timer goroutine must never touch Info.
			_ = childCtx.Err()
			close(timerDone)
		})

		time.Sleep(5 * time.Millisecond)
		if tmr.Stop() {
			wg.Done()
		} else {
			<-timerDone
		}
		inner.AddUpstreamTime(5 * time.Millisecond)
	}
	wg.Wait()

	inner.SetOutcome(reqinfo.OutcomeProxied)
	inner.SetResult(200, 128)

	if info.Attempts != 2 || info.UpstreamTime != 10*time.Millisecond || info.Status != 200 || info.Bytes != 128 {
		t.Fatalf("unexpected Info state after synchronous updates: %+v", info)
	}
}
