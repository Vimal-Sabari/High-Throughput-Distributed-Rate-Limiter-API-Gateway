package quotacheck_test

import (
	"context"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/quotacheck"
)

func TestBoundsTable(t *testing.T) {
	tbCases := []struct {
		name  string
		burst int
		rate  int
		per   time.Duration
		span  time.Duration
		want  int
	}{
		{"zero_span_includes_tolerance", 20, 50, time.Second, 0, 20 + 1}, // ceil(50 * 2ms / 1s) = 1
		{"exact_1s_plus_tolerance", 20, 50, time.Second, time.Second, 20 + 51},
		{"exact_5s_plus_tolerance", 10, 100, time.Second, 5 * time.Second, 10 + 501},
		{"slow_refill_1_per_hour", 10, 1, time.Hour, 2 * time.Second, 10 + 1},
		{"invalid_negative_span", 10, 1, time.Second, -time.Millisecond, 0},
	}
	for _, tc := range tbCases {
		t.Run("tb/"+tc.name, func(t *testing.T) {
			if got := quotacheck.TokenBucketBound(tc.burst, tc.rate, tc.per, tc.span); got != tc.want {
				t.Fatalf("TokenBucketBound(%d, %d, %s, %s) = %d, want %d", tc.burst, tc.rate, tc.per, tc.span, got, tc.want)
			}
		})
	}

	swlCases := []struct {
		name   string
		limit  int
		window time.Duration
		span   time.Duration
		want   int
	}{
		{"zero_span", 100, time.Second, 0, 100},
		{"one_window_exact_pushes_to_2_with_tolerance", 100, time.Second, time.Second, 200},
		{"just_under_one_window", 100, time.Second, 990 * time.Millisecond, 100},
		{"five_seconds", 50, time.Second, 5 * time.Second, 300},
		{"invalid_zero_window", 50, 0, time.Second, 0},
	}
	for _, tc := range swlCases {
		t.Run("swl/"+tc.name, func(t *testing.T) {
			if got := quotacheck.SlidingWindowBound(tc.limit, tc.window, tc.span); got != tc.want {
				t.Fatalf("SlidingWindowBound(%d, %s, %s) = %d, want %d", tc.limit, tc.window, tc.span, got, tc.want)
			}
		})
	}

	// Verify FallbackTokenBucketBound, FallbackSlidingWindowBound, and LeaseTokenBucketBound against big.Int.
	span := 5 * time.Second
	eff := big.NewInt(int64(span + quotacheck.TimestampTolerance))
	perL := 3750 * time.Millisecond
	num := new(big.Int).Mul(big.NewInt(50), eff)
	perLBig := big.NewInt(int64(perL))
	ceilTB := new(big.Int).Div(new(big.Int).Add(num, new(big.Int).Sub(perLBig, big.NewInt(1))), perLBig)
	wantFB := 3 * (5 + int(ceilTB.Int64()))
	if got := quotacheck.FallbackTokenBucketBound(3, 5, 50, perL, span); got != wantFB {
		t.Fatalf("FallbackTokenBucketBound = %d, want %d", got, wantFB)
	}
	if got := quotacheck.FallbackSlidingWindowBound(3, 26, time.Second, span); got != 3*6*26 {
		t.Fatalf("FallbackSlidingWindowBound = %d, want %d", got, 3*6*26)
	}
	if got := quotacheck.LeaseTokenBucketBound(3, 20, 50, time.Second, span, 5); got != (20+251)+15 {
		t.Fatalf("LeaseTokenBucketBound = %d, want %d", got, (20+251)+15)
	}
}

func TestRunEngineWithHTTPTestReplicas(t *testing.T) {
	// Scenario 1: Healthy quota enforcement across two mock replicas -> PASS + JSON round-trip.
	var globalAdmitted atomic.Int64
	newMockReplica := func(limit int64, seenHeader *atomic.Value) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if k := r.Header.Get("X-API-Key"); k != "" && seenHeader != nil {
				seenHeader.Store(k)
			}
			for {
				cur := globalAdmitted.Load()
				if cur >= limit {
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				if globalAdmitted.CompareAndSwap(cur, cur+1) {
					w.WriteHeader(http.StatusOK)
					return
				}
			}
		}))
	}

	var seenKey atomic.Value
	s1 := newMockReplica(20, &seenKey)
	defer s1.Close()
	s2 := newMockReplica(20, &seenKey)
	defer s2.Close()

	rep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     []string{s1.URL, s2.URL},
		Path:        "/users",
		APIKey:      "secret-key",
		Algo:        quotacheck.AlgoTokenBucket,
		Burst:       20,
		Rate:        1,
		Per:         time.Hour,
		Duration:    250 * time.Millisecond,
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("Run unexpected error: %v", err)
	}
	if rep.Verdict != "PASS" {
		t.Fatalf("expected PASS, got %+v", rep)
	}
	if rep.Admitted != 20 || rep.Other != 0 || rep.Denied == 0 {
		t.Fatalf("unexpected totals: %+v", rep)
	}
	if len(rep.PerReplica) != 2 || rep.PerReplica[0].Admitted+rep.PerReplica[1].Admitted != 20 {
		t.Fatalf("per-replica counts broken: %+v", rep.PerReplica)
	}
	if got, _ := seenKey.Load().(string); got != "secret-key" {
		t.Fatalf("expected X-API-Key header forwarded, got %q", got)
	}
	if rawJSON, err := json.Marshal(rep); err != nil || !strings.Contains(string(rawJSON), `"verdict":"PASS"`) {
		t.Fatalf("JSON marshal failed: %v %s", err, rawJSON)
	}

	// Scenario 2: 500 + closed connection count as "other" and FAIL unless AllowOther=true.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer errSrv.Close()

	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	failRep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     []string{errSrv.URL, closedURL},
		Algo:        quotacheck.AlgoSlidingWindow,
		Limit:       10,
		Window:      time.Second,
		Duration:    100 * time.Millisecond,
		Concurrency: 2,
	})
	if err != nil {
		t.Fatalf("Run error scenario: %v", err)
	}
	if failRep.Verdict != "FAIL" || failRep.Other == 0 || failRep.Denied != 0 {
		t.Fatalf("expected FAIL with Other>0 and Denied=0, got %+v", failRep)
	}

	// Scenario 3: Violation of upper bound -> FAIL.
	overAdmit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer overAdmit.Close()

	overRep, err := quotacheck.Run(context.Background(), quotacheck.Config{
		Targets:     []string{overAdmit.URL},
		Algo:        quotacheck.AlgoSlidingWindow,
		Limit:       5,
		Window:      time.Hour,
		Duration:    150 * time.Millisecond,
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("Run over-admit scenario: %v", err)
	}
	if overRep.Verdict != "FAIL" || overRep.Admitted <= overRep.Bound {
		t.Fatalf("expected bound-violation FAIL, got %+v", overRep)
	}
}
