package fallback_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
)

func TestComputeLocalTokenBucketTable(t *testing.T) {
	cases := []struct {
		name      string
		rate      int
		per       time.Duration
		burst     int
		replicas  int
		safetyPct int
		want      fallback.LocalTokenBucketParams
		wantErr   bool
	}{
		{
			name: "3_replicas_80_pct_exact",
			rate: 50, per: time.Second, burst: 20, replicas: 3, safetyPct: 80,
			// burst_l = floor(20*80 / 300) = floor(5.33) = 5
			// per_l = ceil(1s * 3 * 100 / 80) = 3.75s
			want: fallback.LocalTokenBucketParams{Rate: 50, Per: 3750 * time.Millisecond, Burst: 5},
		},
		{
			name: "min_1_burst_clamp",
			rate: 10, per: time.Second, burst: 1, replicas: 5, safetyPct: 50,
			want: fallback.LocalTokenBucketParams{Rate: 10, Per: 10 * time.Second, Burst: 1},
		},
		{
			name: "ceil_fractional_nanosecond_per",
			rate: 10, per: time.Second, burst: 30, replicas: 3, safetyPct: 70,
			// ceil(1e9 * 300 / 70) = ceil(4_285_714_285.714...) = 4_285_714_286 ns
			want: fallback.LocalTokenBucketParams{Rate: 10, Per: 4_285_714_286 * time.Nanosecond, Burst: 7},
		},
		{
			name: "duration_overflow_rejected",
			rate: 1, per: time.Duration(math.MaxInt64 / 2), burst: 10, replicas: 3, safetyPct: 80,
			wantErr: true,
		},
		{
			name: "invalid_replicas_zero",
			rate: 10, per: time.Second, burst: 10, replicas: 0, safetyPct: 80,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := fallback.ComputeLocalTokenBucket(tc.rate, tc.per, tc.burst, tc.replicas, tc.safetyPct)
			if tc.wantErr {
				if !errors.Is(err, fallback.ErrLocalSizing) {
					t.Fatalf("expected ErrLocalSizing, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestComputeLocalSlidingWindowTable(t *testing.T) {
	cases := []struct {
		name      string
		limit     int
		window    time.Duration
		replicas  int
		safetyPct int
		want      fallback.LocalSlidingWindowParams
		wantErr   bool
	}{
		{
			name:  "3_replicas_80_pct",
			limit: 100, window: time.Second, replicas: 3, safetyPct: 80,
			// floor(100*80/300) = 26
			want: fallback.LocalSlidingWindowParams{Limit: 26, Window: time.Second},
		},
		{
			name:  "min_1_limit_clamp",
			limit: 2, window: time.Minute, replicas: 5, safetyPct: 80,
			want: fallback.LocalSlidingWindowParams{Limit: 1, Window: time.Minute},
		},
		{
			name:  "invalid_safety_pct",
			limit: 10, window: time.Second, replicas: 3, safetyPct: 101,
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := fallback.ComputeLocalSlidingWindow(tc.limit, tc.window, tc.replicas, tc.safetyPct)
			if tc.wantErr {
				if !errors.Is(err, fallback.ErrLocalSizing) {
					t.Fatalf("expected ErrLocalSizing, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
