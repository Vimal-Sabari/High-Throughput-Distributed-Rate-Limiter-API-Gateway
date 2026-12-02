package redisstore_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

func TestTokenBucketTTL(t *testing.T) {
	tests := []struct {
		name     string
		capacity int
		rate     int
		per      time.Duration
		margin   time.Duration
		want     time.Duration
	}{
		{
			name:     "exact refill plus default margin",
			capacity: 20,
			rate:     100,
			per:      time.Minute,
			margin:   redisstore.DefaultMargin,
			want:     12*time.Second + 2*time.Second,
		},
		{
			name:     "ceiling fractional nanosecond",
			capacity: 1,
			rate:     3,
			per:      time.Second,
			margin:   2 * time.Second,
			// ceil(1e9 / 3) = 333_333_334ns
			want: 333333334*time.Nanosecond + 2*time.Second,
		},
		{
			name:     "clamped to minimum 1s",
			capacity: 1,
			rate:     1000,
			per:      time.Second,
			margin:   0,
			want:     time.Second,
		},
		{
			name:     "128-bit intermediate avoids uint64 mul overflow",
			capacity: 1_000_000,
			rate:     1_000_000,
			per:      30 * 24 * time.Hour,
			margin:   time.Second,
			// 1_000_000 * 30 days (~2.59e15 ns) = 2.59e21 > math.MaxUint64 (~1.84e19),
			// yet quotient is 30 days which fits in time.Duration cleanly.
			want: 30*24*time.Hour + time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := redisstore.TokenBucketTTL(tc.capacity, tc.rate, tc.per, tc.margin)
			if err != nil {
				t.Fatalf("TokenBucketTTL() error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("TokenBucketTTL() = %v (%d ns), want %v (%d ns)", got, got, tc.want, tc.want)
			}
		})
	}
}

func TestTokenBucketTTLErrorsAndOverflow(t *testing.T) {
	bad := []struct {
		name     string
		capacity int
		rate     int
		per      time.Duration
		margin   time.Duration
	}{
		{"zero capacity", 0, 10, time.Second, time.Second},
		{"negative capacity", -1, 10, time.Second, time.Second},
		{"zero rate", 10, 0, time.Second, time.Second},
		{"zero per", 10, 10, 0, time.Second},
		{"negative margin", 10, 10, time.Second, -time.Millisecond},
		{"duration overflow", math.MaxInt, 1, time.Hour, time.Second},
		{"margin overflow", 1, 1, time.Duration(math.MaxInt64), time.Nanosecond},
	}

	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			_, err := redisstore.TokenBucketTTL(tc.capacity, tc.rate, tc.per, tc.margin)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !errors.Is(err, redisstore.ErrInvalidTTLInput) {
				t.Errorf("error %v should wrap ErrInvalidTTLInput", err)
			}
		})
	}
}

func TestSlidingWindowTTL(t *testing.T) {
	got, err := redisstore.SlidingWindowTTL(time.Minute, redisstore.DefaultMargin)
	if err != nil {
		t.Fatalf("SlidingWindowTTL() error: %v", err)
	}
	if got != time.Minute+2*time.Second {
		t.Fatalf("got %v, want 1m2s", got)
	}

	gotMin, err := redisstore.SlidingWindowTTL(50*time.Millisecond, 0)
	if err != nil {
		t.Fatalf("SlidingWindowTTL() min error: %v", err)
	}
	if gotMin != time.Second {
		t.Fatalf("got %v, want 1s", gotMin)
	}

	for _, tc := range []struct {
		window time.Duration
		margin time.Duration
	}{
		{0, time.Second},
		{-time.Second, time.Second},
		{time.Second, -time.Nanosecond},
		{time.Duration(math.MaxInt64), time.Nanosecond},
	} {
		if _, err := redisstore.SlidingWindowTTL(tc.window, tc.margin); !errors.Is(err, redisstore.ErrInvalidTTLInput) {
			t.Errorf("SlidingWindowTTL(%v, %v) err = %v, want ErrInvalidTTLInput", tc.window, tc.margin, err)
		}
	}
}
