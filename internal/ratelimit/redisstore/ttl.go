package redisstore

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"time"
)

const (
	// DefaultMargin is the safety margin added to computed Redis key TTLs so clock skew,
	// millisecond truncation, and scheduling jitter do not expire active rate-limit state early.
	DefaultMargin = 2 * time.Second

	minTTL = time.Second
)

var (
	// ErrInvalidTTLInput indicates invalid parameters or int64 duration overflow when computing TTL.
	ErrInvalidTTLInput = errors.New("redisstore: invalid TTL input")
)

// TokenBucketTTL computes a lossless Redis key TTL for a token bucket with the given
// capacity (burst), refill rate per period (rate tokens per per), and safety margin.
//
// Why this is lossless: expiring a token bucket key resets the bucket to full capacity
// on the next request. Any TTL shorter than ceil(capacity * per / rate) would let an
// exhausted client reset back to full tokens sooner than natural refill allows.
// The result is rounded up using 128-bit integer arithmetic (no float rounding loss),
// adds margin, checks for time.Duration overflow, and enforces a minimum of 1 second.
func TokenBucketTTL(capacity, rate int, per, margin time.Duration) (time.Duration, error) {
	if capacity < 1 {
		return 0, fmt.Errorf("%w: capacity must be >= 1, got %d", ErrInvalidTTLInput, capacity)
	}
	if rate < 1 {
		return 0, fmt.Errorf("%w: rate must be >= 1, got %d", ErrInvalidTTLInput, rate)
	}
	if per <= 0 {
		return 0, fmt.Errorf("%w: per must be > 0, got %s", ErrInvalidTTLInput, per)
	}
	if margin < 0 {
		return 0, fmt.Errorf("%w: margin must be >= 0, got %s", ErrInvalidTTLInput, margin)
	}

	hi, lo := bits.Mul64(uint64(capacity), uint64(per))
	div := uint64(rate)
	if hi >= div {
		return 0, fmt.Errorf("%w: refill duration overflows uint64", ErrInvalidTTLInput)
	}
	q, rem := bits.Div64(hi, lo, div)
	if rem > 0 {
		if q == math.MaxUint64 {
			return 0, fmt.Errorf("%w: refill duration overflows uint64", ErrInvalidTTLInput)
		}
		q++
	}

	if q > uint64(math.MaxInt64) {
		return 0, fmt.Errorf("%w: refill duration overflows time.Duration", ErrInvalidTTLInput)
	}
	ttl := time.Duration(q)
	if margin > time.Duration(math.MaxInt64)-ttl {
		return 0, fmt.Errorf("%w: TTL overflows time.Duration", ErrInvalidTTLInput)
	}
	ttl += margin
	if ttl < minTTL {
		return minTTL, nil
	}
	return ttl, nil
}

// SlidingWindowTTL computes a lossless Redis key TTL for a sliding window log of length window
// plus the given safety margin, clamped to at least 1 second.
//
// Any member older than window is already outside the active window, so keeping the ZSET
// alive for at least window + margin guarantees no active request timestamp is evicted early.
func SlidingWindowTTL(window, margin time.Duration) (time.Duration, error) {
	if window <= 0 {
		return 0, fmt.Errorf("%w: window must be > 0, got %s", ErrInvalidTTLInput, window)
	}
	if margin < 0 {
		return 0, fmt.Errorf("%w: margin must be >= 0, got %s", ErrInvalidTTLInput, margin)
	}
	if window > time.Duration(math.MaxInt64)-margin {
		return 0, fmt.Errorf("%w: TTL overflows time.Duration", ErrInvalidTTLInput)
	}
	ttl := window + margin
	if ttl < minTTL {
		return minTTL, nil
	}
	return ttl, nil
}
