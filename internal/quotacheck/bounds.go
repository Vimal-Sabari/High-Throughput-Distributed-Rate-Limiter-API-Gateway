// Package quotacheck implements analytic distributed rate-limit quota bounds, a closed-loop
// multi-replica load generator, and pass/fail verdict reporting.
package quotacheck

import (
	"math"
	"math/big"
	"time"
)

const (
	// TimestampTolerance covers client-side [firstSend, lastResp] measurement skew versus
	// Redis-side microsecond TIME truncation and OS goroutine scheduling jitter around refills
	// and window boundaries.
	TimestampTolerance = 2 * time.Millisecond

	// DefaultMinAdmitRatio is a deliberately loose liveness floor applied under sustained
	// overload (after subtracting one refill interval / window) to catch limiters that badly
	// under-admit without tuning tightly to machine jitter.
	DefaultMinAdmitRatio = 0.80
)

// TokenBucketBound returns the sound upper bound on total admitted requests across all
// gateway replicas during an experiment of client-observed span:
//
//	bound = burst + ceil(rate * (span + TimestampTolerance) / per)
//
// Derivation:
// Every admitted request's Redis-side TIME timestamp lies within the client-observed
// [firstSend, lastResp] interval shifted by at most TimestampTolerance. Starting from a full
// bucket (at most `burst` tokens), Redis can refill at most `rate * (span + tolerance) / per`
// additional whole tokens over that interval. Rounding up makes the bound sound: any violation
// indicates broken distributed accounting rather than timing noise.
func TokenBucketBound(burst, rate int, per, span time.Duration) int {
	if burst < 0 || rate < 0 || per <= 0 || span < 0 {
		return 0
	}
	effSpan := span + TimestampTolerance
	if span > math.MaxInt64-TimestampTolerance {
		effSpan = math.MaxInt64
	}
	num := new(big.Int).Mul(big.NewInt(int64(rate)), big.NewInt(int64(effSpan)))
	perBig := big.NewInt(int64(per))
	ceil := new(big.Int).Add(num, new(big.Int).Sub(perBig, big.NewInt(1)))
	ceil.Div(ceil, perBig)

	total := new(big.Int).Add(big.NewInt(int64(burst)), ceil)
	if !total.IsInt64() || total.Int64() > math.MaxInt {
		return math.MaxInt
	}
	return int(total.Int64())
}

// SlidingWindowBound returns the sound upper bound on total admitted requests across all
// gateway replicas during an experiment of client-observed span:
//
//	bound = limit * ceil((span + TimestampTolerance) / window)
//
// Derivation:
// Partitioning [firstSend - tolerance, lastResp] into k = ceil((span + tolerance) / window)
// contiguous windows of duration `window`, each individual window admits at most `limit`
// timestamps under the sliding-window-log invariant. Therefore aggregate admissions across
// all replicas cannot exceed limit * k.
func SlidingWindowBound(limit int, window, span time.Duration) int {
	if limit < 0 || window <= 0 || span < 0 {
		return 0
	}
	effSpan := span + TimestampTolerance
	if span > math.MaxInt64-TimestampTolerance {
		effSpan = math.MaxInt64
	}
	winBig := big.NewInt(int64(window))
	k := new(big.Int).Add(big.NewInt(int64(effSpan)), new(big.Int).Sub(winBig, big.NewInt(1)))
	k.Div(k, winBig)

	total := new(big.Int).Mul(big.NewInt(int64(limit)), k)
	if !total.IsInt64() || total.Int64() > math.MaxInt {
		return math.MaxInt
	}
	return int(total.Int64())
}

// TokenBucketMinExpected returns the liveness lower bound for a token-bucket run:
// at least `burst` (once offered >= burst), and under sustained overload (span >= per)
// at least ratio * (bound - rate).
func TokenBucketMinExpected(burst, rate int, per, span time.Duration, ratio float64) int {
	if burst <= 0 {
		return 0
	}
	if ratio <= 0 {
		return burst
	}
	bound := TokenBucketBound(burst, rate, per, span)
	sustained := bound - rate
	if sustained <= burst {
		return burst
	}
	scaled := int(math.Floor(ratio * float64(sustained)))
	if scaled < burst {
		return burst
	}
	return scaled
}

// SlidingWindowMinExpected returns the liveness lower bound for a sliding-window run:
// at least `limit`, and under sustained overload (span >= window) at least ratio * (bound - limit).
func SlidingWindowMinExpected(limit int, window, span time.Duration, ratio float64) int {
	if limit <= 0 {
		return 0
	}
	if ratio <= 0 {
		return limit
	}
	bound := SlidingWindowBound(limit, window, span)
	sustained := bound - limit
	if sustained <= limit {
		return limit
	}
	scaled := int(math.Floor(ratio * float64(sustained)))
	if scaled < limit {
		return limit
	}
	return scaled
}
