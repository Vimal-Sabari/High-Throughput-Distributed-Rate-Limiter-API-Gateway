// Package tokenbucket implements a high-throughput, sharded, lazy-refill local token bucket limiter.
package tokenbucket

import (
	"math"
	"math/bits"
	"time"
)

const (
	milliScale int64 = 1000
	costMilli  int64 = 1000
)

type bucketParams struct {
	capacityMilli int64
	rateMilli     uint64
	perNs         uint64
}

type bucket struct {
	tokens     int64
	lastRefill time.Time
}

// refill advances tokens lazily using integer milli-tokens and 128-bit intermediate math.
// It clamps elapsed time to the exact time needed to fill the bucket before multiplying,
// and advances lastRefill only by the nanoseconds converted into whole milli-tokens so
// sub-milli-token progress is preserved across calls without cumulative drift.
func (b *bucket) refill(now time.Time, p bucketParams) {
	if !now.After(b.lastRefill) {
		// Clock did not advance (or moved backwards); treat elapsed as zero.
		return
	}
	if b.tokens >= p.capacityMilli {
		b.lastRefill = now
		return
	}

	elapsed := now.Sub(b.lastRefill)
	missingMilli := uint64(p.capacityMilli - b.tokens)

	elapsedNs := uint64(elapsed)
	fillDur := ceilDuration(missingMilli, p.perNs, p.rateMilli)
	if fillDur < math.MaxInt64 && elapsedNs > uint64(fillDur) {
		elapsedNs = uint64(fillDur)
	}

	hi, lo := bits.Mul64(elapsedNs, p.rateMilli)
	var addedMilli uint64
	if hi >= p.perNs {
		addedMilli = missingMilli
	} else {
		addedMilli, _ = bits.Div64(hi, lo, p.perNs)
	}

	if addedMilli == 0 {
		return
	}
	if addedMilli >= missingMilli {
		b.tokens = p.capacityMilli
		b.lastRefill = now
		return
	}

	b.tokens += int64(addedMilli)

	uHi, uLo := bits.Mul64(addedMilli, p.perNs)
	usedNs, _ := bits.Div64(uHi, uLo, p.rateMilli)
	b.lastRefill = b.lastRefill.Add(time.Duration(usedNs))
}

// isFullAt reports whether the bucket has refilled to capacity by now without mutating it.
func (b *bucket) isFullAt(now time.Time, p bucketParams) bool {
	if b.tokens >= p.capacityMilli {
		return true
	}
	if !now.After(b.lastRefill) {
		return false
	}
	missingMilli := uint64(p.capacityMilli - b.tokens)
	return now.Sub(b.lastRefill) >= ceilDuration(missingMilli, p.perNs, p.rateMilli)
}

func ceilDuration(milliNeeded, perNs, rateMilli uint64) time.Duration {
	if milliNeeded == 0 {
		return 0
	}
	hi, lo := bits.Mul64(milliNeeded, perNs)
	lo, carry := bits.Add64(lo, rateMilli-1, 0)
	hi += carry
	if hi >= rateMilli {
		return time.Duration(math.MaxInt64)
	}
	q, _ := bits.Div64(hi, lo, rateMilli)
	if q > math.MaxInt64 {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(q)
}
