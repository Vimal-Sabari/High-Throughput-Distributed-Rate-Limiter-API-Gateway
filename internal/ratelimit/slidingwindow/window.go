// Package slidingwindow implements an exact, bounded-memory sliding-window-log rate limiter.
package slidingwindow

import (
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
)

// windowLog stores request timestamps (UnixNano) for one key in a fixed-capacity ring buffer.
//
// Memory trade-off: the backing slice is allocated at full Limit capacity lazily on first
// access for that key. This guarantees zero allocations on every subsequent Allow() call
// (avoiding append/reallocation churn), at the cost of reserving 8*Limit bytes even for
// keys that only issue a single request.
type windowLog struct {
	entries []int64
	head    int
	count   int
	lastNow int64
}

func newWindowLog(limit int, nowNs int64) *windowLog {
	return &windowLog{
		entries: make([]int64, limit),
		lastNow: nowNs,
	}
}

// allow evaluates and conditionally records a request at nowNs against the half-open window
// (now - Window, now]. Entries with timestamp <= now - Window are expired before counting.
// Denied requests are never recorded so retrying clients do not extend their block.
func (w *windowLog) allow(nowNs, windowNs int64, limit int) ratelimit.Decision {
	// Guard against non-monotonic clocks moving backwards.
	if nowNs < w.lastNow {
		nowNs = w.lastNow
	} else {
		w.lastNow = nowNs
	}

	for w.count > 0 {
		oldest := w.entries[w.head]
		if nowNs-oldest < windowNs {
			break
		}
		w.head++
		if w.head == limit {
			w.head = 0
		}
		w.count--
	}

	if w.count < limit {
		tail := (w.head + w.count) % limit
		w.entries[tail] = nowNs
		w.count++

		return ratelimit.Decision{
			Allowed:    true,
			Limit:      limit,
			Remaining:  limit - w.count,
			RetryAfter: 0,
			ResetAfter: time.Duration(windowNs),
		}
	}

	oldest := w.entries[w.head]
	newest := w.entries[(w.head+w.count-1)%limit]

	retryNs := windowNs - (nowNs - oldest)
	if retryNs < 0 {
		retryNs = 0
	}
	resetNs := windowNs - (nowNs - newest)
	if resetNs < 0 {
		resetNs = 0
	}

	return ratelimit.Decision{
		Allowed:    false,
		Limit:      limit,
		Remaining:  0,
		RetryAfter: time.Duration(retryNs),
		ResetAfter: time.Duration(resetNs),
	}
}

// isExpiredAt reports whether every timestamp in the log is strictly expired at nowNs.
// Because an empty log is indistinguishable from a freshly created key, evicting it is lossless.
func (w *windowLog) isExpiredAt(nowNs, windowNs int64) bool {
	if w.count == 0 {
		return true
	}
	newest := w.entries[(w.head+w.count-1)%len(w.entries)]
	if nowNs < newest {
		return false
	}
	return nowNs-newest >= windowNs
}
