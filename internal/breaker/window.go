package breaker

import (
	"sync"
	"sync/atomic"
	"time"
)

const windowBucketCount = 10

type windowBucket struct {
	slotIdx atomic.Int64
	total   atomic.Int64
	failed  atomic.Int64
}

// rollingWindow maintains an approximate sliding window over 10 equal time buckets.
// Reads and increments in the active bucket are lock-free atomics; rotation across bucket
// boundaries happens under a mutex at most once per bucket interval using double-checking.
type rollingWindow struct {
	bucketDurNs int64
	latestSlot  atomic.Int64
	rotateMu    sync.Mutex
	buckets     [windowBucketCount]windowBucket
}

func newRollingWindow(window time.Duration, initialNow time.Time) *rollingWindow {
	durNs := int64(window) / windowBucketCount
	if durNs < 1 {
		durNs = 1
	}
	w := &rollingWindow{
		bucketDurNs: durNs,
	}
	w.reset(initialNow.UnixNano())
	return w
}

func (w *rollingWindow) advance(nowNs int64) int64 {
	curSlot := nowNs / w.bucketDurNs
	last := w.latestSlot.Load()
	if curSlot <= last {
		return curSlot
	}

	w.rotateMu.Lock()
	last = w.latestSlot.Load()
	if curSlot > last {
		steps := curSlot - last
		if steps > windowBucketCount {
			steps = windowBucketCount
		}
		for s := curSlot - steps + 1; s <= curSlot; s++ {
			b := &w.buckets[bucketIndex(s)]
			b.total.Store(0)
			b.failed.Store(0)
			b.slotIdx.Store(s)
		}
		w.latestSlot.Store(curSlot)
	}
	w.rotateMu.Unlock()
	return curSlot
}

func (w *rollingWindow) record(nowNs int64, isFailure bool) {
	curSlot := w.advance(nowNs)
	last := w.latestSlot.Load()
	if curSlot <= last-windowBucketCount {
		return
	}
	b := &w.buckets[bucketIndex(curSlot)]
	if b.slotIdx.Load() != curSlot {
		// Another rotation moved past this slot while recording.
		return
	}
	b.total.Add(1)
	if isFailure {
		b.failed.Add(1)
	}
}

func (w *rollingWindow) counts(nowNs int64) (total, failed int64) {
	curSlot := w.advance(nowNs)
	minValidSlot := curSlot - windowBucketCount + 1
	for i := range w.buckets {
		b := &w.buckets[i]
		slot := b.slotIdx.Load()
		if slot >= minValidSlot && slot <= curSlot {
			total += b.total.Load()
			failed += b.failed.Load()
		}
	}
	return total, failed
}

func (w *rollingWindow) reset(nowNs int64) {
	curSlot := nowNs / w.bucketDurNs
	w.rotateMu.Lock()
	for i := range w.buckets {
		w.buckets[i].total.Store(0)
		w.buckets[i].failed.Store(0)
		w.buckets[i].slotIdx.Store(-1)
	}
	w.buckets[bucketIndex(curSlot)].slotIdx.Store(curSlot)
	w.latestSlot.Store(curSlot)
	w.rotateMu.Unlock()
}

func bucketIndex(slot int64) int {
	rem := slot % windowBucketCount
	if rem < 0 {
		rem += windowBucketCount
	}
	return int(rem)
}
