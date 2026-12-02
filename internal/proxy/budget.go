package proxy

import (
	"sync"
	"sync/atomic"
	"time"
)

const budgetWindowSeconds = 10

type budgetSlot struct {
	sec     atomic.Int64
	reqs    atomic.Int64
	retries atomic.Int64
}

// RetryBudget enforces a per-pool 10-second sliding budget preventing retry amplification:
// retries <= ratio * requests + minPerSecond * 10.
//
// First-attempt request recording is lock-free atomic and zero-allocation; retry admission
// coordinates under retryMu to ensure concurrent retries cannot burst past the cap.
type RetryBudget struct {
	ratio        float64
	minAllowance int64
	latestSec    atomic.Int64
	rotateMu     sync.Mutex
	retryMu      sync.Mutex
	slots        [budgetWindowSeconds]budgetSlot
}

// NewRetryBudget creates a RetryBudget initialized at time zero.
func NewRetryBudget(ratio float64, minPerSecond int) *RetryBudget {
	if ratio < 0 {
		ratio = 0
	}
	if minPerSecond < 0 {
		minPerSecond = 0
	}
	b := &RetryBudget{
		ratio:        ratio,
		minAllowance: int64(minPerSecond) * budgetWindowSeconds,
	}
	for i := range b.slots {
		b.slots[i].sec.Store(-1)
	}
	return b
}

func (b *RetryBudget) advance(nowSec int64) {
	last := b.latestSec.Load()
	if nowSec <= last {
		return
	}
	b.rotateMu.Lock()
	last = b.latestSec.Load()
	if nowSec > last {
		steps := nowSec - last
		if steps > budgetWindowSeconds {
			steps = budgetWindowSeconds
		}
		for s := nowSec - steps + 1; s <= nowSec; s++ {
			sl := &b.slots[slotIndex(s)]
			sl.reqs.Store(0)
			sl.retries.Store(0)
			sl.sec.Store(s)
		}
		b.latestSec.Store(nowSec)
	}
	b.rotateMu.Unlock()
}

// RecordRequest records one initial upstream request attempt without locking or allocating.
func (b *RetryBudget) RecordRequest(now time.Time) {
	if b == nil {
		return
	}
	nowSec := now.Unix()
	b.advance(nowSec)
	sl := &b.slots[slotIndex(nowSec)]
	if sl.sec.Load() != nowSec {
		return
	}
	sl.reqs.Add(1)
}

// AllowRetry consumes one retry token from the current 10-second window if within budget.
func (b *RetryBudget) AllowRetry(now time.Time) bool {
	if b == nil {
		return false
	}
	nowSec := now.Unix()
	b.advance(nowSec)

	b.retryMu.Lock()
	defer b.retryMu.Unlock()

	minValid := nowSec - budgetWindowSeconds + 1
	var reqs, retries int64
	for i := range b.slots {
		sl := &b.slots[i]
		s := sl.sec.Load()
		if s >= minValid && s <= nowSec {
			reqs += sl.reqs.Load()
			retries += sl.retries.Load()
		}
	}

	limit := b.ratio*float64(reqs) + float64(b.minAllowance)
	if float64(retries+1) > limit {
		return false
	}

	sl := &b.slots[slotIndex(nowSec)]
	if sl.sec.Load() == nowSec {
		sl.retries.Add(1)
	}
	return true
}

func slotIndex(sec int64) int {
	rem := sec % budgetWindowSeconds
	if rem < 0 {
		rem += budgetWindowSeconds
	}
	return int(rem)
}
