// Package overload implements concurrency limiting, bounded queuing, load shedding,
// and TCP connection limiting using only the Go standard library.
package overload

import (
	"sync/atomic"
	"time"
)

// Stats holds lock-free point-in-time concurrency and load-shedding counters for a Limiter.
type Stats struct {
	InFlight        int64
	Peak            int64
	Queued          int64
	Shed            uint64
	QueueTimeouts   uint64
	CanceledInQueue uint64
}

// Timer abstracts a one-shot timer so queue timeouts can be tested deterministically
// without wall-clock sleeps.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// TimerFactory constructs a Timer that fires after duration d.
type TimerFactory func(d time.Duration) Timer

type stdTimer struct {
	t *time.Timer
}

func (s stdTimer) C() <-chan time.Time { return s.t.C }
func (s stdTimer) Stop() bool          { return s.t.Stop() }

func defaultNewTimer(d time.Duration) Timer {
	return stdTimer{t: time.NewTimer(d)}
}

func updatePeakAtomic(peak *atomic.Int64, val int64) {
	for {
		cur := peak.Load()
		if val <= cur {
			return
		}
		if peak.CompareAndSwap(cur, val) {
			return
		}
	}
}
