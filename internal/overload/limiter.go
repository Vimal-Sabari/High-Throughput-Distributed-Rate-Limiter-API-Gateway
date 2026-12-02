package overload

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrShed indicates the request was rejected immediately because both active slots and the queue were full.
	ErrShed = errors.New("overload: load shed")
	// ErrQueueTimeout indicates a queued request waited longer than queue_timeout without obtaining a slot.
	ErrQueueTimeout = errors.New("overload: queue timeout")
)

// Config configures a concurrency Limiter and optional bounded wait queue.
type Config struct {
	// MaxConcurrent bounds simultaneous active holders. Values <= 0 disable the cap (unlimited).
	MaxConcurrent int
	// QueueSize sets the maximum number of waiting callers when active slots are full. 0 disables queuing.
	QueueSize int
	// QueueTimeout bounds how long a queued caller waits before receiving ErrQueueTimeout.
	// Required to be > 0 when QueueSize > 0.
	QueueTimeout time.Duration
	// NewTimer optionally overrides time.NewTimer for deterministic unit tests.
	NewTimer TimerFactory
}

// Validate checks Config invariants and returns all validation errors joined together.
func (c Config) Validate() error {
	var errs []error
	if c.MaxConcurrent < 0 {
		errs = append(errs, fmt.Errorf("max_concurrent (%d) must be >= 0", c.MaxConcurrent))
	}
	if c.QueueSize < 0 {
		errs = append(errs, fmt.Errorf("queue_size (%d) must be >= 0", c.QueueSize))
	}
	if c.QueueTimeout < 0 {
		errs = append(errs, fmt.Errorf("queue_timeout (%s) must be >= 0", c.QueueTimeout))
	}
	if c.QueueSize > 0 && c.QueueTimeout <= 0 {
		errs = append(errs, fmt.Errorf("queue_timeout (%s) must be > 0 when queue_size (%d) > 0", c.QueueTimeout, c.QueueSize))
	}
	return errors.Join(errs...)
}

// Equal reports whether c and other have identical capacity and queue parameters (ignoring NewTimer).
// Router reloads use Equal to decide whether to reuse an existing pool bulkhead across config reloads.
func (c Config) Equal(other Config) bool {
	return c.MaxConcurrent == other.MaxConcurrent &&
		c.QueueSize == other.QueueSize &&
		c.QueueTimeout == other.QueueTimeout
}

type waiter struct {
	ch      chan struct{}
	granted bool
}

// Limiter enforces a bounded concurrency limit with an optional bounded FIFO wait queue.
// When below the concurrency limit, Acquire and Release operate allocation-free.
// Queue order is best-effort FIFO because Go's mutex/select scheduler does not guarantee strict wakeup order.
type Limiter struct {
	maxConcurrent int64
	queueSize     int
	queueTimeout  time.Duration
	newTimer      TimerFactory

	inFlight        atomic.Int64
	peak            atomic.Int64
	queued          atomic.Int64
	shed            atomic.Uint64
	queueTimeouts   atomic.Uint64
	canceledInQueue atomic.Uint64

	mu      sync.Mutex
	waiters []*waiter
}

// New constructs a validated Limiter. If Config.MaxConcurrent == 0, the limiter is unlimited
// while still tracking InFlight and Peak counters cleanly.
func New(cfg Config) (*Limiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	tf := cfg.NewTimer
	if tf == nil {
		tf = defaultNewTimer
	}
	return &Limiter{
		maxConcurrent: int64(cfg.MaxConcurrent),
		queueSize:     cfg.QueueSize,
		queueTimeout:  cfg.QueueTimeout,
		newTimer:      tf,
	}, nil
}

// Permit represents an acquired concurrency slot returned by Limiter.Acquire.
// Callers must invoke Release() on every exit path (typically via defer permit.Release()).
type Permit struct {
	limiter *Limiter
	done    uint32
}

// Release frees the concurrency slot exactly once. Calling Release multiple times or on a zero Permit is a safe no-op.
func (p *Permit) Release() {
	if p == nil || p.limiter == nil {
		return
	}
	if !atomic.CompareAndSwapUint32(&p.done, 0, 1) {
		return
	}
	p.limiter.releaseOne()
}

// Acquire obtains a concurrency Permit or fails immediately with ErrShed, ErrQueueTimeout, or ctx.Err().
// On the fast path (below MaxConcurrent with empty queue), Acquire performs zero heap allocations.
func (l *Limiter) Acquire(ctx context.Context) (Permit, error) {
	if l == nil {
		return Permit{}, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Permit{}, err
		}
	}

	if l.maxConcurrent <= 0 {
		cur := l.inFlight.Add(1)
		updatePeakAtomic(&l.peak, cur)
		return Permit{limiter: l}, nil
	}

	if l.tryAcquireFast() {
		return Permit{limiter: l}, nil
	}

	if l.queueSize <= 0 {
		l.shed.Add(1)
		return Permit{}, ErrShed
	}

	// Slow path with bounded queue.
	l.mu.Lock()
	// Re-check capacity while holding mu (Release modifies waiters/inFlight under mu when queueSize > 0),
	// so a slot freed concurrently cannot cause an unnecessary queue wait or missed wakeup.
	if len(l.waiters) == 0 && l.tryAcquireUnderCap() {
		l.mu.Unlock()
		return Permit{limiter: l}, nil
	}
	if len(l.waiters) >= l.queueSize {
		l.mu.Unlock()
		l.shed.Add(1)
		return Permit{}, ErrShed
	}

	w := &waiter{ch: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.queued.Add(1)
	l.mu.Unlock()

	timer := l.newTimer(l.queueTimeout)
	defer timer.Stop()

	var doneCh <-chan struct{}
	if ctx != nil {
		doneCh = ctx.Done()
	}

	select {
	case <-w.ch:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				// Client canceled concurrently with wakeup; release the granted slot back immediately.
				l.releaseOne()
				return Permit{}, err
			}
		}
		return Permit{limiter: l}, nil

	case <-timer.C():
		l.mu.Lock()
		if w.granted {
			l.mu.Unlock()
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					l.releaseOne()
					return Permit{}, err
				}
			}
			return Permit{limiter: l}, nil
		}
		l.removeWaiterLocked(w)
		l.mu.Unlock()
		l.queueTimeouts.Add(1)
		return Permit{}, ErrQueueTimeout

	case <-doneCh:
		l.mu.Lock()
		if w.granted {
			l.mu.Unlock()
			l.releaseOne()
			return Permit{}, ctx.Err()
		}
		l.removeWaiterLocked(w)
		l.mu.Unlock()
		l.canceledInQueue.Add(1)
		return Permit{}, ctx.Err()
	}
}

func (l *Limiter) tryAcquireFast() bool {
	if l.queueSize > 0 && l.queued.Load() > 0 {
		return false
	}
	return l.tryAcquireUnderCap()
}

func (l *Limiter) tryAcquireUnderCap() bool {
	for {
		cur := l.inFlight.Load()
		if cur >= l.maxConcurrent {
			return false
		}
		if l.inFlight.CompareAndSwap(cur, cur+1) {
			updatePeakAtomic(&l.peak, cur+1)
			return true
		}
	}
}

func (l *Limiter) releaseOne() {
	if l.maxConcurrent <= 0 || l.queueSize <= 0 {
		l.inFlight.Add(-1)
		return
	}

	l.mu.Lock()
	if len(l.waiters) > 0 {
		w := l.waiters[0]
		copy(l.waiters, l.waiters[1:])
		l.waiters[len(l.waiters)-1] = nil
		l.waiters = l.waiters[:len(l.waiters)-1]
		if len(l.waiters) == 0 {
			l.waiters = l.waiters[:0]
		}
		l.queued.Add(-1)
		w.granted = true
		close(w.ch)
		l.mu.Unlock()
		return
	}
	l.inFlight.Add(-1)
	l.mu.Unlock()
}

func (l *Limiter) removeWaiterLocked(w *waiter) {
	for i, item := range l.waiters {
		if item == w {
			copy(l.waiters[i:], l.waiters[i+1:])
			l.waiters[len(l.waiters)-1] = nil
			l.waiters = l.waiters[:len(l.waiters)-1]
			if len(l.waiters) == 0 {
				l.waiters = l.waiters[:0]
			}
			l.queued.Add(-1)
			return
		}
	}
}

// Stats returns a consistent atomic snapshot of concurrency and shedding metrics.
func (l *Limiter) Stats() Stats {
	if l == nil {
		return Stats{}
	}
	return Stats{
		InFlight:        l.inFlight.Load(),
		Peak:            l.peak.Load(),
		Queued:          l.queued.Load(),
		Shed:            l.shed.Load(),
		QueueTimeouts:   l.queueTimeouts.Load(),
		CanceledInQueue: l.canceledInQueue.Load(),
	}
}
