package breaker

import (
	"sync"
	"sync/atomic"
	"time"
)

// Outcome represents the result of one upstream attempt reported via Permit.Done.
type Outcome uint8

const (
	// OutcomeSuccess records a healthy response from the backend instance.
	OutcomeSuccess Outcome = iota
	// OutcomeFailure records an upstream failure (transport error, timeout, or failure status).
	OutcomeFailure
	// OutcomeIgnore releases any HalfOpen slot without recording success or failure
	// (used for client disconnects and non-instance gateway errors).
	OutcomeIgnore
)

const (
	stateShift  = 62
	genMask     = (uint64(1) << stateShift) - 1
	minHOExpiry = 30 * time.Second
)

// Stats holds lock-free atomic telemetry counters for a Breaker.
type Stats struct {
	State          State
	Trips          uint64
	HalfOpenProbes uint64
	Rejections     uint64
}

// Permit represents permission to attempt a single upstream call on a Breaker.
// It is a small value type whose Done method is safe and idempotent when called once or more.
type Permit struct {
	breaker *Breaker
	gen     uint64
	state   State
	done    uint32
}

// Done records the attempt's Outcome. Subsequent calls on the same Permit are no-ops,
// and Permits from an earlier breaker generation never affect the current state.
func (p *Permit) Done(out Outcome) {
	if p == nil || p.breaker == nil {
		return
	}
	if !atomic.CompareAndSwapUint32(&p.done, 0, 1) {
		return
	}
	p.breaker.complete(p.gen, p.state, out)
}

// Breaker is a concurrency-safe per-instance circuit breaker implementing a Closed/Open/HalfOpen
// state machine backed by an approximate 10-bucket sliding failure-ratio window.
type Breaker struct {
	cfg      Config
	disabled bool
	nowFn    func() time.Time
	window   *rollingWindow

	// Packs (State << 62) | generation so the Closed fast path reads both in one atomic load.
	stateGen    atomic.Uint64
	openUntilNs atomic.Int64

	mu             sync.Mutex
	curOpenTimeout time.Duration
	openUntil      time.Time
	hoEnteredAt    time.Time
	hoInFlight     int
	hoSuccesses    int

	trips      atomic.Uint64
	hoProbes   atomic.Uint64
	rejections atomic.Uint64
}

// New validates cfg and constructs a Breaker starting in StateClosed.
func New(cfg Config) (*Breaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	b := &Breaker{
		cfg:            cfg,
		disabled:       !cfg.Enabled,
		nowFn:          nowFn,
		window:         newRollingWindow(cfg.Window, nowFn()),
		curOpenTimeout: cfg.OpenTimeout,
	}
	b.stateGen.Store(packStateGen(StateClosed, 1))
	return b, nil
}

// Allow determines whether an attempt is permitted right now.
// On the healthy Closed fast path it acquires no mutex and allocates zero bytes.
func (b *Breaker) Allow() (Permit, bool) {
	if b == nil {
		return Permit{}, false
	}
	if b.disabled {
		return Permit{breaker: b, state: StateClosed}, true
	}

	sg := b.stateGen.Load()
	st, gen := unpackStateGen(sg)
	if st == StateClosed {
		return Permit{breaker: b, gen: gen, state: StateClosed}, true
	}

	now := b.nowFn()
	if st == StateOpen && now.UnixNano() < b.openUntilNs.Load() {
		b.rejections.Add(1)
		return Permit{}, false
	}

	var cbFrom, cbTo State
	var cbReason string
	var fireCB bool

	b.mu.Lock()
	curSt, curGen := unpackStateGen(b.stateGen.Load())
	if curSt == StateClosed {
		b.mu.Unlock()
		return Permit{breaker: b, gen: curGen, state: StateClosed}, true
	}

	if curSt == StateOpen {
		if now.Before(b.openUntil) {
			b.mu.Unlock()
			b.rejections.Add(1)
			return Permit{}, false
		}
		curGen = nextGen(curGen)
		b.hoEnteredAt = now
		b.hoInFlight = 0
		b.hoSuccesses = 0
		b.stateGen.Store(packStateGen(StateHalfOpen, curGen))
		cbFrom, cbTo, cbReason, fireCB = StateOpen, StateHalfOpen, "open timeout elapsed", true
		curSt = StateHalfOpen
	}

	if curSt == StateHalfOpen {
		hoExpiry := b.cfg.OpenTimeout
		if minHOExpiry > hoExpiry {
			hoExpiry = minHOExpiry
		}
		if !now.Before(b.hoEnteredAt.Add(hoExpiry)) {
			// Half-open generation expired without resolving (e.g., leaked slots); re-open cleanly.
			curGen = nextGen(curGen)
			b.openUntil = now.Add(b.curOpenTimeout)
			b.openUntilNs.Store(b.openUntil.UnixNano())
			b.hoInFlight = 0
			b.hoSuccesses = 0
			b.stateGen.Store(packStateGen(StateOpen, curGen))
			b.trips.Add(1)
			b.rejections.Add(1)
			b.mu.Unlock()
			b.notifyStateChange(StateHalfOpen, StateOpen, "half-open generation expired")
			return Permit{}, false
		}

		if b.hoInFlight < b.cfg.HalfOpenMaxRequests {
			b.hoInFlight++
			b.hoProbes.Add(1)
			b.mu.Unlock()
			if fireCB {
				b.notifyStateChange(cbFrom, cbTo, cbReason)
			}
			return Permit{breaker: b, gen: curGen, state: StateHalfOpen}, true
		}
	}

	b.mu.Unlock()
	if fireCB {
		b.notifyStateChange(cbFrom, cbTo, cbReason)
	}
	b.rejections.Add(1)
	return Permit{}, false
}

func (b *Breaker) complete(permitGen uint64, permitState State, out Outcome) {
	if out == OutcomeIgnore {
		if permitState != StateHalfOpen {
			return
		}
		b.mu.Lock()
		curSt, curGen := unpackStateGen(b.stateGen.Load())
		if curGen == permitGen && curSt == StateHalfOpen && b.hoInFlight > 0 {
			b.hoInFlight--
		}
		b.mu.Unlock()
		return
	}

	st, curGen := unpackStateGen(b.stateGen.Load())
	if curGen != permitGen {
		return
	}

	if permitState == StateClosed && st == StateClosed {
		now := b.nowFn()
		nowNs := now.UnixNano()
		isFailure := out == OutcomeFailure
		b.window.record(nowNs, isFailure)
		if !isFailure {
			return
		}

		total, failed := b.window.counts(nowNs)
		if total < int64(b.cfg.MinRequests) || float64(failed)/float64(total) < b.cfg.FailureRatio {
			return
		}

		b.mu.Lock()
		curSt, latestGen := unpackStateGen(b.stateGen.Load())
		if latestGen != permitGen || curSt != StateClosed {
			b.mu.Unlock()
			return
		}
		now = b.nowFn()
		latestGen = nextGen(latestGen)
		b.curOpenTimeout = b.cfg.OpenTimeout
		b.openUntil = now.Add(b.curOpenTimeout)
		b.openUntilNs.Store(b.openUntil.UnixNano())
		b.stateGen.Store(packStateGen(StateOpen, latestGen))
		b.trips.Add(1)
		b.mu.Unlock()

		b.notifyStateChange(StateClosed, StateOpen, "failure ratio exceeded")
		return
	}

	if permitState != StateHalfOpen {
		return
	}

	var cbFrom, cbTo State
	var cbReason string
	var fireCB bool

	b.mu.Lock()
	curSt, latestGen := unpackStateGen(b.stateGen.Load())
	if latestGen != permitGen || curSt != StateHalfOpen {
		b.mu.Unlock()
		return
	}
	if b.hoInFlight > 0 {
		b.hoInFlight--
	}

	now := b.nowFn()
	if out == OutcomeSuccess {
		b.hoSuccesses++
		if b.hoSuccesses >= b.cfg.HalfOpenSuccesses {
			latestGen = nextGen(latestGen)
			b.curOpenTimeout = b.cfg.OpenTimeout
			b.openUntil = time.Time{}
			b.openUntilNs.Store(0)
			b.hoInFlight = 0
			b.hoSuccesses = 0
			b.window.reset(now.UnixNano())
			b.stateGen.Store(packStateGen(StateClosed, latestGen))
			cbFrom, cbTo, cbReason, fireCB = StateHalfOpen, StateClosed, "half-open successes reached", true
		}
	} else {
		latestGen = nextGen(latestGen)
		if b.curOpenTimeout <= b.cfg.MaxOpenTimeout/2 {
			b.curOpenTimeout *= 2
		} else {
			b.curOpenTimeout = b.cfg.MaxOpenTimeout
		}
		b.openUntil = now.Add(b.curOpenTimeout)
		b.openUntilNs.Store(b.openUntil.UnixNano())
		b.hoInFlight = 0
		b.hoSuccesses = 0
		b.stateGen.Store(packStateGen(StateOpen, latestGen))
		b.trips.Add(1)
		cbFrom, cbTo, cbReason, fireCB = StateHalfOpen, StateOpen, "half-open probe failed", true
	}
	b.mu.Unlock()

	if fireCB {
		b.notifyStateChange(cbFrom, cbTo, cbReason)
	}
}

func (b *Breaker) notifyStateChange(from, to State, reason string) {
	if b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(from, to, reason)
	}
}

// State returns the current breaker state.
func (b *Breaker) State() State {
	if b == nil || b.disabled {
		return StateClosed
	}
	st, _ := unpackStateGen(b.stateGen.Load())
	return st
}

// RetryIn returns the remaining wait time before Open transitions to HalfOpen at now,
// or 0 if not currently Open or already ready to probe.
func (b *Breaker) RetryIn(now time.Time) time.Duration {
	if b == nil || b.disabled {
		return 0
	}
	st, _ := unpackStateGen(b.stateGen.Load())
	if st != StateOpen {
		return 0
	}
	rem := b.openUntilNs.Load() - now.UnixNano()
	if rem <= 0 {
		return 0
	}
	return time.Duration(rem)
}

// Stats returns a point-in-time atomic snapshot of breaker telemetry counters.
func (b *Breaker) Stats() Stats {
	return Stats{
		State:          b.State(),
		Trips:          b.trips.Load(),
		HalfOpenProbes: b.hoProbes.Load(),
		Rejections:     b.rejections.Load(),
	}
}

func packStateGen(st State, gen uint64) uint64 {
	return (uint64(st) << stateShift) | (gen & genMask)
}

func unpackStateGen(sg uint64) (State, uint64) {
	return State(sg >> stateShift), sg & genMask
}

func nextGen(gen uint64) uint64 {
	g := (gen + 1) & genMask
	if g == 0 {
		return 1
	}
	return g
}
