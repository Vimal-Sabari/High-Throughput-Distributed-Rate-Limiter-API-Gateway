package fallback

import (
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

// AdmitAction instructs Guard whether to call Redis or short-circuit to fallback.
type AdmitAction int

const (
	// UseRedis indicates Redis is healthy and the caller should issue the primary command.
	UseRedis AdmitAction = iota
	// Probe indicates Redis is degraded and this single caller won the right to probe recovery.
	Probe
	// Skip indicates Redis is degraded and the caller should bypass Redis immediately.
	Skip
)

// DetectorConfig configures a process-local Redis health detector.
type DetectorConfig struct {
	FailureThreshold int
	ProbeInterval    time.Duration
	ProbeMaxInterval time.Duration
	InitialDegraded  bool
	InstanceID       string
	Logger           *slog.Logger
	Now              func() time.Time
}

// Detector tracks consecutive Redis failures and gates recovery probes using a single-flight
// atomic CAS so at most one request per probe interval pays a Redis timeout during an outage.
type Detector struct {
	threshold    int64
	baseInterval time.Duration
	maxInterval  time.Duration
	instanceID   string
	logger       *slog.Logger
	nowFn        func() time.Time

	state          atomic.Int32
	consecFailures atomic.Int64
	nextProbeAt    atomic.Int64 // UnixNano of next probe slot, or math.MaxInt64 while a probe is in flight

	mu              sync.Mutex
	probeInterval   time.Duration
	lastLoggedState State

	transDegraded   atomic.Uint64
	transHealthy    atomic.Uint64
	probesAttempted atomic.Uint64
	probesSucceeded atomic.Uint64
	probesFailed    atomic.Uint64
}

// NewDetector validates cfg and constructs a Detector.
func NewDetector(cfg DetectorConfig) (*Detector, error) {
	if cfg.FailureThreshold < 1 {
		return nil, errors.New("fallback: FailureThreshold must be >= 1")
	}
	if cfg.ProbeInterval <= 0 {
		return nil, errors.New("fallback: ProbeInterval must be > 0")
	}
	if cfg.ProbeMaxInterval < cfg.ProbeInterval {
		return nil, errors.New("fallback: ProbeMaxInterval must be >= ProbeInterval")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	d := &Detector{
		threshold:     int64(cfg.FailureThreshold),
		baseInterval:  cfg.ProbeInterval,
		maxInterval:   cfg.ProbeMaxInterval,
		instanceID:    cfg.InstanceID,
		logger:        cfg.Logger,
		nowFn:         nowFn,
		probeInterval: cfg.ProbeInterval,
	}

	if cfg.InitialDegraded {
		d.state.Store(int32(StateDegraded))
		d.lastLoggedState = StateDegraded
		// Seed probe slot to 0 so the very first request can probe recovery immediately
		// rather than delaying by baseInterval or burning FailureThreshold timeouts.
		d.nextProbeAt.Store(0)
	}
	return d, nil
}

// Admit returns UseRedis on the zero-allocation Healthy fast path, or atomically claims
// a single Probe slot when Degraded and nextProbeAt has elapsed.
func (d *Detector) Admit(now time.Time) AdmitAction {
	if State(d.state.Load()) == StateHealthy {
		return UseRedis
	}

	nowNs := now.UnixNano()
	for {
		due := d.nextProbeAt.Load()
		if nowNs < due {
			if State(d.state.Load()) == StateHealthy {
				return UseRedis
			}
			return Skip
		}
		if d.nextProbeAt.CompareAndSwap(due, math.MaxInt64) {
			// Guard against concurrent transition back to Healthy right before our CAS.
			if State(d.state.Load()) == StateHealthy {
				d.nextProbeAt.Store(0)
				return UseRedis
			}
			d.probesAttempted.Add(1)
			return Probe
		}
	}
}

// Report updates detector state based on the outcome of a Redis call.
// Caller context cancellations (KindCanceled) and local key validation errors never count as Redis failures;
// canceled probes immediately release the probe slot so another request can probe.
func (d *Detector) Report(err error, wasProbe bool) {
	if err == nil {
		d.reportSuccess(wasProbe)
		return
	}
	if redisstore.IsKind(err, redisstore.KindCanceled) || errors.Is(err, redisstore.ErrInvalidKeyComponent) {
		if wasProbe {
			nowNs := d.nowFn().UnixNano()
			d.mu.Lock()
			if State(d.state.Load()) == StateDegraded {
				d.nextProbeAt.CompareAndSwap(math.MaxInt64, nowNs)
			}
			d.mu.Unlock()
		}
		return
	}

	now := d.nowFn()
	kind := redisstore.Classify(err).String()

	d.mu.Lock()
	defer d.mu.Unlock()

	if wasProbe {
		d.probesFailed.Add(1)
	}
	failures := d.consecFailures.Add(1)

	if State(d.state.Load()) == StateDegraded {
		if wasProbe {
			nextDelay := d.probeInterval
			if d.lastLoggedState == StateDegraded {
				// Double interval on repeated failed probes up to maxInterval.
				if d.probeInterval <= d.maxInterval/2 {
					d.probeInterval *= 2
				} else {
					d.probeInterval = d.maxInterval
				}
				nextDelay = d.probeInterval
			}
			d.nextProbeAt.Store(now.Add(nextDelay).UnixNano())
		}
		return
	}

	if failures >= d.threshold {
		d.probeInterval = d.baseInterval
		d.nextProbeAt.Store(now.Add(d.baseInterval).UnixNano())
		d.state.Store(int32(StateDegraded))
		d.lastLoggedState = StateDegraded
		d.transDegraded.Add(1)

		if d.logger != nil {
			d.logger.Warn(
				"redis detector transitioned to degraded",
				slog.String("instance", d.instanceID),
				slog.Int64("consecutive_failures", failures),
				slog.String("error_kind", kind),
			)
		}
	}
}

func (d *Detector) reportSuccess(wasProbe bool) {
	if wasProbe {
		d.probesSucceeded.Add(1)
	}
	if State(d.state.Load()) == StateHealthy && d.consecFailures.Load() == 0 {
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.consecFailures.Store(0)
	if State(d.state.Load()) == StateDegraded {
		prevFailures := d.consecFailures.Load()
		d.probeInterval = d.baseInterval
		d.nextProbeAt.Store(0)
		d.state.Store(int32(StateHealthy))
		d.lastLoggedState = StateHealthy
		d.transHealthy.Add(1)

		if d.logger != nil {
			d.logger.Info(
				"redis detector recovered to healthy",
				slog.String("instance", d.instanceID),
				slog.Int64("consecutive_failures", prevFailures),
			)
		}
	}
}

// State returns the current detector health state.
func (d *Detector) State() State {
	return State(d.state.Load())
}

// Stats returns a snapshot of the detector's atomic counters.
func (d *Detector) Stats() DetectorStats {
	return DetectorStats{
		State:                 State(d.state.Load()),
		ConsecutiveFailures:   d.consecFailures.Load(),
		TransitionsToDegraded: d.transDegraded.Load(),
		TransitionsToHealthy:  d.transHealthy.Load(),
		ProbesAttempted:       d.probesAttempted.Load(),
		ProbesSucceeded:       d.probesSucceeded.Load(),
		ProbesFailed:          d.probesFailed.Load(),
	}
}
