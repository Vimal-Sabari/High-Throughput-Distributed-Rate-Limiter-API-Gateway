package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/bits"
	"net/http"
	"sync"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/breaker"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/upstream"
)

const drainLimitBytes = 4096

type replayBodyKey struct{}

type replayBodyInfo struct {
	retryable bool
	body      []byte // nil when bodyless
}

// withReplayBodyInfo stores optional pre-buffered request body info for retries.
func withReplayBodyInfo(ctx context.Context, info replayBodyInfo) context.Context {
	return context.WithValue(ctx, replayBodyKey{}, info)
}

func replayBodyFromContext(ctx context.Context) (replayBodyInfo, bool) {
	if ctx == nil {
		return replayBodyInfo{}, false
	}
	info, ok := ctx.Value(replayBodyKey{}).(replayBodyInfo)
	return info, ok
}

type poolBudgetKey struct {
	name         string
	budgetRatio  float64
	minPerSecond int
}

// RetryOption customizes RetryTransport timing and randomness for deterministic tests.
type RetryOption func(*RetryTransport)

// WithRetryRand overrides the jitter random source used by BackoffDelay.
func WithRetryRand(fn func(int64) int64) RetryOption {
	return func(t *RetryTransport) {
		if fn != nil {
			t.randFn = fn
		}
	}
}

// WithRetrySleep overrides the backoff sleep function used between attempts.
func WithRetrySleep(fn func(context.Context, time.Duration) error) RetryOption {
	return func(t *RetryTransport) {
		if fn != nil {
			t.sleepFn = fn
		}
	}
}

// WithRetryClock overrides the clock used by per-pool RetryBudget and deadline checks.
func WithRetryClock(fn func() time.Time) RetryOption {
	return func(t *RetryTransport) {
		if fn != nil {
			t.nowFn = fn
		}
	}
}

// WithUpstreamObserver attaches an UpstreamObserver to report retry counts, budget
// exhaustion, and per-attempt outcomes.
func WithUpstreamObserver(obs UpstreamObserver) RetryOption {
	return func(t *RetryTransport) {
		if obs != nil {
			t.obs = obs
		}
	}
}

// RetryTransport wraps a BreakerTransport to execute budgeted, jittered retries onto
// distinct pool instances when all safety preconditions hold.
type RetryTransport struct {
	next                 http.RoundTripper
	logger               *slog.Logger
	randFn               func(int64) int64
	sleepFn              func(context.Context, time.Duration) error
	nowFn                func() time.Time
	defaultHeaderTimeout time.Duration
	obs                  UpstreamObserver

	budgetsMu sync.RWMutex
	budgets   map[string]budgetEntry
}

type budgetEntry struct {
	key    poolBudgetKey
	budget *RetryBudget
}

// NewRetryTransport wraps next (typically *BreakerTransport) with per-pool retry logic.
func NewRetryTransport(next http.RoundTripper, logger *slog.Logger, opts ...RetryOption) *RetryTransport {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	rt := &RetryTransport{
		next:    next,
		logger:  logger,
		sleepFn: SleepContext,
		nowFn:   time.Now,
		obs:     NoopUpstreamObserver{},
		budgets: make(map[string]budgetEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(rt)
		}
	}
	return rt
}

func (t *RetryTransport) budgetForPool(p *upstream.Pool) *RetryBudget {
	wantKey := poolBudgetKey{
		name:         p.Name,
		budgetRatio:  p.Retry.BudgetRatio,
		minPerSecond: p.Retry.BudgetMinPerSecond,
	}

	t.budgetsMu.RLock()
	ent, ok := t.budgets[p.Name]
	t.budgetsMu.RUnlock()
	if ok && ent.key == wantKey {
		return ent.budget
	}

	t.budgetsMu.Lock()
	defer t.budgetsMu.Unlock()
	ent, ok = t.budgets[p.Name]
	if ok && ent.key == wantKey {
		return ent.budget
	}
	nb := NewRetryBudget(p.Retry.BudgetRatio, p.Retry.BudgetMinPerSecond)
	t.budgets[p.Name] = budgetEntry{key: wantKey, budget: nb}
	return nb
}

// RoundTrip executes the first attempt on the initial PickWithExclude instance and retries
// on distinct instances according to the pool's RetryPolicy and RetryBudget.
func (t *RetryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.next == nil {
		return nil, errors.New("proxy: RetryTransport has nil next RoundTripper")
	}

	match, hasMatch := router.FromContext(req.Context())
	firstAtt, hasAtt := AttemptFromContext(req.Context())
	if !hasMatch || match.Pool == nil || !hasAtt || firstAtt.Instance == nil {
		return t.next.RoundTrip(req)
	}

	pool := match.Pool
	budget := t.budgetForPool(pool)
	budget.RecordRequest(t.nowFn())

	bodyInfo, hasBodyInfo := replayBodyFromContext(req.Context())
	isReplayable := pool.Retry.Enabled &&
		pool.Retry.MaxAttempts > 1 &&
		pool.Retry.Methods[req.Method] &&
		isRequestBodyReplayable(req, bodyInfo, hasBodyInfo)

	excludeMask := uint64(1) << uint(firstAtt.Instance.Index)
	curInst := firstAtt.Instance
	curPermit := firstAtt.Permit

	for attempt := 1; ; attempt++ {
		attemptReq := req
		if attempt > 1 {
			attemptReq = req.Clone(req.Context())
			attemptReq.RequestURI = ""
			attemptReq.URL.Scheme = curInst.URL.Scheme
			attemptReq.URL.Host = curInst.URL.Host
			attemptReq.Host = curInst.URL.Host
			if hasBodyInfo && bodyInfo.body != nil {
				bCopy := bodyInfo.body
				attemptReq.Body = io.NopCloser(bytes.NewReader(bCopy))
				attemptReq.ContentLength = int64(len(bCopy))
				attemptReq.GetBody = func() (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(bCopy)), nil
				}
			}
		}

		if attempt > 1 || (pool.BreakerCfg.FailureStatuses != nil && firstAtt.FailureStatuses == nil) {
			attCtx := WithAttempt(attemptReq.Context(), &AttemptState{
				Instance:        curInst,
				Permit:          curPermit,
				FailureStatuses: pool.BreakerCfg.FailureStatuses,
			})
			attemptReq = attemptReq.WithContext(attCtx)
		}

		resp, err := t.next.RoundTrip(attemptReq)

		if !isReplayable || attempt >= pool.Retry.MaxAttempts {
			return resp, err
		}
		retryable, reason := isRetryableFailure(req.Context(), resp, err, pool.Retry.Statuses)
		if !retryable {
			return resp, err
		}
		if req.Context().Err() != nil {
			return resp, err
		}
		if bits.OnesCount64(excludeMask) >= len(pool.Instances) {
			return resp, err
		}

		delay := BackoffDelay(attempt, pool.Retry.BackoffBase, pool.Retry.BackoffMax, t.randFn)
		if dl, hasDL := req.Context().Deadline(); hasDL {
			if !t.nowFn().Add(delay).Before(dl) {
				return resp, err
			}
		}

		// Select an alternate instance before draining resp or sleeping so an unavailable pool
		// preserves the intact last response/error for the client.
		nextInst, nextRes := pool.PickWithExclude(excludeMask)
		if nextInst == nil || nextInst.URL == nil {
			return resp, err
		}
		if !budget.AllowRetry(t.nowFn()) {
			nextRes.Permit.Done(breaker.OutcomeIgnore)
			t.obs.IncRetryBudgetExhausted(pool.Name)
			return resp, err
		}

		drainAndClose(resp)

		if sleepErr := t.sleepFn(req.Context(), delay); sleepErr != nil {
			nextRes.Permit.Done(breaker.OutcomeIgnore)
			return nil, sleepErr
		}

		t.obs.IncUpstreamRetry(pool.Name)
		pCopy := nextRes.Permit
		curInst = nextInst
		curPermit = &pCopy
		excludeMask |= uint64(1) << uint(nextInst.Index)

		logging.FromContext(req.Context(), t.logger).DebugContext(
			req.Context(),
			"retrying request on alternate upstream instance",
			slog.Int("attempt", attempt+1),
			slog.String("upstream", nextInst.URL.Host),
			slog.String("reason", reason),
		)
	}
}

func isRequestBodyReplayable(req *http.Request, info replayBodyInfo, hasInfo bool) bool {
	if req.Body == nil || req.Body == http.NoBody || req.ContentLength == 0 {
		return true
	}
	return hasInfo && info.retryable
}

func isRetryableFailure(ctx context.Context, resp *http.Response, err error, retryStatuses map[int]bool) (bool, string) {
	if err != nil {
		if errors.Is(err, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled)) {
			return false, ""
		}
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return false, ""
		}
		if errors.Is(err, ErrAttemptTimeout) {
			return true, "attempt_timeout"
		}
		return true, "transport_error"
	}
	if resp != nil && retryStatuses[resp.StatusCode] {
		return true, "retry_status"
	}
	return false, ""
}

func drainAndClose(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.CopyN(io.Discard, resp.Body, drainLimitBytes)
	_ = resp.Body.Close()
}
