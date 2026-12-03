package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/router"
)

// ErrAttemptTimeout indicates an upstream attempt failed to return response headers within header_timeout.
var ErrAttemptTimeout = errors.New("proxy: upstream response header timeout")

type attemptTimeoutError struct {
	timeout time.Duration
}

func (e attemptTimeoutError) Error() string {
	return fmt.Sprintf("%s (%s)", ErrAttemptTimeout.Error(), e.timeout)
}

func (e attemptTimeoutError) Unwrap() []error {
	return []error{ErrAttemptTimeout, context.DeadlineExceeded}
}

// AttemptTimeoutTransport enforces per-attempt response header timeouts via time.AfterFunc
// rather than context.WithTimeout so an active streaming body is never truncated once response
// headers arrive. Closing the returned response body cancels the derived attempt context cleanly.
type AttemptTimeoutTransport struct {
	base                 http.RoundTripper
	defaultHeaderTimeout time.Duration
}

// NewAttemptTimeoutTransport wraps base with per-attempt response header deadlines.
// Pool-level header_timeout takes precedence over defaultHeaderTimeout when set.
func NewAttemptTimeoutTransport(base http.RoundTripper, defaultHeaderTimeout time.Duration) *AttemptTimeoutTransport {
	return &AttemptTimeoutTransport{
		base:                 base,
		defaultHeaderTimeout: defaultHeaderTimeout,
	}
}

// RoundTrip runs one upstream attempt with a header_timeout timer stopped on header arrival.
func (t *AttemptTimeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.base == nil {
		return nil, errors.New("proxy: AttemptTimeoutTransport has nil base RoundTripper")
	}

	headerTimeout := t.defaultHeaderTimeout
	if match, ok := router.FromContext(req.Context()); ok && match.Pool != nil && match.Pool.HeaderTimeout > 0 {
		headerTimeout = match.Pool.HeaderTimeout
	}
	if headerTimeout <= 0 {
		return t.base.RoundTrip(req)
	}

	parentCtx := req.Context()
	attemptCtx, cancelAttempt := context.WithCancelCause(parentCtx)

	var headersDone atomic.Bool
	timer := time.AfterFunc(headerTimeout, func() {
		if headersDone.CompareAndSwap(false, true) {
			cancelAttempt(ErrAttemptTimeout)
		}
	})

	resp, err := t.base.RoundTrip(req.WithContext(attemptCtx))
	if err != nil {
		headersDone.CompareAndSwap(false, true)
		timer.Stop()

		// Distinguish causes cleanly BEFORE cleaning up attemptCtx.
		parentErr := parentCtx.Err()
		cause := context.Cause(attemptCtx)
		cancelAttempt(nil)

		if errors.Is(parentErr, context.Canceled) {
			return nil, context.Canceled
		}
		if errors.Is(parentErr, context.DeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		if errors.Is(cause, ErrAttemptTimeout) {
			return nil, attemptTimeoutError{timeout: headerTimeout}
		}
		return nil, err
	}

	// Response headers arrived in time: stop timer immediately and wrap Body.Close so
	// streaming bodies run until EOF, client disconnect, or total route/request deadline.
	headersDone.Store(true)
	timer.Stop()

	if resp == nil || resp.Body == nil {
		cancelAttempt(nil)
		return resp, nil
	}
	resp.Body = &cancelOnCloseBody{
		ReadCloser: resp.Body,
		cancel:     cancelAttempt,
	}
	return resp, nil
}

type cancelOnCloseBody struct {
	io.ReadCloser
	cancel context.CancelCauseFunc
}

func (b *cancelOnCloseBody) Close() error {
	err := b.ReadCloser.Close()
	if b.cancel != nil {
		b.cancel(nil)
	}
	return err
}
