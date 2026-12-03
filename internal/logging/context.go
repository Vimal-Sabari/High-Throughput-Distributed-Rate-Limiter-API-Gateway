package logging

import (
	"context"
	"io"
	"log/slog"
	"sync"
)

type ctxKey struct{}
type lazyCtxKey struct{}

type lazyLogger struct {
	base      *slog.Logger
	requestID string
	once      sync.Once
	resolved  *slog.Logger
}

func (l *lazyLogger) resolve() *slog.Logger {
	l.once.Do(func() {
		if l.base == nil {
			return
		}
		if l.requestID != "" {
			l.resolved = l.base.With(slog.String("request_id", l.requestID))
			return
		}
		l.resolved = l.base
	})
	return l.resolved
}

var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// NewContext attaches a request-scoped *slog.Logger to ctx.
func NewContext(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, logger)
}

// NewLazyContext attaches base and requestID to ctx without eagerly cloning base's slog.Handler;
// base.With(slog.String("request_id", requestID)) is constructed lazily only if FromContext is called.
func NewLazyContext(ctx context.Context, base *slog.Logger, requestID string) context.Context {
	if base == nil {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, lazyCtxKey{}, &lazyLogger{
		base:      base,
		requestID: requestID,
	})
}

// HasContext reports whether ctx carries a request-scoped logger (eager or lazy).
func HasContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if l, _ := ctx.Value(ctxKey{}).(*slog.Logger); l != nil {
		return true
	}
	ll, _ := ctx.Value(lazyCtxKey{}).(*lazyLogger)
	return ll != nil && ll.base != nil
}

// FromContext returns the logger stored in ctx (typically carrying instance and request_id).
// When absent, it returns the first non-nil fallback logger, or a discard logger.
func FromContext(ctx context.Context, fallback ...*slog.Logger) *slog.Logger {
	if ctx != nil {
		if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok && l != nil {
			return l
		}
		if ll, ok := ctx.Value(lazyCtxKey{}).(*lazyLogger); ok && ll != nil {
			if l := ll.resolve(); l != nil {
				return l
			}
		}
	}
	for _, fb := range fallback {
		if fb != nil {
			return fb
		}
	}
	return discardLogger
}
