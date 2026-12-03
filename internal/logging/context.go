package logging

import (
	"context"
	"io"
	"log/slog"
)

type ctxKey struct{}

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

// HasContext reports whether ctx already carries a logger attached by NewContext.
func HasContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	l, _ := ctx.Value(ctxKey{}).(*slog.Logger)
	return l != nil
}

// FromContext returns the logger stored in ctx (typically carrying instance and request_id).
// When absent, it returns the first non-nil fallback logger, or a discard logger.
func FromContext(ctx context.Context, fallback ...*slog.Logger) *slog.Logger {
	if ctx != nil {
		if l, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok && l != nil {
			return l
		}
	}
	for _, fb := range fallback {
		if fb != nil {
			return fb
		}
	}
	return discardLogger
}
