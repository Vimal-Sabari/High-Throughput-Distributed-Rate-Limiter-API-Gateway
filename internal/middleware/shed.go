package middleware

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/overload"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// BulkheadLookupFunc resolves the per-pool bulkhead limiter and pool name from request context.
type BulkheadLookupFunc func(ctx context.Context) (*overload.Limiter, string, bool)

// GlobalShed enforces global in-flight concurrency and optional bounded wait queueing via limiter.
// Permits are strictly released via defer across normal returns, panics, and http.ErrAbortHandler.
func GlobalShed(limiter *overload.Limiter, logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return func(next http.Handler) http.Handler {
		if limiter == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serveWithLimiter(w, r, next, limiter, "overloaded", "", logger)
		})
	}
}

// PoolBulkhead enforces per-pool concurrency and queueing after route matching and rate limiting,
// so rejected rate-limited (429) or unmatched (404) requests do not consume upstream pool capacity.
func PoolBulkhead(lookup BulkheadLookupFunc, logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return func(next http.Handler) http.Handler {
		if lookup == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			lim, poolName, ok := lookup(r.Context())
			if !ok || lim == nil {
				next.ServeHTTP(w, r)
				return
			}
			serveWithLimiter(w, r, next, lim, "pool_overloaded", poolName, logger)
		})
	}
}

func serveWithLimiter(
	w http.ResponseWriter,
	r *http.Request,
	next http.Handler,
	lim *overload.Limiter,
	shedErrorCode string,
	poolName string,
	logger *slog.Logger,
) {
	permit, err := lim.Acquire(r.Context())
	if err != nil {
		info := reqinfo.FromContext(r.Context())
		reqID := RequestIDFromContext(r.Context())
		reqLogger := logging.FromContext(r.Context(), logger)
		switch {
		case errors.Is(err, overload.ErrShed):
			if shedErrorCode == "pool_overloaded" {
				info.SetOutcome(reqinfo.OutcomeShedPoolOverloaded)
			} else {
				info.SetOutcome(reqinfo.OutcomeShedOverloaded)
			}
			reqLogger.WarnContext(
				r.Context(),
				"request shed by concurrency limiter",
				slog.String("error_code", shedErrorCode),
				slog.String("pool", poolName),
			)
			w.Header().Set("Retry-After", "1")
			writeJSONError(w, http.StatusServiceUnavailable, shedErrorCode, reqID)
		case errors.Is(err, overload.ErrQueueTimeout):
			info.SetOutcome(reqinfo.OutcomeShedQueueTimeout)
			reqLogger.WarnContext(
				r.Context(),
				"request timed out waiting in overload queue",
				slog.String("pool", poolName),
			)
			w.Header().Set("Retry-After", "1")
			writeJSONError(w, http.StatusServiceUnavailable, "queue_timeout", reqID)
		default:
			info.SetOutcome(reqinfo.OutcomeClientCanceled)
			reqLogger.DebugContext(
				r.Context(),
				"request canceled while waiting for concurrency slot",
				slog.String("pool", poolName),
			)
		}
		return
	}
	defer permit.Release()

	next.ServeHTTP(w, r)
}
