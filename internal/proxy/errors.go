package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/middleware"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

type errorResponse struct {
	Error     string `json:"error"`
	RequestID string `json:"request_id,omitempty"`
}

// newErrorHandler maps upstream transport failures to safe, bounded HTTP error responses.
// Internal error details are logged server-side and never exposed to clients.
func newErrorHandler(logger *slog.Logger) func(http.ResponseWriter, *http.Request, error) {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return func(w http.ResponseWriter, r *http.Request, err error) {
		reqID := middleware.RequestIDFromContext(r.Context())
		reqLogger := logging.FromContext(r.Context(), logger)
		info := reqinfo.FromContext(r.Context())

		if errors.Is(err, context.Canceled) {
			info.SetOutcome(reqinfo.OutcomeClientCanceled)
			reqLogger.DebugContext(
				r.Context(),
				"upstream request canceled by client",
				slog.String("method", r.Method),
				slog.String("path", logging.CleanPath(r.URL.Path)),
			)
			return
		}

		var maxBytesErr *http.MaxBytesError
		status := http.StatusBadGateway
		clientMsg := "bad gateway"
		switch {
		case errors.As(err, &maxBytesErr):
			status = http.StatusRequestEntityTooLarge
			clientMsg = "request_too_large"
			info.SetOutcome(reqinfo.OutcomeRequestTooLarge)
		case errors.Is(err, ErrAttemptTimeout):
			status = http.StatusGatewayTimeout
			clientMsg = "gateway timeout"
			info.SetOutcome(reqinfo.OutcomeUpstreamTimeout)
		case errors.Is(err, context.DeadlineExceeded):
			status = http.StatusGatewayTimeout
			clientMsg = "gateway timeout"
			info.SetOutcome(reqinfo.OutcomeDeadlineExceeded)
		default:
			info.SetOutcome(reqinfo.OutcomeUpstreamError)
		}

		reqLogger.ErrorContext(
			r.Context(),
			"upstream proxy error",
			slog.Int("status", status),
			slog.String("method", r.Method),
			slog.String("path", logging.CleanPath(r.URL.Path)),
			slog.Any("error", err),
		)

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(errorResponse{
			Error:     clientMsg,
			RequestID: reqID,
		})
	}
}
