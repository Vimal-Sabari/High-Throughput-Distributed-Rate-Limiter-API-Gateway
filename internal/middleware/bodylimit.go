package middleware

import (
	"io"
	"log/slog"
	"net/http"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// BodyLimit enforces a maximum incoming request body size of maxBytes.
// Requests with a known Content-Length exceeding maxBytes are rejected immediately with
// 413 {"error":"request_too_large"} before reading or acquiring downstream concurrency slots.
// Streaming/chunked bodies are wrapped with http.MaxBytesReader so reading past maxBytes
// aborts the upstream request and returns 413 if response headers have not yet been sent.
// A maxBytes <= 0 disables body size limiting.
func BodyLimit(maxBytes int64, logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return func(next http.Handler) http.Handler {
		if maxBytes <= 0 {
			return next
		}

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ContentLength > maxBytes {
				reqID := RequestIDFromContext(r.Context())
				logging.FromContext(r.Context(), logger).WarnContext(
					r.Context(),
					"request body exceeds max_request_body_bytes",
					slog.Int64("content_length", r.ContentLength),
					slog.Int64("max_bytes", maxBytes),
				)
				reqinfo.FromContext(r.Context()).SetOutcome(reqinfo.OutcomeRequestTooLarge)
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request_too_large", reqID)
				return
			}

			if r.Body != nil && r.Body != http.NoBody {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}

			next.ServeHTTP(w, r)
		})
	}
}
