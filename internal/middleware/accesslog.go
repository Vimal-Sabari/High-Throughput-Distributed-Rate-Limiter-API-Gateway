package middleware

import (
	"io"
	"log/slog"
	"net/http"
	"time"
)

// AccessLog emits one structured log entry per request after the downstream handler finishes.
// Only r.URL.Path is logged (never the query string) to avoid leaking tokens or PII in logs.
func AccessLog(logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &responseRecorder{w: w}

			next.ServeHTTP(rec, r)

			status := rec.status
			if !rec.wroteHeader && r.Context().Err() == nil {
				status = http.StatusOK
			}

			logger.InfoContext(
				r.Context(),
				"http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", status),
				slog.Int64("bytes", rec.bytes),
				slog.Duration("duration", time.Since(start)),
				slog.String("request_id", RequestIDFromContext(r.Context())),
				slog.String("remote_addr", r.RemoteAddr),
			)
		})
	}
}

type responseRecorder struct {
	w           http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

func (rw *responseRecorder) Header() http.Header {
	return rw.w.Header()
}

func (rw *responseRecorder) WriteHeader(statusCode int) {
	if rw.wroteHeader {
		return
	}
	rw.status = statusCode
	rw.wroteHeader = true
	rw.w.WriteHeader(statusCode)
}

func (rw *responseRecorder) Write(p []byte) (int, error) {
	if !rw.wroteHeader {
		rw.status = http.StatusOK
		rw.wroteHeader = true
	}
	n, err := rw.w.Write(p)
	rw.bytes += int64(n)
	return n, err
}

// Flush forwards streaming flushes to the underlying ResponseWriter.
func (rw *responseRecorder) Flush() {
	_ = http.NewResponseController(rw.w).Flush()
}

// Unwrap exposes the underlying ResponseWriter so http.ResponseController works transparently.
func (rw *responseRecorder) Unwrap() http.ResponseWriter {
	return rw.w
}
