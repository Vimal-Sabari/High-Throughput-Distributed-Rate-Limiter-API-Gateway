package middleware

import (
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

type statusReader interface {
	Status() int
	Bytes() int64
	WroteHeader() bool
}

// AccessLog creates a single per-request reqinfo.Info and single response-writer wrapper,
// runs downstream handlers, copies final status/bytes into Info, and emits one structured log entry.
// Only r.URL.Path is logged (never the query string) to avoid leaking tokens or PII in logs.
func AccessLog(logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			info := &reqinfo.Info{Start: start}
			rec := &responseRecorder{w: w}
			r2 := r.WithContext(reqinfo.NewContext(r.Context(), info))

			next.ServeHTTP(rec, r2)

			status := rec.status
			if !rec.wroteHeader && r2.Context().Err() == nil {
				status = http.StatusOK
			}
			info.SetResult(status, rec.bytes)

			logger.InfoContext(
				r2.Context(),
				"http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", status),
				slog.Int64("bytes", rec.bytes),
				slog.Duration("duration", time.Since(start)),
				slog.String("request_id", RequestIDFromContext(r2.Context())),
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

func (rw *responseRecorder) Status() int       { return rw.status }
func (rw *responseRecorder) Bytes() int64      { return rw.bytes }
func (rw *responseRecorder) WroteHeader() bool { return rw.wroteHeader }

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
