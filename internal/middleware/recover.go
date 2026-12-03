package middleware

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// Recover catches panics from downstream handlers, logs the panic value and stack trace,
// and returns a 500 JSON response if no bytes or headers have been written yet.
// http.ErrAbortHandler is always re-panicked unchanged as required by net/http.
func Recover(logger *slog.Logger) func(http.Handler) http.Handler {
	return RecoverWithHook(logger, nil)
}

// RecoverWithHook behaves like Recover and invokes onPanic (when non-nil) for every recovered
// panic (excluding http.ErrAbortHandler).
func RecoverWithHook(logger *slog.Logger, onPanic func()) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tw := &writeTracker{w: w}

			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				// net/http uses ErrAbortHandler as a sentinel to abort a response mid-stream
				// without logging a stack trace or writing a 500 status.
				if rec == http.ErrAbortHandler {
					panic(rec)
				}

				if onPanic != nil {
					onPanic()
				}
				reqinfo.FromContext(r.Context()).SetOutcome(reqinfo.OutcomePanic)

				reqID := RequestIDFromContext(r.Context())
				if reqID == "" {
					reqID = w.Header().Get(RequestIDHeader)
				}

				reqLogger := logging.FromContext(r.Context(), logger)
				if !logging.HasContext(r.Context()) && reqID != "" {
					reqLogger = reqLogger.With(slog.String("request_id", reqID))
				}
				reqLogger.ErrorContext(
					r.Context(),
					"panic recovered",
					slog.Any("panic", rec),
					slog.String("stack", string(debug.Stack())),
				)

				if !tw.wrote {
					w.Header().Set("Content-Type", "application/json; charset=utf-8")
					w.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(w).Encode(struct {
						Error     string `json:"error"`
						RequestID string `json:"request_id,omitempty"`
					}{
						Error:     "internal server error",
						RequestID: reqID,
					})
				}
			}()

			next.ServeHTTP(tw, r)
		})
	}
}

type writeTracker struct {
	w     http.ResponseWriter
	wrote bool
}

func (t *writeTracker) Header() http.Header {
	return t.w.Header()
}

func (t *writeTracker) WriteHeader(statusCode int) {
	t.wrote = true
	t.w.WriteHeader(statusCode)
}

func (t *writeTracker) Write(p []byte) (int, error) {
	t.wrote = true
	return t.w.Write(p)
}

func (t *writeTracker) Flush() {
	_ = http.NewResponseController(t.w).Flush()
}

func (t *writeTracker) Unwrap() http.ResponseWriter {
	return t.w
}
