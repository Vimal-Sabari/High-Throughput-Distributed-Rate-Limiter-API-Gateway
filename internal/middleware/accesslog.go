package middleware

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/config"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

type statusReader interface {
	Status() int
	Bytes() int64
	WroteHeader() bool
}

// AccessLogObserver observes suppressed error access-log records.
type AccessLogObserver interface {
	IncAccessLogSuppressed(outcome reqinfo.Outcome)
}

// NoopAccessLogObserver is the zero-overhead default observer used when metrics are disabled.
type NoopAccessLogObserver struct{}

// IncAccessLogSuppressed implements AccessLogObserver as a no-op.
func (NoopAccessLogObserver) IncAccessLogSuppressed(reqinfo.Outcome) {}

// AccessLogOptions configures access-log volume control, metrics reporting, and deterministic time.
type AccessLogOptions struct {
	Config   config.LogConfig
	Observer AccessLogObserver
	Now      func() time.Time
}

// AccessLog attaches reqinfo.Info, wraps w with status/byte tracking, and logs every completed request.
// Only the cleaned URL path (never the query string) is logged to avoid leaking tokens or PII in logs.
func AccessLog(logger *slog.Logger) func(http.Handler) http.Handler {
	return AccessLogWithOptions(logger, AccessLogOptions{})
}

// AccessLogWithOptions works like AccessLog with configurable volume control and observer reporting.
func AccessLogWithOptions(logger *slog.Logger, opts AccessLogOptions) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	obs := opts.Observer
	if obs == nil {
		obs = NoopAccessLogObserver{}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	mode := opts.Config.AccessLogMode
	if mode == "" {
		mode = config.AccessLogModeAll
	}
	slowThreshold := opts.Config.AccessLogSlowThreshold
	if slowThreshold <= 0 {
		slowThreshold = 1 * time.Second
	}
	sampleRate := opts.Config.AccessLogSampleRate
	var errLimiter *logging.ErrorLogLimiter
	if opts.Config.AccessLogMaxPerSecond > 0 {
		errLimiter = logging.NewErrorLogLimiter(opts.Config.AccessLogMaxPerSecond)
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := nowFn()
			info := &reqinfo.Info{Start: start}
			rec := &responseRecorder{w: w}
			r2 := r.WithContext(reqinfo.NewContext(r.Context(), info))

			completed := false
			defer func() {
				end := nowFn()
				dur := end.Sub(start)
				if dur < 0 {
					dur = 0
				}

				status := rec.status
				if !completed {
					if !rec.wroteHeader {
						if errors.Is(r2.Context().Err(), context.Canceled) {
							info.SetOutcome(reqinfo.OutcomeClientCanceled)
						} else {
							status = http.StatusInternalServerError
							info.SetOutcome(reqinfo.OutcomePanic)
						}
					} else if info.Outcome == "" && info.Attempts == 0 {
						info.SetOutcome(reqinfo.OutcomePanic)
					}
				} else if !rec.wroteHeader {
					if r2.Context().Err() == nil {
						status = http.StatusOK
					} else {
						status = 0
					}
				}
				info.SetResult(status, rec.bytes)

				if mode == config.AccessLogModeOff {
					return
				}

				reqID := RequestIDFromContext(r2.Context())
				if mode == config.AccessLogModeErrorsAndSlow {
					if status < http.StatusBadRequest && dur < slowThreshold && !logging.ShouldSample(reqID, sampleRate) {
						return
					}
				}

				// Omit outcome only on non-pipeline local endpoints (e.g. /healthz 200) where no gateway layer acted.
				hasOutcome := info.Outcome != "" || info.Attempts > 0 || info.Route != "" || status >= http.StatusBadRequest || status == 0
				var outcome reqinfo.Outcome
				if hasOutcome {
					outcome = info.ResolvedOutcome()
				}

				var suppressed int64
				if status >= http.StatusBadRequest && errLimiter != nil {
					capOutcome := outcome
					if capOutcome == "" {
						capOutcome = reqinfo.OutcomeUnknown
					}
					var emit bool
					emit, suppressed = errLimiter.Allow(capOutcome, end)
					if !emit {
						obs.IncAccessLogSuppressed(capOutcome)
						return
					}
				}

				level := slog.LevelInfo
				if status >= http.StatusInternalServerError {
					level = slog.LevelWarn
				}

				cleaned := logging.CleanPath(r.URL.Path)
				loggedPath, truncated := logging.TruncatePath(cleaned, logging.MaxAccessLogPathBytes)

				var buf [20]slog.Attr
				attrs := buf[:0]
				if reqID != "" {
					attrs = append(attrs, slog.String("request_id", reqID))
				}
				attrs = append(attrs,
					slog.String("method", r.Method),
					slog.String("path", loggedPath),
				)
				if truncated {
					attrs = append(attrs, slog.Bool("path_truncated", true))
				}
				attrs = append(attrs,
					slog.Int("status", status),
					slog.Int64("bytes", rec.bytes),
					slog.Float64("duration_ms", float64(dur.Nanoseconds())/1e6),
				)
				if info.Route != "" {
					attrs = append(attrs, slog.String("route", info.Route))
				}
				if info.Pool != "" {
					attrs = append(attrs, slog.String("pool", info.Pool))
				}
				if info.Upstream != "" {
					attrs = append(attrs, slog.String("upstream", info.Upstream))
				}
				if outcome != "" {
					attrs = append(attrs, slog.String("outcome", string(outcome)))
				}
				if info.Policy != "" {
					attrs = append(attrs, slog.String("policy", info.Policy))
				}
				if info.ClientType != "" {
					attrs = append(attrs, slog.String("client_type", info.ClientType))
				}
				if info.ClientType == "key" && info.KeyLabel != "" {
					attrs = append(attrs, slog.String("api_key_label", info.KeyLabel))
				}
				if info.Decision != "" {
					attrs = append(attrs, slog.String("ratelimit", info.Decision))
				}
				if info.DecisionSource != "" {
					attrs = append(attrs, slog.String("ratelimit_source", info.DecisionSource))
				}
				if info.Attempts > 0 {
					attrs = append(attrs,
						slog.Int("attempts", info.Attempts),
						slog.Float64("upstream_duration_ms", float64(info.UpstreamTime.Nanoseconds())/1e6),
					)
				}
				if r.RemoteAddr != "" {
					attrs = append(attrs, slog.String("remote_addr", r.RemoteAddr))
				}
				if suppressed > 0 {
					attrs = append(attrs, slog.Int64("suppressed", suppressed))
				}

				logger.LogAttrs(r2.Context(), level, "request", attrs...)
			}()

			next.ServeHTTP(rec, r2)
			completed = true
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
