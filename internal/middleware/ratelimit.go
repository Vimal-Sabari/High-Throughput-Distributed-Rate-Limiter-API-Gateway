package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// RateLimitObserver observes per-request rate-limit evaluation decisions and duration.
type RateLimitObserver interface {
	ObserveRateLimit(policyID, result, source string, d time.Duration)
}

// NoopRateLimitObserver is the zero-overhead default used when metrics are disabled.
type NoopRateLimitObserver struct{}

// ObserveRateLimit implements RateLimitObserver as a no-op.
func (NoopRateLimitObserver) ObserveRateLimit(string, string, string, time.Duration) {}

// RoutePolicyContext carries the matched route ID, default policy ID, and active policy Registry.
type RoutePolicyContext struct {
	RouteID       string
	DefaultPolicy string
	Registry      *policy.Registry
}

// RouteLookupFunc extracts RoutePolicyContext from the request context.
type RouteLookupFunc func(ctx context.Context) (RoutePolicyContext, bool)

// RateLimit enforces per-client, per-policy rate limits between the router and proxy layers.
func RateLimit(lookup RouteLookupFunc, trustedProxies []netip.Prefix, logger *slog.Logger) func(http.Handler) http.Handler {
	return RateLimitWithObserver(lookup, trustedProxies, nil, nil, logger)
}

// RateLimitWithObserver works like RateLimit while emitting decision metrics to obs and populating reqinfo.Info.
func RateLimitWithObserver(lookup RouteLookupFunc, trustedProxies []netip.Prefix, obs RateLimitObserver, nowFn func() time.Time, logger *slog.Logger) func(http.Handler) http.Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if obs == nil {
		obs = NoopRateLimitObserver{}
	}
	if nowFn == nil {
		nowFn = time.Now
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if lookup == nil {
				next.ServeHTTP(w, r)
				return
			}
			rpc, ok := lookup(r.Context())
			if !ok || rpc.Registry == nil {
				next.ServeHTTP(w, r)
				return
			}

			reqID := RequestIDFromContext(r.Context())
			info := reqinfo.FromContext(r.Context())
			rlStart := nowFn()

			client, shouldLimit, err := policy.Identify(r, rpc.DefaultPolicy, rpc.Registry.APIKeys(), trustedProxies)
			if err != nil {
				reqLogger := logging.FromContext(r.Context(), logger)
				if errors.Is(err, policy.ErrInvalidAPIKey) {
					info.SetRateLimit("none", "key", "", "unauthorized", "none")
					info.SetOutcome(reqinfo.OutcomeUnauthorized)
					obs.ObserveRateLimit("none", "unauthorized", "none", nowFn().Sub(rlStart))
					reqLogger.WarnContext(
						r.Context(),
						"rejected invalid api key",
						slog.String("route_id", rpc.RouteID),
					)
					writeJSONError(w, http.StatusUnauthorized, "invalid_api_key", reqID)
					return
				}
				info.SetRateLimit("none", "", "", "error", "none")
				info.SetOutcome(reqinfo.OutcomeLimiterUnavailable)
				obs.ObserveRateLimit("none", "error", "none", nowFn().Sub(rlStart))
				reqLogger.ErrorContext(
					r.Context(),
					"client identification failed",
					slog.String("route_id", rpc.RouteID),
					slog.Any("error", err),
				)
				writeJSONError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", reqID)
				return
			}

			if !shouldLimit {
				next.ServeHTTP(w, r)
				return
			}

			lim, exists := rpc.Registry.Limiter(client.PolicyID)
			if !exists || lim == nil {
				info.SetRateLimit(client.PolicyID, client.ClientID.Type, client.Label, "error", "none")
				info.SetOutcome(reqinfo.OutcomeLimiterUnavailable)
				obs.ObserveRateLimit(client.PolicyID, "error", "none", nowFn().Sub(rlStart))
				logging.FromContext(r.Context(), logger).ErrorContext(
					r.Context(),
					"rate limit policy missing from registry",
					slog.String("route_id", rpc.RouteID),
					slog.String("policy_id", client.PolicyID),
				)
				writeJSONError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", reqID)
				return
			}

			dec, err := lim.Allow(r.Context(), client.Hash)
			if err != nil {
				reqLogger := logging.FromContext(r.Context(), logger)
				if errors.Is(err, context.Canceled) || redisstore.IsKind(err, redisstore.KindCanceled) {
					info.SetRateLimit(client.PolicyID, client.ClientID.Type, client.Label, "error", "none")
					info.SetOutcome(reqinfo.OutcomeClientCanceled)
					obs.ObserveRateLimit(client.PolicyID, "error", "none", nowFn().Sub(rlStart))
					reqLogger.DebugContext(
						r.Context(),
						"rate limit check canceled by client",
						slog.String("route_id", rpc.RouteID),
						slog.String("policy_id", client.PolicyID),
					)
					return
				}

				info.SetRateLimit(client.PolicyID, client.ClientID.Type, client.Label, "error", "none")
				info.SetOutcome(reqinfo.OutcomeLimiterUnavailable)
				obs.ObserveRateLimit(client.PolicyID, "error", "none", nowFn().Sub(rlStart))

				attrs := []any{
					slog.String("route_id", rpc.RouteID),
					slog.String("policy_id", client.PolicyID),
					slog.String("client_type", client.ClientID.Type),
					slog.Any("error", err),
				}
				if client.Label != "" {
					attrs = append(attrs, slog.String("api_key_label", client.Label))
				}
				reqLogger.ErrorContext(r.Context(), "rate limiter error", attrs...)
				if errors.Is(err, fallback.ErrLimiterUnavailable) {
					w.Header().Set("Retry-After", "1")
				}
				writeJSONError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", reqID)
				return
			}

			src := string(dec.Source)
			if src == "" {
				src = string(ratelimit.SourceLocal)
			}

			// Emit RateLimit-* headers only for authoritative global decisions (SourceRedis) or
			// direct standalone local-backend primaries (Source==""). Fallback local/lease and
			// fail_open decisions omit them so clients do not mistake a per-replica budget for
			// the shared global quota.
			if dec.Source == ratelimit.SourceRedis || dec.Source == "" {
				hdr := w.Header()
				hdr["Ratelimit-Limit"] = []string{strconv.Itoa(dec.Limit)}
				hdr["Ratelimit-Remaining"] = []string{strconv.Itoa(dec.Remaining)}
				hdr["Ratelimit-Reset"] = []string{strconv.FormatInt(ceilSeconds(dec.ResetAfter), 10)}
			}

			if !dec.Allowed {
				info.SetRateLimit(client.PolicyID, client.ClientID.Type, client.Label, "denied", src)
				info.SetOutcome(reqinfo.OutcomeRateLimited)
				obs.ObserveRateLimit(client.PolicyID, "denied", src, nowFn().Sub(rlStart))
				retrySec := ceilSeconds(dec.RetryAfter)
				if retrySec < 1 {
					retrySec = 1
				}
				w.Header().Set("Retry-After", strconv.FormatInt(retrySec, 10))
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(struct {
					Error             string `json:"error"`
					RequestID         string `json:"request_id,omitempty"`
					RetryAfterSeconds int64  `json:"retry_after_seconds"`
				}{
					Error:             "rate_limit_exceeded",
					RequestID:         reqID,
					RetryAfterSeconds: retrySec,
				})
				return
			}

			info.SetRateLimit(client.PolicyID, client.ClientID.Type, client.Label, "allowed", src)
			obs.ObserveRateLimit(client.PolicyID, "allowed", src, nowFn().Sub(rlStart))

			next.ServeHTTP(w, r)
		})
	}
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64((d + time.Second - 1) / time.Second)
}

func writeJSONError(w http.ResponseWriter, status int, errCode, reqID string) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error     string `json:"error"`
		RequestID string `json:"request_id,omitempty"`
	}{
		Error:     errCode,
		RequestID: reqID,
	})
}
