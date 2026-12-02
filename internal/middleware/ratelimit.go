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

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/fallback"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/policy"
	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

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
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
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

			client, shouldLimit, err := policy.Identify(r, rpc.DefaultPolicy, rpc.Registry.APIKeys(), trustedProxies)
			if err != nil {
				if errors.Is(err, policy.ErrInvalidAPIKey) {
					logger.WarnContext(
						r.Context(),
						"rejected invalid api key",
						slog.String("route_id", rpc.RouteID),
						slog.String("request_id", reqID),
					)
					writeJSONError(w, http.StatusUnauthorized, "invalid_api_key", reqID)
					return
				}
				logger.ErrorContext(
					r.Context(),
					"client identification failed",
					slog.String("route_id", rpc.RouteID),
					slog.String("request_id", reqID),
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
				logger.ErrorContext(
					r.Context(),
					"rate limit policy missing from registry",
					slog.String("route_id", rpc.RouteID),
					slog.String("policy_id", client.PolicyID),
					slog.String("request_id", reqID),
				)
				writeJSONError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", reqID)
				return
			}

			dec, err := lim.Allow(r.Context(), client.Hash)
			if err != nil {
				if errors.Is(err, context.Canceled) || redisstore.IsKind(err, redisstore.KindCanceled) {
					logger.DebugContext(
						r.Context(),
						"rate limit check canceled by client",
						slog.String("route_id", rpc.RouteID),
						slog.String("policy_id", client.PolicyID),
						slog.String("request_id", reqID),
					)
					return
				}

				attrs := []any{
					slog.String("route_id", rpc.RouteID),
					slog.String("policy_id", client.PolicyID),
					slog.String("client_type", client.ClientID.Type),
					slog.String("request_id", reqID),
					slog.Any("error", err),
				}
				if client.Label != "" {
					attrs = append(attrs, slog.String("api_key_label", client.Label))
				}
				logger.ErrorContext(r.Context(), "rate limiter error", attrs...)
				if errors.Is(err, fallback.ErrLimiterUnavailable) {
					w.Header().Set("Retry-After", "1")
				}
				writeJSONError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", reqID)
				return
			}

			// Emit RateLimit-* headers only for authoritative global decisions (SourceRedis) or
			// direct standalone local-backend primaries (Source==""). Fallback local/lease and
			// fail_open decisions omit them so clients do not mistake a per-replica budget for
			// the shared global quota.
			if dec.Source == ratelimit.SourceRedis || dec.Source == "" {
				w.Header().Set("RateLimit-Limit", strconv.Itoa(dec.Limit))
				w.Header().Set("RateLimit-Remaining", strconv.Itoa(dec.Remaining))
				w.Header().Set("RateLimit-Reset", strconv.FormatInt(ceilSeconds(dec.ResetAfter), 10))
			}

			if !dec.Allowed {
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
