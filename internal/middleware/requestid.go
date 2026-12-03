// Package middleware provides HTTP middleware for recovery, request IDs, and access logging.
package middleware

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

// RequestIDHeader is the HTTP header carrying the correlation identifier.
const RequestIDHeader = "X-Request-ID"

type requestIDKey struct{}

// RequestIDFromContext extracts the request ID stored by the RequestID middleware.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// RequestID validates an inbound X-Request-ID header or generates a fresh 128-bit hex ID.
// It sets the ID on the response, the outbound request headers, and the request context.
func RequestID() func(http.Handler) http.Handler {
	return RequestIDWithLogger(nil)
}

// RequestIDWithLogger behaves like RequestID and also attaches a request-scoped *slog.Logger
// carrying request_id (and any instance attributes on baseLogger) onto the request context.
func RequestIDWithLogger(baseLogger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(RequestIDHeader)
			if !isValidRequestID(id) {
				id = generateRequestID()
			}

			w.Header().Set(RequestIDHeader, id)

			ctx := context.WithValue(r.Context(), requestIDKey{}, id)
			if baseLogger != nil {
				ctx = logging.NewContext(ctx, baseLogger.With(slog.String("request_id", id)))
			}
			r2 := r.WithContext(ctx)
			r2.Header = r.Header.Clone()
			r2.Header.Set(RequestIDHeader, id)

			next.ServeHTTP(w, r2)
		})
	}
}

func isValidRequestID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func generateRequestID() string {
	var b [16]byte
	// crypto/rand.Read never returns an error on supported platforms in Go 1.24+;
	// falling back to zero-padded hex if an unexpected failure occurs avoids panicking.
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
