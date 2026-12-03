// Package middleware provides HTTP middleware for recovery, request IDs, and access logging.
package middleware

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"log/slog"
	"net/http"
	"sync/atomic"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/logging"
)

const hexDigits = "0123456789abcdef"

var (
	reqIDPrefix [16]byte
	reqIDSalt   uint64
	reqIDSeq    atomic.Uint64
)

func init() {
	var seed [16]byte
	_, _ = rand.Read(seed[:])
	for i := 0; i < 8; i++ {
		reqIDPrefix[i*2] = hexDigits[seed[i]>>4]
		reqIDPrefix[i*2+1] = hexDigits[seed[i]&0x0f]
	}
	reqIDSalt = binary.LittleEndian.Uint64(seed[8:16])
}

// RequestIDHeader is the HTTP header carrying the correlation identifier.
const RequestIDHeader = "X-Request-ID"

const canonicalRequestIDHeader = "X-Request-Id"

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
			var id string
			if vals := r.Header[canonicalRequestIDHeader]; len(vals) > 0 {
				id = vals[0]
			}
			if !isValidRequestID(id) {
				id = generateRequestID()
			}

			w.Header()[canonicalRequestIDHeader] = []string{id}

			ctx := context.WithValue(r.Context(), requestIDKey{}, id)
			if baseLogger != nil {
				ctx = logging.NewLazyContext(ctx, baseLogger, id)
			}
			r2 := r.WithContext(ctx)
			if r.Header != nil {
				r2.Header = r.Header.Clone()
			} else {
				r2.Header = make(http.Header, 1)
			}
			r2.Header[canonicalRequestIDHeader] = []string{id}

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
	var buf [32]byte
	copy(buf[:16], reqIDPrefix[:])
	z := reqIDSeq.Add(1) ^ reqIDSalt
	// SplitMix64 finalizer: 1-to-1 bijection on uint64 (no per-process collisions for 2^64 calls).
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	for i := 31; i >= 16; i-- {
		buf[i] = hexDigits[z&0x0f]
		z >>= 4
	}
	return string(buf[:])
}
