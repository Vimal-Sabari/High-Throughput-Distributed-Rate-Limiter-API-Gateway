package redisstore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/ratelimit/redisstore"
)

type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (e fakeRedisErr) RedisError()   {}

type fakeNetErr struct {
	msg     string
	timeout bool
}

func (e fakeNetErr) Error() string   { return e.msg }
func (e fakeNetErr) Timeout() bool   { return e.timeout }
func (e fakeNetErr) Temporary() bool { return true }

func TestClassifyAndWrap(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want redisstore.ErrorKind
	}{
		{"nil", nil, redisstore.KindOther},
		{"redis nil sentinel", redis.Nil, redisstore.KindOther},
		{"wrapped redis nil", fmt.Errorf("lookup: %w", redis.Nil), redisstore.KindOther},
		{"context canceled", context.Canceled, redisstore.KindCanceled},
		{"context deadline", context.DeadlineExceeded, redisstore.KindTimeout},
		{"pool timeout", redis.ErrPoolTimeout, redisstore.KindTimeout},
		{"net timeout", fakeNetErr{msg: "i/o timeout", timeout: true}, redisstore.KindTimeout},
		{"net non-timeout", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, redisstore.KindUnavailable},
		{"pool closed", redis.ErrClosed, redisstore.KindUnavailable},
		{"pool exhausted", redis.ErrPoolExhausted, redisstore.KindUnavailable},
		{"eof", io.EOF, redisstore.KindUnavailable},
		{"unexpected eof", io.ErrUnexpectedEOF, redisstore.KindUnavailable},
		{"server readonly", fakeRedisErr("READONLY You can't write against a read only replica."), redisstore.KindServer},
		{"unknown", errors.New("boom"), redisstore.KindOther},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := redisstore.Classify(tc.err); got != tc.want {
				t.Fatalf("Classify(%v) = %v, want %v", tc.err, got, tc.want)
			}
			wrapped := redisstore.Wrap(tc.err)
			if tc.err == nil {
				if wrapped != nil {
					t.Fatalf("Wrap(nil) = %v, want nil", wrapped)
				}
				if redisstore.IsKind(nil, redisstore.KindOther) {
					t.Fatal("IsKind(nil, KindOther) = true, want false")
				}
				return
			}
			if !redisstore.IsKind(wrapped, tc.want) {
				t.Fatalf("IsKind(%v, %v) = false", wrapped, tc.want)
			}
			if !errors.Is(wrapped, tc.err) && tc.name != "net non-timeout" {
				t.Errorf("errors.Is(%v, %v) = false", wrapped, tc.err)
			}
			if again := redisstore.Wrap(wrapped); again != wrapped {
				t.Error("Wrap should not double-wrap a *ClassifiedError")
			}
		})
	}
}
