package redisstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/redis/go-redis/v9"
)

// ErrorKind classifies Redis failures so higher layers can map them to observability
// and resilience policies without inspecting go-redis internals directly.
type ErrorKind int

const (
	// KindOther represents uncategorized or caller/usage errors.
	KindOther ErrorKind = iota
	// KindTimeout represents context deadlines, Redis dial/read/write socket timeouts,
	// or pool acquisition timeouts.
	KindTimeout
	// KindUnavailable represents transport connectivity loss, closed pools, or exhausted pools.
	KindUnavailable
	// KindCanceled represents caller-initiated context cancellation.
	KindCanceled
	// KindServer represents explicit Redis protocol error responses (e.g. READONLY, ERR).
	KindServer
)

// String returns the canonical lowercase label for k.
func (k ErrorKind) String() string {
	switch k {
	case KindTimeout:
		return "timeout"
	case KindUnavailable:
		return "unavailable"
	case KindCanceled:
		return "canceled"
	case KindServer:
		return "server"
	default:
		return "other"
	}
}

// ClassifiedError wraps an underlying Redis error with its computed ErrorKind.
type ClassifiedError struct {
	Kind ErrorKind
	Err  error
}

// Error returns a concise description containing both the kind and underlying error.
func (e *ClassifiedError) Error() string {
	return fmt.Sprintf("redis %s: %v", e.Kind.String(), e.Err)
}

// Unwrap returns the underlying error so callers can still match sentinel errors via errors.Is/As.
func (e *ClassifiedError) Unwrap() error {
	return e.Err
}

// Classify categorizes err into an ErrorKind.
func Classify(err error) ErrorKind {
	if err == nil {
		return KindOther
	}
	var ce *ClassifiedError
	if errors.As(err, &ce) {
		return ce.Kind
	}

	// redis.Nil implements redis.Error in go-redis v9 (proto.RedisError("redis: nil")),
	// so handle cache-miss sentinels before checking redis.Error.
	if errors.Is(err, redis.Nil) {
		return KindOther
	}

	if errors.Is(err, context.Canceled) {
		return KindCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, redis.ErrPoolTimeout) {
		return KindTimeout
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return KindTimeout
		}
		return KindUnavailable
	}

	if errors.Is(err, redis.ErrClosed) ||
		errors.Is(err, redis.ErrPoolExhausted) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return KindUnavailable
	}

	var redisErr redis.Error
	if errors.As(err, &redisErr) {
		return KindServer
	}

	return KindOther
}

// Wrap wraps err in a *ClassifiedError unless err is nil or already classified.
func Wrap(err error) error {
	if err == nil {
		return nil
	}
	var ce *ClassifiedError
	if errors.As(err, &ce) {
		return err
	}
	return &ClassifiedError{
		Kind: Classify(err),
		Err:  err,
	}
}

// IsKind reports whether err classifies as kind (always false when err is nil).
func IsKind(err error, kind ErrorKind) bool {
	if err == nil {
		return false
	}
	return Classify(err) == kind
}
