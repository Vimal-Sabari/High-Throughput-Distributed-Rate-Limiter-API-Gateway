package redisstore

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// MaxLuaSafeInt is 2^52. IEEE-754 doubles (Lua numbers) represent every integer below
	// 2^53 exactly; capping all script inputs and intermediate products strictly below 2^52
	// preserves an extra bit of headroom against rounding drift.
	MaxLuaSafeInt int64 = 1 << 52

	timeSourceMarker = "-- TIME_SOURCE"
)

var (
	//go:embed scripts/tokenbucket.lua
	tokenBucketLua string

	//go:embed scripts/slidingwindow.lua
	slidingWindowLua string

	// ErrUnexpectedReply is returned when a Redis Lua script returns a malformed or out-of-range reply.
	ErrUnexpectedReply = errors.New("redisstore: unexpected script reply")

	// ErrLuaPrecisionBound is returned when limiter parameters or intermediate arithmetic
	// could reach or exceed 2^52 in Lua double-precision arithmetic.
	ErrLuaPrecisionBound = errors.New("redisstore: parameter exceeds 2^52 exact Lua integer bound")

	maxLuaBigInt = big.NewInt(MaxLuaSafeInt)
)

func checkLuaBound(name string, v int64) error {
	if v < 0 {
		return fmt.Errorf("%w: %s must be non-negative, got %d", ErrLuaPrecisionBound, name, v)
	}
	if v >= MaxLuaSafeInt {
		return fmt.Errorf("%w: %s (%d) reaches 2^52 limit (%d)", ErrLuaPrecisionBound, name, v, MaxLuaSafeInt)
	}
	return nil
}

func checkLuaBigBound(name string, v *big.Int) error {
	if v.Cmp(maxLuaBigInt) >= 0 {
		return fmt.Errorf("%w: %s (%s) reaches 2^52 limit (%d)", ErrLuaPrecisionBound, name, v.String(), MaxLuaSafeInt)
	}
	return nil
}

func durationToCeilMillis(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, fmt.Errorf("%w: duration must be > 0, got %s", ErrInvalidTTLInput, d)
	}
	ms := int64(d / time.Millisecond)
	if d%time.Millisecond != 0 {
		if ms == math.MaxInt64 {
			return 0, fmt.Errorf("%w: duration milliseconds overflow", ErrInvalidTTLInput)
		}
		ms++
	}
	if ms < 1000 {
		ms = 1000
	}
	return ms, nil
}

func microsToDuration(us int64) (time.Duration, error) {
	if us < 0 {
		return 0, fmt.Errorf("%w: negative duration %d us", ErrUnexpectedReply, us)
	}
	const maxUs = math.MaxInt64 / int64(time.Microsecond)
	if us > maxUs {
		return 0, fmt.Errorf("%w: duration %d us overflows time.Duration", ErrUnexpectedReply, us)
	}
	return time.Duration(us) * time.Microsecond, nil
}

func parseScriptReply(raw any) (allowed bool, remaining int, retryAfter, resetAfter time.Duration, err error) {
	items, ok := raw.([]any)
	if !ok {
		return false, 0, 0, 0, fmt.Errorf("%w: expected []any, got %T", ErrUnexpectedReply, raw)
	}
	if len(items) != 4 {
		return false, 0, 0, 0, fmt.Errorf("%w: expected 4 elements, got %d", ErrUnexpectedReply, len(items))
	}

	var vals [4]int64
	for i, item := range items {
		v, ok := item.(int64)
		if !ok {
			return false, 0, 0, 0, fmt.Errorf("%w: element %d has type %T, want int64", ErrUnexpectedReply, i, item)
		}
		vals[i] = v
	}

	switch vals[0] {
	case 0:
		allowed = false
	case 1:
		allowed = true
	default:
		return false, 0, 0, 0, fmt.Errorf("%w: allowed flag %d must be 0 or 1", ErrUnexpectedReply, vals[0])
	}

	if vals[1] < 0 {
		return false, 0, 0, 0, fmt.Errorf("%w: negative remaining %d", ErrUnexpectedReply, vals[1])
	}
	remaining = int(vals[1])
	if int64(remaining) != vals[1] {
		return false, 0, 0, 0, fmt.Errorf("%w: remaining %d overflows int", ErrUnexpectedReply, vals[1])
	}

	retryAfter, err = microsToDuration(vals[2])
	if err != nil {
		return false, 0, 0, 0, fmt.Errorf("%w: retry_after: %v", ErrUnexpectedReply, err)
	}
	resetAfter, err = microsToDuration(vals[3])
	if err != nil {
		return false, 0, 0, 0, fmt.Errorf("%w: reset_after: %v", ErrUnexpectedReply, err)
	}

	return allowed, remaining, retryAfter, resetAfter, nil
}

func evalScript(ctx context.Context, client *Client, scripter redis.Scripter, script *redis.Script, keys []string, args ...any) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if client != nil {
		var cancel context.CancelFunc
		ctx, cancel = client.OpContext(ctx)
		defer cancel()
	}
	res, err := script.Run(ctx, scripter, keys, args...).Result()
	if err != nil {
		return nil, Wrap(err)
	}
	return res, nil
}

func buildTestScript(prodSrc string, argIdx int) (string, error) {
	norm := strings.ReplaceAll(prodSrc, "\r\n", "\n")
	if count := strings.Count(norm, timeSourceMarker); count != 1 {
		return "", fmt.Errorf("redisstore: expected exactly 1 %q marker, found %d", timeSourceMarker, count)
	}

	lines := strings.Split(norm, "\n")
	replaced := false
	for i := 0; i < len(lines)-1; i++ {
		if strings.TrimSpace(lines[i]) == timeSourceMarker {
			if strings.TrimSpace(lines[i+1]) == "" {
				return "", errors.New("redisstore: TIME_SOURCE marker not followed by code line")
			}
			lines[i+1] = fmt.Sprintf("local now = tonumber(ARGV[%d])", argIdx)
			replaced = true
			break
		}
	}
	if !replaced {
		return "", fmt.Errorf("redisstore: %q marker must appear on its own line before time expression", timeSourceMarker)
	}
	return strings.Join(lines, "\n"), nil
}
