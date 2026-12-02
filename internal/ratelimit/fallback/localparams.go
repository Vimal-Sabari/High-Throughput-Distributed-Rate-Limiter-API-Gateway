package fallback

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"time"
)

// LocalTokenBucketParams holds scaled per-replica parameters for bounded_local (and lease chunk) fallback.
type LocalTokenBucketParams struct {
	Rate  int
	Per   time.Duration
	Burst int
}

// LocalSlidingWindowParams holds scaled per-replica parameters for bounded_local fallback.
type LocalSlidingWindowParams struct {
	Limit  int
	Window time.Duration
}

// ErrLocalSizing indicates invalid parameters or integer overflow while computing per-replica fallback budgets.
var ErrLocalSizing = errors.New("fallback: invalid local fallback sizing parameters")

// ComputeLocalTokenBucket scales a global token bucket budget conservatively across expectedReplicas
// using safetyPercent (1..100):
//
//	burst_l = max(1, floor(burst * P / (100 * E)))
//	per_l   = ceil(per * E * 100 / P)   (with Rate unchanged, giving rate_l = Rate * P / (100 * E))
func ComputeLocalTokenBucket(rate int, per time.Duration, burst, expectedReplicas, safetyPercent int) (LocalTokenBucketParams, error) {
	if rate < 1 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: rate must be >= 1, got %d", ErrLocalSizing, rate)
	}
	if per <= 0 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: per must be > 0, got %s", ErrLocalSizing, per)
	}
	if burst < 1 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: burst must be >= 1, got %d", ErrLocalSizing, burst)
	}
	if expectedReplicas < 1 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: expected_replicas must be >= 1, got %d", ErrLocalSizing, expectedReplicas)
	}
	if safetyPercent < 1 || safetyPercent > 100 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: safety_percent must be in [1, 100], got %d", ErrLocalSizing, safetyPercent)
	}

	burstNum := new(big.Int).Mul(big.NewInt(int64(burst)), big.NewInt(int64(safetyPercent)))
	burstDen := new(big.Int).Mul(big.NewInt(100), big.NewInt(int64(expectedReplicas)))
	burstLBig := new(big.Int).Div(burstNum, burstDen)
	if !burstLBig.IsInt64() || burstLBig.Int64() > math.MaxInt {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: burst_l overflows int", ErrLocalSizing)
	}
	burstL := int(burstLBig.Int64())
	if burstL < 1 {
		burstL = 1
	}

	// per_l = ceil(per * E * 100 / P)
	perNum := new(big.Int).Mul(big.NewInt(int64(per)), big.NewInt(int64(expectedReplicas)))
	perNum.Mul(perNum, big.NewInt(100))
	pBig := big.NewInt(int64(safetyPercent))
	perLBig := new(big.Int).Add(perNum, new(big.Int).Sub(pBig, big.NewInt(1)))
	perLBig.Div(perLBig, pBig)
	if !perLBig.IsInt64() || perLBig.Int64() <= 0 {
		return LocalTokenBucketParams{}, fmt.Errorf("%w: scaled Per duration overflows time.Duration", ErrLocalSizing)
	}

	return LocalTokenBucketParams{
		Rate:  rate,
		Per:   time.Duration(perLBig.Int64()),
		Burst: burstL,
	}, nil
}

// ComputeLocalSlidingWindow scales a global sliding window limit conservatively across expectedReplicas
// using safetyPercent (1..100):
//
//	limit_l = max(1, floor(limit * P / (100 * E)))   (Window unchanged)
func ComputeLocalSlidingWindow(limit int, window time.Duration, expectedReplicas, safetyPercent int) (LocalSlidingWindowParams, error) {
	if limit < 1 {
		return LocalSlidingWindowParams{}, fmt.Errorf("%w: limit must be >= 1, got %d", ErrLocalSizing, limit)
	}
	if window <= 0 {
		return LocalSlidingWindowParams{}, fmt.Errorf("%w: window must be > 0, got %s", ErrLocalSizing, window)
	}
	if expectedReplicas < 1 {
		return LocalSlidingWindowParams{}, fmt.Errorf("%w: expected_replicas must be >= 1, got %d", ErrLocalSizing, expectedReplicas)
	}
	if safetyPercent < 1 || safetyPercent > 100 {
		return LocalSlidingWindowParams{}, fmt.Errorf("%w: safety_percent must be in [1, 100], got %d", ErrLocalSizing, safetyPercent)
	}

	limitNum := new(big.Int).Mul(big.NewInt(int64(limit)), big.NewInt(int64(safetyPercent)))
	limitDen := new(big.Int).Mul(big.NewInt(100), big.NewInt(int64(expectedReplicas)))
	limitLBig := new(big.Int).Div(limitNum, limitDen)
	if !limitLBig.IsInt64() || limitLBig.Int64() > math.MaxInt {
		return LocalSlidingWindowParams{}, fmt.Errorf("%w: limit_l overflows int", ErrLocalSizing)
	}
	limitL := int(limitLBig.Int64())
	if limitL < 1 {
		limitL = 1
	}

	return LocalSlidingWindowParams{
		Limit:  limitL,
		Window: window,
	}, nil
}
