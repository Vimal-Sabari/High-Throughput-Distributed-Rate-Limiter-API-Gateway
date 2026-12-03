package logging

import (
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Vimal-Sabari/High-Throughput-Distributed-Rate-Limiter-API-Gateway/internal/reqinfo"
)

// MaxAccessLogPathBytes is the maximum byte length emitted for access-log path values.
const MaxAccessLogPathBytes = 512

const (
	fnvOffset64 uint64 = 14695981039346656037
	fnvPrime64  uint64 = 1099511628211
)

var allOutcomes = [...]reqinfo.Outcome{
	reqinfo.OutcomeUnknown,
	reqinfo.OutcomeProxied,
	reqinfo.OutcomeNoRoute,
	reqinfo.OutcomeUnauthorized,
	reqinfo.OutcomeRateLimited,
	reqinfo.OutcomeLimiterUnavailable,
	reqinfo.OutcomeShedOverloaded,
	reqinfo.OutcomeShedPoolOverloaded,
	reqinfo.OutcomeShedQueueTimeout,
	reqinfo.OutcomeNoHealthyUpstream,
	reqinfo.OutcomeCircuitOpen,
	reqinfo.OutcomeUpstreamError,
	reqinfo.OutcomeUpstreamTimeout,
	reqinfo.OutcomeDeadlineExceeded,
	reqinfo.OutcomeClientCanceled,
	reqinfo.OutcomeRequestTooLarge,
	reqinfo.OutcomePanic,
}

func outcomeIndex(o reqinfo.Outcome) int {
	for i, candidate := range allOutcomes {
		if candidate == o {
			return i
		}
	}
	return 0
}

// CleanPath normalizes a URL path (never containing query parameters) via path.Clean
// and strips ASCII control characters so log records cannot contain forged newlines or tabs.
func CleanPath(rawPath string) string {
	if rawPath == "" {
		return "/"
	}
	if !strings.HasPrefix(rawPath, "/") {
		rawPath = "/" + rawPath
	}
	cleaned := path.Clean(rawPath)
	for i := 0; i < len(cleaned); i++ {
		if cleaned[i] < 0x20 || cleaned[i] == 0x7f {
			return strings.Map(func(r rune) rune {
				if r < 0x20 || r == 0x7f {
					return -1
				}
				return r
			}, cleaned)
		}
	}
	return cleaned
}

// TruncatePath truncates s to at most maxBytes without splitting a multi-byte UTF-8 rune,
// returning the truncated string and whether truncation occurred.
func TruncatePath(s string, maxBytes int) (string, bool) {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s, false
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}

// ShouldSample returns a deterministic sampling decision in [0, 1] derived from requestID's
// 64-bit FNV-1a hash so sampling decisions are lock-free and reproducible.
func ShouldSample(requestID string, rate float64) bool {
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	h := fnvOffset64
	for i := 0; i < len(requestID); i++ {
		h ^= uint64(requestID[i])
		h *= fnvPrime64
	}
	// Apply SplitMix64 avalanche so sequential request IDs (e.g. hex counters) scatter
	// uniformly across all bits instead of clustering in low-order FNV bytes.
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	// Map top 53 bits uniformly into [0, 1).
	u := float64(h>>11) / float64(uint64(1)<<53)
	return u < rate
}

type outcomeSlot struct {
	mu          sync.Mutex
	windowStart int64
	count       int
	suppressed  atomic.Int64
}

// ErrorLogLimiter caps emitted error access logs (status >= 400) independently per Outcome
// using an array-backed 1-second fixed window and atomic suppression counters.
//
// Design choice: an array indexed by Outcome is simpler and safer here than reusing the
// Module 05 tokenbucket.Limiter because standard http.Handler middleware wrappers have no
// Close lifecycle hook to stop tokenbucket's background janitor goroutine; this fixed-enum
// structure uses zero goroutines, zero heap allocations per call, and cannot grow unboundedly.
type ErrorLogLimiter struct {
	maxPerSecond int
	slots        [len(allOutcomes)]outcomeSlot
}

// NewErrorLogLimiter constructs a per-Outcome error log rate capper.
// A maxPerSecond <= 0 disables rate capping cleanly.
func NewErrorLogLimiter(maxPerSecond int) *ErrorLogLimiter {
	return &ErrorLogLimiter{maxPerSecond: maxPerSecond}
}

// Allow checks whether an error log for outcome may be emitted at now.
// When permitted, suppressedSinceLast returns and clears the suppressed count accumulated
// for outcome since the last emitted line; when denied, suppressedSinceLast is 0 and the
// per-outcome suppression counter is incremented atomically.
func (l *ErrorLogLimiter) Allow(outcome reqinfo.Outcome, now time.Time) (emit bool, suppressedSinceLast int64) {
	if l == nil || l.maxPerSecond <= 0 {
		return true, 0
	}

	slot := &l.slots[outcomeIndex(outcome)]
	nowNano := now.UnixNano()

	slot.mu.Lock()
	if slot.windowStart == 0 || nowNano-slot.windowStart >= int64(time.Second) || nowNano < slot.windowStart {
		slot.windowStart = nowNano
		slot.count = 1
		sup := slot.suppressed.Swap(0)
		slot.mu.Unlock()
		return true, sup
	}
	if slot.count < l.maxPerSecond {
		slot.count++
		sup := slot.suppressed.Swap(0)
		slot.mu.Unlock()
		return true, sup
	}
	slot.suppressed.Add(1)
	slot.mu.Unlock()
	return false, 0
}

// Suppressed returns the current un-emitted suppressed count for outcome.
func (l *ErrorLogLimiter) Suppressed(outcome reqinfo.Outcome) int64 {
	if l == nil {
		return 0
	}
	return l.slots[outcomeIndex(outcome)].suppressed.Load()
}
