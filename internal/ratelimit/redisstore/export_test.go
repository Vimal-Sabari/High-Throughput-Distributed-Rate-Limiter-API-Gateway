package redisstore

import "github.com/redis/go-redis/v9"

// NewTokenBucketTest builds a TokenBucketLimiter with an injected test clock script
// (replacing only the single TIME_SOURCE line) and/or a custom Scripter for testing.
func NewTokenBucketTest(client *Client, cfg TokenBucketConfig, scripter redis.Scripter, timeFn func() int64) (*TokenBucketLimiter, error) {
	return newTokenBucket(client, cfg, scripter, timeFn)
}

// NewSlidingWindowTest builds a SlidingWindowLimiter with an injected test clock script
// (replacing only the single TIME_SOURCE line) and/or a custom Scripter for testing.
func NewSlidingWindowTest(client *Client, cfg SlidingWindowConfig, scripter redis.Scripter, timeFn func() int64) (*SlidingWindowLimiter, error) {
	return newSlidingWindow(client, cfg, scripter, timeFn)
}

// ParseScriptReplyForTest exposes parseScriptReply for unit testing.
var ParseScriptReplyForTest = parseScriptReply

// BuildTestScriptForTest exposes buildTestScript for unit testing.
var BuildTestScriptForTest = buildTestScript

// ProductionTokenBucketLua returns the embedded token bucket Lua script source.
func ProductionTokenBucketLua() string { return tokenBucketLua }

// ProductionSlidingWindowLua returns the embedded sliding window Lua script source.
func ProductionSlidingWindowLua() string { return slidingWindowLua }

// TokenBucketScriptHash returns the SHA-1 digest of the underlying script.
func (l *TokenBucketLimiter) ScriptHash() string { return l.script.Hash() }

// SlidingWindowScriptHash returns the SHA-1 digest of the underlying script.
func (l *SlidingWindowLimiter) ScriptHash() string { return l.script.Hash() }

// NewLeaseAcquirerTest builds a LeaseAcquirer with an injected test clock script and/or Scripter.
func NewLeaseAcquirerTest(client *Client, cfg LeaseConfig, scripter redis.Scripter, timeFn func() int64) (*LeaseAcquirer, error) {
	return newLeaseAcquirer(client, cfg, scripter, timeFn)
}

// ProductionLeaseLua returns the embedded lease Lua script source.
func ProductionLeaseLua() string { return leaseLua }

// ParseLeaseReplyForTest exposes parseLeaseReply for unit testing.
var ParseLeaseReplyForTest = parseLeaseReply
