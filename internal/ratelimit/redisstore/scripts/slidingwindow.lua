-- TIME_SOURCE
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local limit = tonumber(ARGV[1])
local window_us = tonumber(ARGV[2])
local nonce = ARGV[3]
local ttl_ms = tonumber(ARGV[4])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window_us)
local count = redis.call('ZCARD', KEYS[1])
if count < limit then
  redis.call('ZADD', KEYS[1], now, nonce)
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
  return {1, limit - count - 1, 0, window_us}
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local newest = oldest
if count > 1 then
  newest = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
end
local retry_us = 0
if oldest[2] then
  retry_us = math.max(0, math.ceil(window_us - (now - tonumber(oldest[2]))))
end
local reset_us = 0
if newest[2] then
  reset_us = math.max(0, math.ceil(window_us - (now - tonumber(newest[2]))))
end
return {0, 0, retry_us, reset_us}
