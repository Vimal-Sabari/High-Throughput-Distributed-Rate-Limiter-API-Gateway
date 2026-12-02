-- TIME_SOURCE
local t = redis.call('TIME'); local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local per = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])
local want = tonumber(ARGV[5])
local vals = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens, ts
if not vals[1] or not vals[2] then
  tokens, ts = cap, now
else
  tokens, ts = tonumber(vals[1]), tonumber(vals[2])
  if tokens > cap then tokens = cap end
  if ts > now then
    ts = now
  elseif tokens >= cap then
    ts = now
  elseif now > ts then
    local missing = cap - tokens
    local max_el = math.ceil(missing * per / rate)
    local elapsed = math.min(now - ts, max_el)
    local added = math.floor(elapsed * rate / per)
    if added >= missing then
      tokens, ts = cap, now
    elseif added > 0 then
      tokens = tokens + added
      ts = ts + math.min(elapsed, math.ceil(added * per / rate))
    end
  end
end
local avail = math.floor(tokens / 1000)
local granted = math.min(want, avail)
if granted > 0 then
  tokens = tokens - granted * 1000
  redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', ts)
  redis.call('PEXPIRE', KEYS[1], ttl_ms)
  return {granted, 0, math.floor(tokens / 1000)}
end
local accrued = math.max(0, now - ts)
local retry_us = math.max(0, math.ceil((1000 - tokens) * per / rate) - accrued)
return {0, retry_us, 0}
