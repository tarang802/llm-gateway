-- Token bucket. One call = one admission attempt costing one token.
-- KEYS[1] = bucket:<tenant>   hash fields: tokens, ts (ms, Redis clock)
-- ARGV[1] = refill rate in tokens per millisecond
-- ARGV[2] = burst (bucket capacity)
-- Returns {allowed (0/1), tokens*1000, retry_after_ms}.
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil or ts == nil then
  tokens = burst
  ts = now
end

local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  if rate > 0 then
    retry = math.ceil((1 - tokens) / rate)
  else
    retry = 60000
  end
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
-- Expire after twice the time a full refill takes; an absent key is a full bucket.
local ttl = 60000
if rate > 0 then ttl = math.ceil(burst / rate) * 2 end
if ttl < 1000 then ttl = 1000 end
redis.call('PEXPIRE', KEYS[1], ttl)

return {allowed, math.floor(tokens * 1000), retry}
