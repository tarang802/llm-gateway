-- KEYS[1] = budget:{tenant}, KEYS[2] = budget:gen, ARGV[1] = amount (micro-USD)
-- Returns -1 if the counters are not loaded (generation or tenant key missing),
-- 1 after decrementing when remaining >= amount, 0 otherwise.
if redis.call('EXISTS', KEYS[2]) == 0 then return -1 end
local v = redis.call('GET', KEYS[1])
if not v then return -1 end
local amount = tonumber(ARGV[1])
if tonumber(v) >= amount then
  redis.call('DECRBY', KEYS[1], amount)
  return 1
end
return 0
