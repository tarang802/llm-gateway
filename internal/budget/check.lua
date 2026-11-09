-- Reservation off (check-then-spend). KEYS[1] = budget:{tenant}, KEYS[2] = budget:gen.
-- Returns -1 if the counters are not loaded, 1 if remaining > 0, 0 otherwise.
-- Nothing is decremented.
if redis.call('EXISTS', KEYS[2]) == 0 then return -1 end
local v = redis.call('GET', KEYS[1])
if not v then return -1 end
if tonumber(v) > 0 then return 1 end
return 0
