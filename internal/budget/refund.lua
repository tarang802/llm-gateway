-- KEYS[1] = budget:{tenant}, ARGV[1] = delta (micro-USD; negative charges).
-- Applies the delta only if the key exists: a missing key is rebuilt from
-- Postgres, which already reflects the change. Returns 1 if applied, else 0.
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('INCRBY', KEYS[1], ARGV[1])
return 1
