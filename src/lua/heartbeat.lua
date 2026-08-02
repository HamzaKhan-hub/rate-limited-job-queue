-- Lets a worker processing a long job extend its lease before it expires, so the reaper
-- doesn't reclaim work that is still legitimately in progress.
-- KEYS[1] = inflight zset  q:inflight
-- KEYS[2] = job hash       job:{id}
-- ARGV[1] = jobId
-- ARGV[2] = now (ms)
-- ARGV[3] = leaseMs

local inflightKey = KEYS[1]
local jobKey = KEYS[2]
local jobId = ARGV[1]
local now = tonumber(ARGV[2])
local leaseMs = tonumber(ARGV[3])

-- Only extend if we still actually hold the lease (score exists in the zset).
local score = redis.call("ZSCORE", inflightKey, jobId)
if not score then
  return 0
end

local newExpiry = now + leaseMs
redis.call("ZADD", inflightKey, newExpiry, jobId)
redis.call("HSET", jobKey, "leaseExpiresAt", newExpiry)
return 1
