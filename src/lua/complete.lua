-- KEYS[1] = inflight zset   q:inflight
-- KEYS[2] = job hash        job:{id}
-- KEYS[3] = stats hash      q:stats
-- ARGV[1] = jobId
-- ARGV[2] = now (ms)
-- ARGV[3] = completedJobTtlSeconds (how long to keep the completed job hash around, for inspection)

local inflightKey = KEYS[1]
local jobKey = KEYS[2]
local statsKey = KEYS[3]
local jobId = ARGV[1]
local now = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])

local removed = redis.call("ZREM", inflightKey, jobId)
if removed == 0 then
  -- The job's lease already expired and something else (the reaper) reclaimed it.
  -- We must NOT count stats or mark it completed here, because another worker may now
  -- legitimately own this job. Signal this back to the caller.
  return 0
end

local enqueuedAt = tonumber(redis.call("HGET", jobKey, "enqueuedAt"))
local startedAt = tonumber(redis.call("HGET", jobKey, "startedAt"))
if enqueuedAt and startedAt then
  local queueTime = startedAt - enqueuedAt
  redis.call("HINCRBY", statsKey, "totalQueueTimeMs", queueTime)
  redis.call("HINCRBY", statsKey, "completedCount", 1)
end

redis.call("HSET", jobKey, "status", "completed", "completedAt", now)
redis.call("EXPIRE", jobKey, ttl)
return 1
