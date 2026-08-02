-- KEYS[1] = job hash key            job:{id}
-- KEYS[2] = pending zset key         q:pending
-- KEYS[3] = notify channel name      q:notify
-- ARGV[1] = jobId
-- ARGV[2] = payload (JSON string)
-- ARGV[3] = priority (1-5)
-- ARGV[4] = maxRetries
-- ARGV[5] = now (ms epoch)
--
-- Score formula: (10 - priority) * 1e13 + now
-- Lower score = popped first. Higher priority -> smaller multiplier -> smaller score -> popped sooner.
-- Within the same priority, smaller `now` (earlier arrival) -> smaller score -> FIFO.

local jobKey = KEYS[1]
local pendingKey = KEYS[2]
local channel = KEYS[3]

local jobId = ARGV[1]
local payload = ARGV[2]
local priority = tonumber(ARGV[3])
local maxRetries = tonumber(ARGV[4])
local now = tonumber(ARGV[5])

redis.call("HSET", jobKey,
  "payload", payload,
  "priority", priority,
  "maxRetries", maxRetries,
  "retries", 0,
  "enqueuedAt", now,
  "status", "pending"
)

local score = (10 - priority) * 1e13 + now
redis.call("ZADD", pendingKey, score, jobId)
redis.call("PUBLISH", channel, "job")

return jobId
