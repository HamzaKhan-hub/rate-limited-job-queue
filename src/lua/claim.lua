-- This is the heart of the correctness guarantee. Everything in this script runs as a single,
-- uninterruptible unit on the Redis server (Redis executes Lua scripts atomically -- no other
-- command, from any other client/connection/machine, can run in between two lines of this script).
-- That means "check the rate limiter" + "pop the highest-priority pending job" + "move it to
-- in-flight" happen as one indivisible step. Two workers calling this at the exact same
-- millisecond are simply serialized by Redis's single-threaded command execution; whichever
-- EVALSHA call the server happens to process first will see the job in q:pending and remove
-- it there, so the second call can never see (and therefore can never claim) the same job.
--
-- KEYS[1] = pending zset       q:pending
-- KEYS[2] = delayed zset       q:delayed
-- KEYS[3] = inflight zset      q:inflight
-- KEYS[4] = rate limiter hash  q:ratelimit
-- ARGV[1] = now (ms)
-- ARGV[2] = leaseMs
-- ARGV[3] = rateCapacity (max tokens / burst size)
-- ARGV[4] = refillPerMs (tokens added per millisecond = rateLimitPerSec / 1000)
-- ARGV[5] = promoteBatchLimit (how many delayed jobs to promote per call, e.g. 100)
-- ARGV[6] = jobKeyPrefix (e.g. "rlq:job:")  -- job hash keys are derived, not passed individually
--
-- Returns:
--   {} (empty array)                       -> nothing pending (after promotion) -> caller treats as "empty"
--   {"RATE_LIMITED"}                        -> pending work exists but no token available
--   {jobId, payload, priority, maxRetries, retries, enqueuedAt} -> claimed job

local pendingKey = KEYS[1]
local delayedKey = KEYS[2]
local inflightKey = KEYS[3]
local rateKey = KEYS[4]

local now = tonumber(ARGV[1])
local leaseMs = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local refillPerMs = tonumber(ARGV[4])
local promoteLimit = tonumber(ARGV[5])
local jobKeyPrefix = ARGV[6]

-- Step 1: promote any delayed (retry-scheduled) jobs whose ready time has passed.
-- This is safe to run redundantly from many workers: ZRANGEBYSCORE + ZREM of a specific member
-- is atomic within this same script, so once one invocation removes a jobId from q:delayed,
-- no other invocation can see it there again.
local ready = redis.call("ZRANGEBYSCORE", delayedKey, "-inf", now, "LIMIT", 0, promoteLimit)
for _, jobId in ipairs(ready) do
  local jobKey = jobKeyPrefix .. jobId
  local priority = tonumber(redis.call("HGET", jobKey, "priority")) or 3
  redis.call("ZREM", delayedKey, jobId)
  local score = (10 - priority) * 1e13 + now
  redis.call("ZADD", pendingKey, score, jobId)
  redis.call("HSET", jobKey, "status", "pending")
end

-- Step 2: refill the global token bucket based on elapsed time since last refill.
local bucket = redis.call("HMGET", rateKey, "tokens", "lastRefill")
local tokens = tonumber(bucket[1])
local lastRefill = tonumber(bucket[2])
if tokens == nil then
  tokens = capacity
  lastRefill = now
end
local elapsed = math.max(0, now - lastRefill)
tokens = math.min(capacity, tokens + elapsed * refillPerMs)

-- Persist the refill regardless of whether we end up consuming a token, so the bucket state
-- stays accurate for the next call.
redis.call("HSET", rateKey, "tokens", tokens, "lastRefill", now)

if tokens < 1 then
  return {"RATE_LIMITED"}
end

-- Step 3: pop the highest-priority, earliest-enqueued pending job.
local top = redis.call("ZRANGE", pendingKey, 0, 0)
if #top == 0 then
  return {}
end
local jobId = top[1]
redis.call("ZREM", pendingKey, jobId)

-- Step 4: consume one token now that we know there's actually a job to run.
tokens = tokens - 1
redis.call("HSET", rateKey, "tokens", tokens, "lastRefill", now)

-- Step 5: move job into in-flight with a lease expiry.
local jobKey = jobKeyPrefix .. jobId
local leaseExpiresAt = now + leaseMs
redis.call("ZADD", inflightKey, leaseExpiresAt, jobId)
redis.call("HSET", jobKey, "status", "inflight", "startedAt", now, "leaseExpiresAt", leaseExpiresAt)

local fields = redis.call("HMGET", jobKey, "payload", "priority", "maxRetries", "retries", "enqueuedAt")
return {jobId, fields[1], fields[2], fields[3], fields[4], fields[5]}
