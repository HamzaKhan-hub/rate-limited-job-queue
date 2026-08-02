-- Backoff delay + jitter is computed in TypeScript (not here) and passed in as `readyAt`.
-- Reason: Redis's Lua sandbox seeds math.random once per script *load*, not per call, so
-- "random" jitter generated inside Lua is not actually a fresh random draw on every
-- invocation and (on older Redis versions replicating verbatim commands rather than effects)
-- can even produce different results on replicas than on the master. Keeping the script
-- purely deterministic given its inputs sidesteps that whole class of problem.
--
-- KEYS[1] = inflight zset   q:inflight
-- KEYS[2] = delayed zset    q:delayed
-- KEYS[3] = dead set        q:dead
-- KEYS[4] = job hash        job:{id}
-- ARGV[1] = jobId
-- ARGV[2] = now (ms)
-- ARGV[3] = readyAt (ms) -- precomputed retry time, only used if not exceeding maxRetries
-- ARGV[4] = errorMessage

local inflightKey = KEYS[1]
local delayedKey = KEYS[2]
local deadKey = KEYS[3]
local jobKey = KEYS[4]

local jobId = ARGV[1]
local now = tonumber(ARGV[2])
local readyAt = tonumber(ARGV[3])
local errorMessage = ARGV[4]

local removed = redis.call("ZREM", inflightKey, jobId)
if removed == 0 then
  -- Lease already expired and reclaimed by the reaper; don't double-process.
  return "STALE"
end

local retries = redis.call("HINCRBY", jobKey, "retries", 1)
local maxRetries = tonumber(redis.call("HGET", jobKey, "maxRetries"))

if retries > maxRetries then
  redis.call("SADD", deadKey, jobId)
  redis.call("HSET", jobKey, "status", "dead", "lastError", errorMessage, "deadAt", now)
  return "DEAD"
else
  redis.call("ZADD", delayedKey, readyAt, jobId)
  redis.call("HSET", jobKey, "status", "delayed", "lastError", errorMessage, "nextRunAt", readyAt)
  return "RETRY_SCHEDULED"
end
