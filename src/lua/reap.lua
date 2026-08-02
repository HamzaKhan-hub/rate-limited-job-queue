-- Recovers jobs whose worker went silent (crash, network partition, killed process) without
-- completing or failing them before their lease expired.
--
-- Safe to call concurrently from every worker (each worker runs this on a timer) because the
-- ZRANGEBYSCORE + ZREM pair for a given jobId happens inside this single atomic script: once
-- one caller's invocation removes a jobId from q:inflight, a concurrently-running invocation
-- from another worker (which had to wait its turn to run, since Redis processes commands/scripts
-- one at a time) will simply not find that jobId anymore. No job can be reaped twice.
--
-- Jitter note: same reasoning as fail.lua about avoiding math.random. Here we derive a
-- pseudo-jitter from redis.call("TIME") microseconds, which is safe because with Redis 7's
-- effects-replication, replicas apply the *effects* of this script (the ZADD/HSET calls with
-- their already-resolved values), not the script itself -- so all replicas converge on the same
-- state a given master produced, regardless of how that value was derived.
--
-- KEYS[1] = inflight zset    q:inflight
-- KEYS[2] = delayed zset     q:delayed
-- KEYS[3] = dead set         q:dead
-- ARGV[1] = now (ms)
-- ARGV[2] = jobKeyPrefix
-- ARGV[3] = limit (max expired leases to process this call)
-- ARGV[4] = retryBaseDelayMs
-- ARGV[5] = retryMaxDelayMs
--
-- Returns: {requeued_count, dead_count}

local inflightKey = KEYS[1]
local delayedKey = KEYS[2]
local deadKey = KEYS[3]

local now = tonumber(ARGV[1])
local jobKeyPrefix = ARGV[2]
local limit = tonumber(ARGV[3])
local baseDelay = tonumber(ARGV[4])
local maxDelay = tonumber(ARGV[5])

local expired = redis.call("ZRANGEBYSCORE", inflightKey, "-inf", now, "LIMIT", 0, limit)
local requeued = 0
local dead = 0

for _, jobId in ipairs(expired) do
  local removed = redis.call("ZREM", inflightKey, jobId)
  if removed == 1 then
    local jobKey = jobKeyPrefix .. jobId
    local retries = redis.call("HINCRBY", jobKey, "retries", 1)
    local maxRetries = tonumber(redis.call("HGET", jobKey, "maxRetries"))

    if retries > maxRetries then
      redis.call("SADD", deadKey, jobId)
      redis.call("HSET", jobKey, "status", "dead", "lastError", "lease_expired_no_heartbeat", "deadAt", now)
      dead = dead + 1
    else
      local time = redis.call("TIME")
      local micros = tonumber(time[2])
      local backoff = math.min(maxDelay, baseDelay * (2 ^ retries))
      local jitter = micros % math.max(1, math.floor(backoff * 0.5))
      local readyAt = now + backoff + jitter
      redis.call("ZADD", delayedKey, readyAt, jobId)
      redis.call("HSET", jobKey, "status", "delayed", "lastError", "lease_expired_no_heartbeat", "nextRunAt", readyAt)
      requeued = requeued + 1
    end
  end
end

return {requeued, dead}
