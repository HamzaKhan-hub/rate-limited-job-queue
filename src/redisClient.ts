import Redis, { type RedisOptions } from "ioredis";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const __dirname = dirname(fileURLToPath(import.meta.url));

// ioredis's `defineCommand` caches the script's SHA and transparently uses EVALSHA, falling
// back to EVAL (which re-caches it) on a NOSCRIPT error. This means each Lua script is sent to
// Redis once per connection lifetime, not on every call -- cheap even under heavy load.
export interface QueueRedis extends Redis {
  rlqEnqueue(
    jobKey: string,
    pendingKey: string,
    notifyChannel: string,
    jobId: string,
    payload: string,
    priority: number,
    maxRetries: number,
    now: number
  ): Promise<string>;

  rlqClaim(
    pendingKey: string,
    delayedKey: string,
    inflightKey: string,
    rateKey: string,
    now: number,
    leaseMs: number,
    capacity: number,
    refillPerMs: number,
    promoteLimit: number,
    jobKeyPrefix: string
  ): Promise<string[]>;

  rlqComplete(
    inflightKey: string,
    jobKey: string,
    statsKey: string,
    jobId: string,
    now: number,
    completedTtlSec: number
  ): Promise<number>;

  rlqFail(
    inflightKey: string,
    delayedKey: string,
    deadKey: string,
    jobKey: string,
    jobId: string,
    now: number,
    readyAt: number,
    errorMessage: string
  ): Promise<string>;

  rlqReap(
    inflightKey: string,
    delayedKey: string,
    deadKey: string,
    now: number,
    jobKeyPrefix: string,
    limit: number,
    baseDelay: number,
    maxDelay: number
  ): Promise<[number, number]>;

  rlqHeartbeat(
    inflightKey: string,
    jobKey: string,
    jobId: string,
    now: number,
    leaseMs: number
  ): Promise<number>;
}

function load(name: string): string {
  return readFileSync(join(__dirname, "lua", name), "utf8");
}

export function createRedis(options: RedisOptions = {}): QueueRedis {
  const redis = new Redis({
    maxRetriesPerRequest: null,
    ...options,
  }) as QueueRedis;

  redis.defineCommand("rlqEnqueue", { numberOfKeys: 3, lua: load("enqueue.lua") });
  redis.defineCommand("rlqClaim", { numberOfKeys: 4, lua: load("claim.lua") });
  redis.defineCommand("rlqComplete", { numberOfKeys: 3, lua: load("complete.lua") });
  redis.defineCommand("rlqFail", { numberOfKeys: 4, lua: load("fail.lua") });
  redis.defineCommand("rlqReap", { numberOfKeys: 3, lua: load("reap.lua") });
  redis.defineCommand("rlqHeartbeat", { numberOfKeys: 2, lua: load("heartbeat.lua") });

  return redis;
}
