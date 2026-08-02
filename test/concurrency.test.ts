 import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { createRedis } from "../src/redisClient.js";
import { Queue } from "../src/queue.js";
import type { Job } from "../src/types.js";

const redis = createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) });

function makeQueue(overrides: Partial<ConstructorParameters<typeof Queue>[1]> = {}) {
  return new Queue(redis, { keyPrefix: `rlq-test-${Date.now()}-${Math.random().toString(36).slice(2)}`, ...overrides });
}

afterAll(async () => {
  await redis.quit();
});

describe("no duplicate processing under heavy concurrency", () => {
  it("never lets two concurrent claimers get the same job, even with an artificial delay widening the race window", async () => {
    const queue = makeQueue({ rateLimitPerSec: 100_000, rateBucketCapacity: 100_000, leaseMs: 60_000 });

    const JOB_COUNT = 300;
    const WORKER_COUNT = 25;

    const jobIds: string[] = [];
    for (let i = 0; i < JOB_COUNT; i++) {
      jobIds.push(await queue.enqueue({ i }));
    }

    const claimedBy = new Map<string, string>();
    const duplicates: string[] = [];

    async function fakeWorker(workerId: string) {
      const conn = createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) });
      try {
        while (true) {
          const raw = await conn.rlqClaim(
            queue.keys.pending,
            queue.keys.delayed,
            queue.keys.inflight,
            queue.keys.ratelimit,
            Date.now(),
            queue.config.leaseMs,
            queue.config.rateBucketCapacity,
            queue.config.rateLimitPerSec / 1000,
            200,
            queue.keys.jobPrefix
          );

          if (raw.length === 0) return;
          if (raw[0] === "RATE_LIMITED") continue;

          const jobId = raw[0];

          await new Promise((r) => setTimeout(r, Math.random() * 5));

          if (claimedBy.has(jobId)) {
            duplicates.push(jobId);
          } else {
            claimedBy.set(jobId, workerId);
          }
        }
      } finally {
        await conn.quit();
      }
    }

    await Promise.all(
      Array.from({ length: WORKER_COUNT }, (_, i) => fakeWorker(`worker-${i}`))
    );

    expect(duplicates).toEqual([]);
    expect(claimedBy.size).toBe(JOB_COUNT);
    for (const id of jobIds) {
      expect(claimedBy.has(id)).toBe(true);
    }

    await queue._resetForTests();
  }, 30_000);
});

describe("global rate limiting", () => {
  it("does not let claim throughput exceed the configured rate across many concurrent claimers", async () => {
    const RATE = 20;
    const queue = makeQueue({ rateLimitPerSec: RATE, rateBucketCapacity: RATE, leaseMs: 60_000 });

    const JOB_COUNT = 100;
    for (let i = 0; i < JOB_COUNT; i++) await queue.enqueue({ i });

    const claimTimestamps: number[] = [];
    const start = Date.now();

    async function fakeWorker() {
      const conn = createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) });
      try {
        while (Date.now() - start < 4000) {
          const raw = await conn.rlqClaim(
            queue.keys.pending,
            queue.keys.delayed,
            queue.keys.inflight,
            queue.keys.ratelimit,
            Date.now(),
            queue.config.leaseMs,
            queue.config.rateBucketCapacity,
            queue.config.rateLimitPerSec / 1000,
            200,
            queue.keys.jobPrefix
          );
          if (raw.length > 0 && raw[0] !== "RATE_LIMITED") {
            claimTimestamps.push(Date.now());
          } else {
            await new Promise((r) => setTimeout(r, 10));
          }
        }
      } finally {
        await conn.quit();
      }
    }

    await Promise.all(Array.from({ length: 10 }, fakeWorker));

    const perSecond = new Map<number, number>();
    for (const t of claimTimestamps) {
      const bucket = Math.floor((t - start) / 1000);
      perSecond.set(bucket, (perSecond.get(bucket) ?? 0) + 1);
    }
    for (const [bucket, count] of perSecond) {
      const tolerance = bucket === 0 ? RATE * 2 + 5 : RATE + Math.ceil(RATE * 0.5);
      expect(count).toBeLessThanOrEqual(tolerance);
    }

    await queue._resetForTests();
  }, 15_000);
});

describe("crashed worker recovery (lease expiry)", () => {
  it("makes a job available again after its lease expires without a heartbeat", async () => {
    const queue = makeQueue({ leaseMs: 200, retryBaseDelayMs: 10, retryMaxDelayMs: 50 });
    const jobId = await queue.enqueue({ hello: "world" });

    const first = await redis.rlqClaim(
      queue.keys.pending, queue.keys.delayed, queue.keys.inflight, queue.keys.ratelimit,
      Date.now(), queue.config.leaseMs, queue.config.rateBucketCapacity,
      queue.config.rateLimitPerSec / 1000, 200, queue.keys.jobPrefix
    );
    expect(first[0]).toBe(jobId);

    const second = await redis.rlqClaim(
      queue.keys.pending, queue.keys.delayed, queue.keys.inflight, queue.keys.ratelimit,
      Date.now(), queue.config.leaseMs, queue.config.rateBucketCapacity,
      queue.config.rateLimitPerSec / 1000, 200, queue.keys.jobPrefix
    );
    expect(second.length).toBe(0);

    await new Promise((r) => setTimeout(r, 300));
    const [requeued] = await redis.rlqReap(
      queue.keys.inflight, queue.keys.delayed, queue.keys.dead,
      Date.now(), queue.keys.jobPrefix, 100, queue.config.retryBaseDelayMs, queue.config.retryMaxDelayMs
    );
    expect(requeued).toBe(1);

    await new Promise((r) => setTimeout(r, 100));
    const third = await redis.rlqClaim(
      queue.keys.pending, queue.keys.delayed, queue.keys.inflight, queue.keys.ratelimit,
      Date.now(), queue.config.leaseMs, queue.config.rateBucketCapacity,
      queue.config.rateLimitPerSec / 1000, 200, queue.keys.jobPrefix
    );
    expect(third[0]).toBe(jobId);

    await queue._resetForTests();
  }, 10_000);
});