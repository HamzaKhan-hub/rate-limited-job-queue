// Run this file multiple times in separate terminals (or on separate machines pointed at the
// same Redis) to see real multi-process job claiming in action:
//   REDIS_HOST=localhost npx tsx scripts/run-worker.ts
import { createRedis } from "../src/redisClient.js";
import { Queue } from "../src/queue.js";
import { Worker } from "../src/worker.js";

async function main() {
  const redis = createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) });
  const queue = new Queue(redis, {
    keyPrefix: process.env.QUEUE_PREFIX ?? "rlq",
    rateLimitPerSec: Number(process.env.RATE_LIMIT ?? 50),
    rateBucketCapacity: Number(process.env.RATE_LIMIT ?? 50),
  });

  const worker = new Worker(
    queue,
    async (job) => {
      console.log(`[${worker.id}] processing job ${job.id} (priority ${job.priority}, attempt ${job.retries + 1})`, job.payload);
      // Replace with real work. Call `await worker.heartbeat(job.id)` periodically if this
      // can run longer than the configured leaseMs.
      await new Promise((r) => setTimeout(r, 200));
    },
    { concurrency: 4 }
  );

  process.on("SIGINT", async () => {
    console.log("shutting down gracefully...");
    await worker.stop();
    await redis.quit();
    process.exit(0);
  });

  console.log(`Worker ${worker.id} started, watching queue "${queue.config.keyPrefix}"`);
  await worker.start();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
