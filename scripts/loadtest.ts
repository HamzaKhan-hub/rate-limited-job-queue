import { createRedis } from "../src/redisClient.js";
import { Queue } from "../src/queue.js";
import { Worker } from "../src/worker.js";

const JOB_COUNT = Number(process.env.LOADTEST_JOBS ?? 10_000);
const RATE_LIMIT = Number(process.env.LOADTEST_RATE ?? 200); // jobs/sec, global
const WORKER_PROCESSES = Number(process.env.LOADTEST_WORKERS ?? 8); // simulated concurrent workers
const FAKE_JOB_DURATION_MS = Number(process.env.LOADTEST_JOB_MS ?? 20); // how "long" fake work takes

async function main() {
  const redis = createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) });
  const queue = new Queue(redis, {
    keyPrefix: `rlq-loadtest-${Date.now()}`,
    rateLimitPerSec: RATE_LIMIT,
    rateBucketCapacity: RATE_LIMIT,
    leaseMs: 15_000,
  });

  console.log(`Enqueuing ${JOB_COUNT} jobs...`);
  const enqueueStart = Date.now();
  // Pipeline-ish: fire enqueues concurrently in chunks to avoid opening JOB_COUNT promises at once.
  const CHUNK = 200;
  for (let i = 0; i < JOB_COUNT; i += CHUNK) {
    const chunk = Array.from({ length: Math.min(CHUNK, JOB_COUNT - i) }, (_, j) =>
      queue.enqueue({ n: i + j }, { priority: (((i + j) % 5) + 1) as 1 | 2 | 3 | 4 | 5 })
    );
    await Promise.all(chunk);
  }
  console.log(`Enqueue done in ${Date.now() - enqueueStart}ms`);

  let completed = 0;
  let failed = 0;
  const startTimes: number[] = [];

  const workers = Array.from({ length: WORKER_PROCESSES }, () =>
    new Worker(
      queue,
      async () => {
        startTimes.push(Date.now());
        // simulate real work
        await new Promise((r) => setTimeout(r, FAKE_JOB_DURATION_MS));
        completed++;
      },
      { concurrency: 4 },
      () => createRedis({ host: process.env.REDIS_HOST ?? "127.0.0.1", port: Number(process.env.REDIS_PORT ?? 6379) })
    )
  );

  const processingStart = Date.now();
  const runPromises = workers.map((w) => w.start());

  // Poll stats until pending+inflight+delayed hit zero, or a safety timeout is reached.
  const SAFETY_TIMEOUT_MS = 5 * 60_000;
  while (Date.now() - processingStart < SAFETY_TIMEOUT_MS) {
    const stats = await queue.getStats();
    if (stats.pending === 0 && stats.inFlight === 0 && stats.delayed === 0) break;
    await new Promise((r) => setTimeout(r, 250));
  }
  const wallMs = Date.now() - processingStart;

  await Promise.all(workers.map((w) => w.stop()));
  await Promise.race([Promise.all(runPromises), new Promise((r) => setTimeout(r, 1000))]);

  const finalStats = await queue.getStats();
  const achievedRatePerSec = completed / (wallMs / 1000);

  // Compute the max jobs started in any 1-second window, to see peak burst vs configured cap.
  const perSecond = new Map<number, number>();
  for (const t of startTimes) {
    const bucket = Math.floor((t - processingStart) / 1000);
    perSecond.set(bucket, (perSecond.get(bucket) ?? 0) + 1);
  }
  const peakPerSecond = Math.max(0, ...perSecond.values());

  console.log("\n===== Load test results =====");
  console.log(`Jobs enqueued:          ${JOB_COUNT}`);
  console.log(`Jobs completed:         ${completed}`);
  console.log(`Jobs failed permanently:${finalStats.deadLetter}`);
  console.log(`Configured rate limit:  ${RATE_LIMIT} jobs/sec`);
  console.log(`Wall clock time:        ${(wallMs / 1000).toFixed(2)}s`);
  console.log(`Achieved avg throughput:${achievedRatePerSec.toFixed(1)} jobs/sec`);
  console.log(`Peak jobs started in any 1s window: ${peakPerSecond}`);
  console.log(`Avg time-in-queue:      ${finalStats.avgTimeInQueueMs?.toFixed(1) ?? "n/a"} ms`);
  console.log(`Final pending/inflight/delayed/dead: ${finalStats.pending}/${finalStats.inFlight}/${finalStats.delayed}/${finalStats.deadLetter}`);
  console.log("==============================\n");

  await queue._resetForTests();
  await redis.quit();
  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
