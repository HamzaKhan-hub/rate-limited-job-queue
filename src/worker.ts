import type { QueueRedis } from "./redisClient.js";
import { createRedis } from "./redisClient.js";
import { Queue } from "./queue.js";
import type { Job, ClaimResult, Priority } from "./types.js";

export type Handler<T = unknown> = (job: Job<T>) => Promise<void>;

export interface WorkerOptions {
  concurrency?: number;      // how many jobs this single worker process handles in parallel
  reapIntervalMs?: number;   // how often this worker checks for expired leases
  minPollMs?: number;        // floor for idle backoff
  maxPollMs?: number;        // ceiling for idle backoff
  promoteBatchLimit?: number;
}

const DEFAULT_WORKER_OPTIONS: Required<WorkerOptions> = {
  concurrency: 1,
  reapIntervalMs: 5_000,
  minPollMs: 50,
  maxPollMs: 2_000,
  promoteBatchLimit: 200,
};

function jitteredBackoff(attempt: number, baseMs: number, maxMs: number): number {
  const exp = Math.min(maxMs, baseMs * 2 ** attempt);
  // full jitter (AWS-style): random in [0, exp] -- avoids thundering herd of retries all
  // landing at exactly the same instant.
  return Math.random() * exp;
}

export class Worker<T = unknown> {
  private readonly queue: Queue;
  private readonly redis: QueueRedis;
  private readonly subRedis: QueueRedis; // separate connection: dedicated to pub/sub, per ioredis rules
  private readonly opts: Required<WorkerOptions>;
  private readonly handler: Handler<T>;
  private running = false;
  private reapTimer: ReturnType<typeof setInterval> | null = null;
  private wakeResolvers: Array<() => void> = [];
  public readonly id: string;

  constructor(queue: Queue, handler: Handler<T>, opts: WorkerOptions = {}, redisFactory: () => QueueRedis = () => createRedis()) {
    this.queue = queue;
    this.redis = queue.redis;
    this.handler = handler;
    this.opts = { ...DEFAULT_WORKER_OPTIONS, ...opts };
    this.id = `w-${Math.random().toString(36).slice(2, 10)}`;
    this.subRedis = redisFactory();
  }

  /** Start processing. Resolves once `stop()` has been called and in-flight handlers drained. */
  async start(): Promise<void> {
    this.running = true;

    // No-busy-poll mechanism: subscribe to the notify channel so idle workers wake up
    // immediately when a new job is enqueued or a delayed/retry job is promoted, instead of
    // spinning on Redis. The periodic poll below is only a safety net (e.g. in case a pub/sub
    // message is dropped due to a reconnect window) and its interval backs off while idle.
    await this.subRedis.subscribe(this.queue.keys.notify);
    this.subRedis.on("message", () => this.wake());

    const loops = Array.from({ length: this.opts.concurrency }, () => this.loop());
    this.reapTimer = setInterval(() => {
      this.queue.redis
        .rlqReap(
          this.queue.keys.inflight,
          this.queue.keys.delayed,
          this.queue.keys.dead,
          Date.now(),
          this.queue.keys.jobPrefix,
          this.opts.promoteBatchLimit,
          this.queue.config.retryBaseDelayMs,
          this.queue.config.retryMaxDelayMs
        )
        .catch((err) => console.error(`[${this.id}] reap error`, err));
    }, this.opts.reapIntervalMs);

    await Promise.all(loops);
  }

  async stop(): Promise<void> {
    this.running = false;
    this.wake();
    if (this.reapTimer) clearInterval(this.reapTimer);
    await this.subRedis.quit();
  }

  private wake() {
    const resolvers = this.wakeResolvers;
    this.wakeResolvers = [];
    for (const r of resolvers) r();
  }

  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, ms);
      this.wakeResolvers.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  private async claimOnce(): Promise<ClaimResult<T>> {
    const cfg = this.queue.config;
    const refillPerMs = cfg.rateLimitPerSec / 1000;
    const raw = await this.redis.rlqClaim(
      this.queue.keys.pending,
      this.queue.keys.delayed,
      this.queue.keys.inflight,
      this.queue.keys.ratelimit,
      Date.now(),
      cfg.leaseMs,
      cfg.rateBucketCapacity,
      refillPerMs,
      this.opts.promoteBatchLimit,
      this.queue.keys.jobPrefix
    );

    if (raw.length === 0) return { status: "empty" };
    if (raw[0] === "RATE_LIMITED") return { status: "rate_limited" };

    const [jobId, payloadJson, priority, maxRetries, retries, enqueuedAt] = raw;
    const job: Job<T> = {
      id: jobId,
      payload: JSON.parse(payloadJson) as T,
      priority: Number(priority) as Priority,
      maxRetries: Number(maxRetries),
      retries: Number(retries),
      enqueuedAt: Number(enqueuedAt),
      startedAt: Date.now(),
      leaseExpiresAt: Date.now() + this.queue.config.leaseMs,
    };
    return { status: "claimed", job };
  }

  private async loop(): Promise<void> {
    let idlePollMs = this.opts.minPollMs;

    while (this.running) {
      const result = await this.claimOnce();

      if (result.status === "claimed") {
        idlePollMs = this.opts.minPollMs; // reset backoff once we're getting work
        await this.process(result.job);
        continue; // immediately try to claim again, no artificial delay
      }

      if (result.status === "rate_limited") {
        // We know exactly how long until at least one token is available -- sleep that long
        // instead of guessing, which keeps us responsive without hammering Redis.
        const refillPerMs = this.queue.config.rateLimitPerSec / 1000;
        const waitMs = Math.max(5, Math.min(this.opts.maxPollMs, Math.ceil(1 / refillPerMs)));
        await this.sleep(waitMs);
        continue;
      }

      // status === "empty": exponential-ish idle backoff, capped, interrupted instantly by
      // pub/sub wake-ups when a new job arrives.
      await this.sleep(idlePollMs);
      idlePollMs = Math.min(this.opts.maxPollMs, idlePollMs * 1.5);
    }
  }

  private async process(job: Job<T>): Promise<void> {
    try {
      await this.handler(job);
      const removedOwnership = await this.redis.rlqComplete(
        this.queue.keys.inflight,
        this.queue.keys.job(job.id),
        this.queue.keys.stats,
        job.id,
        Date.now(),
        3600 // keep completed job hashes around for 1h for inspection, then let Redis expire them
      );
      if (removedOwnership === 0) {
        // We finished the work, but our lease had already expired and the reaper reassigned
        // this job elsewhere. See README "failure mode not handled" for the implication.
        console.warn(`[${this.id}] completed job ${job.id} after lease expiry -- possible duplicate execution`);
      }
    } catch (err) {
      const attempt = job.retries; // retries so far, before this failure is recorded
      const delay = jitteredBackoff(attempt, this.queue.config.retryBaseDelayMs, this.queue.config.retryMaxDelayMs);
      const readyAt = Date.now() + delay;
      await this.redis.rlqFail(
        this.queue.keys.inflight,
        this.queue.keys.delayed,
        this.queue.keys.dead,
        this.queue.keys.job(job.id),
        job.id,
        Date.now(),
        readyAt,
        err instanceof Error ? err.message : String(err)
      );
    }
  }

  /** Call from within a long-running handler to extend the lease before it expires. */
  async heartbeat(jobId: string): Promise<boolean> {
    const result = await this.redis.rlqHeartbeat(
      this.queue.keys.inflight,
      this.queue.keys.job(jobId),
      jobId,
      Date.now(),
      this.queue.config.leaseMs
    );
    return result === 1;
  }
}
