import { randomUUID } from "node:crypto";
import type { QueueRedis } from "./redisClient.js";
import { DEFAULT_CONFIG, type EnqueueOptions, type QueueConfig, type QueueStats } from "./types.js";

export class Queue {
  readonly redis: QueueRedis;
  readonly config: QueueConfig;

  // Centralized key naming so every module (queue, worker, reaper, admin, tests) agrees.
  readonly keys: {
    pending: string;
    delayed: string;
    inflight: string;
    dead: string;
    ratelimit: string;
    stats: string;
    notify: string;
    jobPrefix: string;
    job: (id: string) => string;
  };

  constructor(redis: QueueRedis, config: Partial<QueueConfig> = {}) {
    this.redis = redis;
    this.config = { ...DEFAULT_CONFIG, ...config };
    const p = this.config.keyPrefix;
    const jobPrefix = `${p}:job:`;
    this.keys = {
      pending: `${p}:pending`,
      delayed: `${p}:delayed`,
      inflight: `${p}:inflight`,
      dead: `${p}:dead`,
      ratelimit: `${p}:ratelimit`,
      stats: `${p}:stats`,
      notify: `${p}:notify`,
      jobPrefix,
      job: (id: string) => `${jobPrefix}${id}`,
    };
  }

  /** Producer API: add a job to the queue. Returns the generated job id. */
  async enqueue<T>(payload: T, opts: EnqueueOptions = {}): Promise<string> {
    const jobId = randomUUID();
    const priority = opts.priority ?? 3;
    const maxRetries = opts.maxRetries ?? 3;
    const now = Date.now();

    await this.redis.rlqEnqueue(
      this.keys.job(jobId),
      this.keys.pending,
      this.keys.notify,
      jobId,
      JSON.stringify(payload),
      priority,
      maxRetries,
      now
    );

    return jobId;
  }

  /** Admin/query API described in requirement 6. */
  async getStats(): Promise<QueueStats> {
    const [pending, inflight, delayed, dead, statsHash] = await Promise.all([
      this.redis.zcard(this.keys.pending),
      this.redis.zcard(this.keys.inflight),
      this.redis.zcard(this.keys.delayed),
      this.redis.scard(this.keys.dead),
      this.redis.hmget(this.keys.stats, "totalQueueTimeMs", "completedCount"),
    ]);

    const totalQueueTimeMs = Number(statsHash[0] ?? 0);
    const completedCount = Number(statsHash[1] ?? 0);

    return {
      pending,
      inFlight: inflight,
      delayed,
      deadLetter: dead,
      avgTimeInQueueMs: completedCount > 0 ? totalQueueTimeMs / completedCount : null,
    };
  }

  async getJob(jobId: string) {
    const data = await this.redis.hgetall(this.keys.job(jobId));
    return Object.keys(data).length > 0 ? data : null;
  }

  async listDeadLetter(limit = 100): Promise<string[]> {
    return this.redis.srandmember(this.keys.dead, limit);
  }

  /** Danger: wipes every key this queue instance owns. Intended for tests only. */
  async _resetForTests(): Promise<void> {
    const keys = await this.redis.keys(`${this.config.keyPrefix}:*`);
    if (keys.length > 0) await this.redis.del(...keys);
  }
}
