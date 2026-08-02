export type Priority = 1 | 2 | 3 | 4 | 5; // 5 = highest priority, 1 = lowest

export interface EnqueueOptions {
  priority?: Priority;      // default 3
  maxRetries?: number;      // default 3
}

export interface Job<T = unknown> {
  id: string;
  payload: T;
  priority: Priority;
  maxRetries: number;
  retries: number;
  enqueuedAt: number;   // ms epoch, when it first entered the pending set
  startedAt: number;    // ms epoch, when this claim happened
  leaseExpiresAt: number;
}

export type ClaimResult<T = unknown> =
  | { status: "claimed"; job: Job<T> }
  | { status: "empty" }        // nothing pending right now
  | { status: "rate_limited" }; // pending jobs exist but the token bucket is dry

export interface QueueStats {
  pending: number;
  inFlight: number;
  delayed: number;
  deadLetter: number;
  avgTimeInQueueMs: number | null; // null if no jobs have been claimed yet
}

export interface QueueConfig {
  keyPrefix: string;       // Redis key namespace, e.g. "rlq"
  leaseMs: number;         // how long a worker has to complete/heartbeat a job before it's reclaimed
  rateLimitPerSec: number; // global cap on job STARTS per second, across all workers
  rateBucketCapacity: number; // burst allowance (defaults to rateLimitPerSec)
  retryBaseDelayMs: number;   // backoff base (delay = base * 2^attempt, capped, plus jitter)
  retryMaxDelayMs: number;
}

export const DEFAULT_CONFIG: QueueConfig = {
  keyPrefix: "rlq",
  leaseMs: 30_000,
  rateLimitPerSec: 50,
  rateBucketCapacity: 50,
  retryBaseDelayMs: 500,
  retryMaxDelayMs: 30_000,
};
