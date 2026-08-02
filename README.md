# rate-limited-queue

A Redis-backed job queue with priority, global rate limiting, crash-safe lease/heartbeat
recovery, and exponential-backoff retries — built directly on `ioredis` with no queue library.

## Quick start

```bash
npm install
# needs a Redis reachable at localhost:6379 (docker run -p 6379:6379 redis, or your own)
npm run test        # concurrency / rate-limit / lease-expiry test suite (vitest)
npm run loadtest     # pushes 10,000 jobs, reports throughput vs configured limit
npm run worker       # run one worker process; run this command again in another terminal
                     # to see two independent processes safely share the same queue
```

Example producer usage:

```ts
import { createRedis, Queue } from "./src/index.js";

const redis = createRedis({ host: "localhost", port: 6379 });
const queue = new Queue(redis, { rateLimitPerSec: 50, leaseMs: 30_000 });

await queue.enqueue({ userId: 42, action: "send-email" }, { priority: 5, maxRetries: 3 });
console.log(await queue.getStats());
```

Example worker usage (see `scripts/run-worker.ts` for a full runnable version):

```ts
import { Worker } from "./src/index.js";

const worker = new Worker(queue, async (job) => {
  await sendEmail(job.payload);
  // for jobs that might run longer than leaseMs, call:
  // await worker.heartbeat(job.id);
});
await worker.start();
```

## Data model (all keys are namespaced under a configurable `keyPrefix`)

| Key                | Type       | Purpose |
|--------------------|------------|---------|
| `job:{id}`         | hash       | payload, priority, maxRetries, retries, timestamps, status |
| `pending`          | sorted set | jobs ready to be claimed, scored so highest priority + earliest arrival pops first |
| `delayed`          | sorted set | jobs waiting out a retry backoff, scored by the time they become eligible again |
| `inflight`         | sorted set | claimed jobs currently being worked, scored by **lease expiry time** |
| `dead`             | set        | permanently failed jobs (dead-letter) |
| `ratelimit`        | hash       | token-bucket state: `tokens`, `lastRefill` |
| `stats`            | hash       | `totalQueueTimeMs` / `completedCount` running totals, for avg time-in-queue |
| `notify`           | pub/sub channel | wakes idle workers instead of them polling blindly |

## Concurrency model — why it's correct

**The core guarantee (no two workers ever get the same job) rests entirely on one fact: Redis
executes a Lua script as a single atomic, uninterruptible unit.** Redis's command loop is
single-threaded; while `claim.lua` is running, no other client's command — not another
`EVALSHA`, not a plain `ZREM`, nothing — can execute on that Redis instance. So the sequence
inside `claim.lua`:

1. promote due delayed jobs,
2. refill and check the rate-limit token bucket,
3. pop the lowest-score member of `pending`,
4. remove it from `pending` and add it to `inflight` with a lease deadline,

happens as one indivisible step from the point of view of every other client. If Worker A and
Worker B both call `EVALSHA claim.lua` at literally the same millisecond, Redis simply picks an
order to execute them in (it always does — that's how a single-threaded server handles
concurrent connections). Whichever one runs first will `ZREM` the job out of `pending` *before*
the second one's script body even starts reading `pending`. The second call then sees an empty
(or different) top-of-queue and gets a different job, or nothing. There is no window in which
both scripts can observe the same job as available — that window doesn't exist, because there's
never a moment where two scripts' bodies are interleaved.

This is a fundamentally different (and stronger, and simpler) guarantee than `WATCH`/`MULTI`
optimistic transactions, which detect a conflicting write *after the fact* and require a
retry loop; a Lua script never has a conflict to detect because nothing else can run
concurrently with it in the first place. It's also simpler than Redlock, which exists to
coordinate a mutex across *multiple independent Redis instances/masters*; here there's a single
logical Redis (or a primary + replicas, which is the normal case) doing the arbitration, so a
distributed-lock protocol would be solving a problem we don't have and adding failure modes
(clock drift between lock managers, lock-validity-time tuning) we don't need.

**Crash recovery (leases) is safe for the same reason.** `reap.lua` does
`ZRANGEBYSCORE inflight -inf now` + `ZREM` per job inside one script. If two workers'
reap timers fire around the same moment, the first script invocation to run removes the job
from `inflight`; the second invocation's `ZRANGEBYSCORE` (which runs strictly after the first
script has fully finished, per the same single-threaded argument) will simply not find that job
id anymore, because it's already gone. So a lease can be reclaimed exactly once, never twice, no
matter how many workers are running the reaper concurrently.

**The rate limiter is a token bucket living in the same script as the claim**, not a separate
check-then-act pair of Redis calls. That matters: if "check tokens" and "consume a token +
claim a job" were two round trips, two workers could both see 1 token available, both proceed,
and both consume it — over-shooting the rate limit. Because refill, the `< 1` check, and the
decrement all happen inside the same atomic script as the job pop, the whole "is a start
allowed right now, and if so take both a token and a job" decision is one atomic step.

**Idle workers don't poll blindly.** Each worker subscribes to a pub/sub channel that the
producer (and the delayed-job promoter) publish to on every enqueue/promotion, so an idle
worker wakes up immediately when there's real work, rather than sleeping through it. A capped,
backing-off poll (starting at `minPollMs`, growing toward `maxPollMs`) still runs underneath as
a safety net for the case where a pub/sub message is dropped during a reconnect — Redis pub/sub
has no delivery guarantee, so relying on it alone would be unsafe, but relying on it *plus* a
cheap backoff poll gives both responsiveness and no dropped-work risk. When a worker is
specifically rate-limited (jobs exist, tokens don't), it computes the exact time until the next
token is available and sleeps that long, rather than guessing — this keeps rate-limited workers
from re-polling many times per second while still starting work the instant it's legal to.

## The one failure mode I chose not to handle

**A job can be executed twice if a worker's lease expires *while it is still actually running
and about to finish successfully*** — e.g. the handler took longer than `leaseMs` because of a
slow downstream API, the reaper fires and re-queues the job to another worker, that second
worker starts it, and then the *original* worker finishes and calls `complete()`. `rlqComplete`
detects this (`ZREM` on `inflight` returns 0 because the job's already been removed/re-added by
the reaper) and logs a warning instead of corrupting stats — but by that point the job's side
effects (e.g. "send an email") may have already happened twice, once from each worker.

I didn't handle this because doing so properly requires either (a) idempotent job handlers
(the actual, standard, industry answer — e.g. include a job id / idempotency key the downstream
system dedupes on) or (b) a fencing-token scheme where every write the handler performs must be
guarded by comparing the current lease "generation" against the one the worker was issued,
which pushes a real requirement onto *how jobs are written*, not just onto the queue engine.
Solving it inside the queue alone, without cooperation from the job handler, is not actually
possible for handlers with external side effects (you cannot revoke an email that already sent).
The mitigations I did include — a generous default `leaseMs`, a `heartbeat()` method so
long-running jobs can renew their lease before it expires, and the explicit warning log when a
stale completion is detected — reduce the frequency of this scenario to "worker died or was
network-partitioned for the full lease duration," which is the honest, irreducible edge of what
an at-least-once queue can guarantee without idempotency support from the handler side. This
system is therefore **at-least-once delivery**, not exactly-once — which is the same tradeoff
BullMQ, Sidekiq, SQS standard queues, and basically every lease-based queue make.

## Design choices worth calling out to your client

- **Priority + FIFO scoring**: `pending` score = `(10 - priority) * 1e13 + enqueuedAtMs`. This
  keeps the sorted set a single structure (simpler than 5 separate lists) while guaranteeing
  higher priority always sorts first, and FIFO order within a priority tier.
- **Jitter is computed in TypeScript for `fail.lua`**, but inside Lua (via `redis.call("TIME")`)
  for `reap.lua`, because the reaper needs to compute backoff for potentially many jobs in one
  batch without a round trip per job. Both avoid `math.random()` inside Lua, which is only
  seeded once per script *load* in Redis's Lua sandbox and so isn't a fresh random draw per call.
- **`rateBucketCapacity` defaults to `rateLimitPerSec`** (no extra burst allowance) but is
  separately configurable if you want a queue that can burst above the sustained rate briefly.

## Running against a real Redis

```bash
docker run -d --name rlq-redis -p 6379:6379 redis:7
npm install
npm test
REDIS_HOST=localhost LOADTEST_JOBS=10000 LOADTEST_RATE=200 LOADTEST_WORKERS=8 npm run loadtest
```
