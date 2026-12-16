import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { claimJobs } from '../src/queue/claim.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { recoverExpiredLeases } from '../src/queue/lease.ts';
import type { Job } from '../src/queue/types.ts';
import { LeaseDeadlineError, LeaseLostError } from '../src/worker/abort-reasons.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, deferred, getJob, waitFor } from './helpers.ts';
import { TcpProxy } from './tcp-proxy.ts';

let pool: pg.Pool;
const cleanups: (() => Promise<void>)[] = [];

beforeAll(() => {
  pool = createTestPool();
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});
afterEach(async () => {
  for (const c of cleanups.splice(0).reverse()) await c();
});

function startWorker(handlers: HandlerMap, opts: Partial<WorkerOptions> & { url?: string; queryTimeoutMs?: number } = {}) {
  const { url = TEST_DATABASE_URL, queryTimeoutMs, ...workerOpts } = opts;
  const mk = (max: number) =>
    createPool({ connectionString: url, max, applicationName: 'jobqueue-test-worker', ...(queryTimeoutMs ? { queryTimeoutMs } : {}) });
  const workerPool = mk(3);
  const controlPool = mk(1);
  const { logger, entries } = captureLogger();
  const worker = new Worker({ pool: workerPool, controlPool, handlers, logger, pollIntervalMs: 20, ...workerOpts });
  worker.start();
  cleanups.push(async () => {
    await worker.shutdown(2_000);
    await Promise.allSettled([workerPool.end(), controlPool.end()]);
  });
  return { worker, logs: entries };
}

/** A handler that runs until aborted, recording when and why. */
function untilAborted() {
  const started = deferred<string>();
  const aborted = deferred<{ at: number; reason: unknown }>();
  const handler = async ({ id, signal }: { id: string; signal: AbortSignal }) => {
    started.resolve(id);
    await new Promise<void>((_resolve, reject) => {
      signal.addEventListener('abort', () => {
        aborted.resolve({ at: performance.now(), reason: signal.reason });
        reject(signal.reason);
      });
    });
  };
  return { handler, started: started.promise, aborted: aborted.promise };
}

describe('heartbeat', () => {
  it('keeps a job that runs longer than its lease from being recovered', async () => {
    const { job } = await enqueue(pool, { type: 'long' });
    const { worker } = startWorker(
      { long: async ({ signal }) => void (await new Promise((r, j) => { const t = setTimeout(r, 2_500); signal.addEventListener('abort', () => { clearTimeout(t); j(signal.reason); }); })) },
      { leaseMs: 1_000, heartbeatIntervalMs: 200 },
    );
    await waitFor(async () => (await getJob(pool, job.id)).locked_by === worker.id, { what: 'worker holds the job' });
    // A second worker that recovers aggressively and would take the job if
    // its lease ever lapsed. Started only now, so it cannot win the initial
    // claim (it has no handler for 'long' and would fail the job).
    const { worker: watcher } = startWorker({}, { recoveryIntervalMs: 50, leaseMs: 1_000, heartbeatIntervalMs: 200 });

    const first = (await getJob(pool, job.id)).lease_expires_at!.getTime();
    await new Promise((r) => setTimeout(r, 1_500)); // longer than the 1 s lease
    const later = (await getJob(pool, job.id)).lease_expires_at!.getTime();
    expect(later).toBeGreaterThan(first);

    const done = await waitFor(async () => {
      const row = await getJob(pool, job.id);
      return row.status === 'DONE' ? row : null;
    });
    expect(done).toMatchObject({ attempts: 1, lease_version: 1 });
    expect(watcher.stats.recovered).toBe(0);
    expect(worker.stats).toMatchObject({ completed: 1, leasesLost: 0, deadlinesMissed: 0 });
  });

  it('aborts the handler when the job was reclaimed, and never writes to it', async () => {
    const { job } = await enqueue(pool, { type: 'hold' });
    const h = untilAborted();
    const { worker, logs } = startWorker({ hold: h.handler }, { leaseMs: 2_000, heartbeatIntervalMs: 300 });
    await h.started;

    // Behind the worker's back: the lease expires, recovery runs and another
    // worker claims the job (what happens if this worker stalled). One
    // transaction, so the job is never visibly READY in between: otherwise
    // this worker's own claim loop could grab it before "worker B" does.
    const tx = await pool.connect();
    let b: Job | undefined;
    try {
      await tx.query('BEGIN');
      await tx.query(`UPDATE jobs SET lease_expires_at = now() - interval '1 ms' WHERE id = $1`, [job.id]);
      expect(await recoverExpiredLeases(tx)).toHaveLength(1);
      [b] = await claimJobs(tx, { workerId: 'worker-b', limit: 1, leaseMs: 30_000 });
      await tx.query('COMMIT');
    } finally {
      await tx.query('ROLLBACK').catch(() => undefined);
      tx.release();
    }
    expect(b).toMatchObject({ id: job.id, lease_version: 2 });

    const { reason } = await h.aborted;
    expect(reason).toBeInstanceOf(LeaseLostError);
    await waitFor(() => worker.activeCount === 0);
    expect(logs.find((l) => l.msg === 'lease lost')?.fields).toMatchObject({ action: 'heartbeat', job_id: job.id });
    expect(logs.some((l) => l.msg === 'handler settled after its lease was lost; result discarded')).toBe(true);
    // B's claim is untouched: no heartbeat, complete or fail from the old worker landed.
    expect(await getJob(pool, job.id)).toEqual(b);
  });
});

describe('recovery by another worker', () => {
  it('a job whose worker died is recovered and completed by another worker', async () => {
    const { job } = await enqueue(pool, { type: 'work' });
    // The "crashed" worker: claims with a short lease and never heartbeats.
    await claimJobs(pool, { workerId: 'crashed-worker', limit: 1, leaseMs: 500 });
    const ran: number[] = [];
    const { worker, logs } = startWorker({ work: async ({ attempt }) => void ran.push(attempt) }, { recoveryIntervalMs: 100 });

    const done = await waitFor(async () => {
      const row = await getJob(pool, job.id);
      return row.status === 'DONE' ? row : null;
    });
    expect(ran).toEqual([2]);
    expect(done).toMatchObject({ attempts: 2, lease_version: 2 });
    expect(worker.stats.recovered).toBe(1);
    expect(logs.find((l) => l.msg === 'lease recovered')?.fields).toMatchObject({
      job_id: job.id,
      previous_owner: 'crashed-worker',
      new_status: 'READY',
    });
  });
});

describe('losing the database connection', () => {
  // Lease 2 s, safety margin 200 ms: the local deadline is 1.8 s after the
  // last successful claim/heartbeat was SENT. Heartbeats every 300 ms.
  const LEASE_MS = 2_000;
  const MARGIN_MS = 200;

  it.each(['blackhole', 'reset'] as const)(
    'aborts the handler before its lease expires in the database (%s)',
    async (failure) => {
      const proxy = new TcpProxy('127.0.0.1', Number(new URL(TEST_DATABASE_URL).port));
      await proxy.start();
      cleanups.push(() => proxy.close());

      const { job } = await enqueue(pool, { type: 'hold' });
      const h = untilAborted();
      const { worker, logs } = startWorker(
        { hold: h.handler },
        { url: proxy.url(TEST_DATABASE_URL), leaseMs: LEASE_MS, leaseSafetyMarginMs: MARGIN_MS, heartbeatIntervalMs: 300, queryTimeoutMs: 1_000 },
      );
      await h.started;
      await new Promise((r) => setTimeout(r, 700)); // a couple of heartbeats succeed

      const cutAt = performance.now();
      if (failure === 'blackhole') proxy.blackhole();
      else proxy.reset();

      // At the moment of the abort, ask PostgreSQL (directly, not via the
      // proxy) whether the lease is still valid there.
      const dbAtAbort = h.aborted.then(async () => {
        const { rows } = await pool.query<{ status: string; remaining_ms: number }>(
          `SELECT status, extract(epoch FROM lease_expires_at - now())::float8 * 1000 AS remaining_ms FROM jobs WHERE id = $1`,
          [job.id],
        );
        return rows[0]!;
      });
      const { at, reason } = await h.aborted;
      expect(reason).toBeInstanceOf(LeaseDeadlineError);

      // The last successful renewal was sent at most one heartbeat interval
      // (plus its round trip) before the cut, so the abort comes no later
      // than 1.8 s after the cut, and well after a single heartbeat interval.
      const afterCut = at - cutAt;
      expect(afterCut).toBeLessThanOrEqual(LEASE_MS - MARGIN_MS + 50);
      expect(afterCut).toBeGreaterThan(LEASE_MS - MARGIN_MS - 300 - 300);

      // The point of the local deadline: we stopped while the database still
      // considered the lease ours, so no other worker could have started the
      // job yet. At least the safety margin was left (minus query latency).
      const db = await dbAtAbort;
      expect(db.status).toBe('RUNNING');
      expect(db.remaining_ms).toBeGreaterThan(0);

      expect(logs.some((l) => l.msg === 'lease deadline passed; aborting handler')).toBe(true);
      expect(worker.stats.deadlinesMissed).toBe(1);
    },
  );
});
