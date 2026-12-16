import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { claimJobs } from '../src/queue/claim.ts';
import { failJob } from '../src/queue/complete.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { Job } from '../src/queue/types.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, getJob, insertJobs, waitFor } from './helpers.ts';

let pool: pg.Pool;
let workerPool: pg.Pool;
const workers: Worker[] = [];

beforeAll(() => {
  pool = createTestPool();
  workerPool = createPool({ connectionString: TEST_DATABASE_URL, max: 4, applicationName: 'jobqueue-test-worker' });
});
afterAll(async () => {
  await workerPool.end();
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});
afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.stop()));
});

function startWorker(handlers: HandlerMap, opts: Partial<WorkerOptions> = {}) {
  const { logger, entries } = captureLogger();
  const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, ...opts });
  workers.push(worker);
  worker.start();
  return { worker, logs: entries };
}

const claimOne = async (): Promise<Job | undefined> =>
  (await claimJobs(pool, { workerId: 'w', limit: 1, leaseMs: 30_000 }))[0];

async function dbNowText(): Promise<string> {
  return (await pool.query<{ t: string }>('SELECT now()::text AS t')).rows[0]!.t;
}

describe('failJob with a retry delay', () => {
  it('schedules the retry on the database clock and recalculates sort_at', async () => {
    await enqueue(pool, { type: 'x', priority: 3 });
    const job = (await claimOne())!;
    const before = await dbNowText();
    expect(await failJob(pool, { id: job.id, leaseVersion: job.lease_version }, 'Error: boom', 60_000)).toBe('READY');
    const after = await dbNowText();

    const { rows } = await pool.query<{ in_window: boolean; head_start_min: number }>(
      `SELECT run_at BETWEEN $2::timestamptz + interval '60 seconds' AND $3::timestamptz + interval '60 seconds' AS in_window,
              extract(epoch FROM run_at - sort_at)::float8 / 60 AS head_start_min
       FROM jobs WHERE id = $1`,
      [job.id, before, after],
    );
    expect(rows[0]).toEqual({ in_window: true, head_start_min: 3 });
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'READY', attempts: 1, finished_at: null, last_error: 'Error: boom' });
  });

  it('a retry is not claimed before its run_at, and is claimed after it', async () => {
    await enqueue(pool, { type: 'x' });
    const job = (await claimOne())!;
    await failJob(pool, { id: job.id, leaseVersion: job.lease_version }, 'Error: boom', 60_000);
    expect(await claimOne()).toBeUndefined();

    // Fast-forward: pretend the 60 s have passed.
    await pool.query(`UPDATE jobs SET run_at = now(), sort_at = now() WHERE id = $1`, [job.id]);
    expect(await claimOne()).toMatchObject({ id: job.id, attempts: 2, lease_version: 2 });
  });

  it('after the last attempt the job is DEAD: finished, unscheduled, never claimed again', async () => {
    await enqueue(pool, { type: 'x', maxAttempts: 2, priority: 4 });
    const first = (await claimOne())!;
    await failJob(pool, { id: first.id, leaseVersion: first.lease_version }, 'Error: one', 0);
    const second = (await claimOne())!;
    const beforeDeath = await getJob(pool, second.id);
    expect(await failJob(pool, { id: second.id, leaseVersion: second.lease_version }, 'Error: two', 60_000)).toBe('DEAD');

    const dead = await getJob(pool, second.id);
    expect(dead).toMatchObject({
      status: 'DEAD',
      attempts: 2,
      max_attempts: 2,
      last_error: 'Error: two',
      locked_by: null,
      lease_expires_at: null,
    });
    expect(dead.finished_at).toBeInstanceOf(Date);
    // The retry delay is ignored: run_at and sort_at are not rescheduled.
    expect(dead.run_at).toEqual(beforeDeath.run_at);
    expect(dead.sort_at).toEqual(beforeDeath.sort_at);
    expect(await claimOne()).toBeUndefined();
  });

  it.each([-1, Number.NaN, Number.POSITIVE_INFINITY])('rejects a retry delay of %s without writing', async (delay) => {
    await enqueue(pool, { type: 'x' });
    const job = (await claimOne())!;
    await expect(failJob(pool, { id: job.id, leaseVersion: job.lease_version }, 'e', delay)).rejects.toThrow(RangeError);
    expect((await getJob(pool, job.id)).status).toBe('RUNNING');
  });

  it('jitter spreads out jobs that fail at the same moment', async () => {
    await insertJobs(pool, 20);
    const jobs = await claimJobs(pool, { workerId: 'w', limit: 20, leaseMs: 30_000 });
    const { computeBackoffMs } = await import('../src/queue/backoff.ts');
    const before = await dbNowText();
    await Promise.all(
      jobs.map((j) =>
        failJob(pool, { id: j.id, leaseVersion: j.lease_version }, 'Error: dependency down', computeBackoffMs(j.attempts, { baseMs: 10_000, maxMs: 300_000 })),
      ),
    );
    const { rows } = await pool.query<{ distinct_run_at: number; min_s: number; max_s: number }>(
      `SELECT count(DISTINCT run_at)::int AS distinct_run_at,
              extract(epoch FROM min(run_at) - $1::timestamptz)::float8 AS min_s,
              extract(epoch FROM max(run_at) - $1::timestamptz)::float8 AS max_s
       FROM jobs`,
      [before],
    );
    expect(rows[0]!.distinct_run_at).toBeGreaterThan(15);
    // Distinct values alone prove little: each write has its own now(), so
    // even identical delays differ by microseconds. Jitter spreads 20 delays
    // over a 2 s window (8-10 s); without it they would sit within the few ms
    // the writes take. A spread under 0.5 s with jitter needs all 20 uniform
    // draws inside one quarter of the window: about 20 x 0.25^19, i.e. never.
    expect(rows[0]!.max_s - rows[0]!.min_s).toBeGreaterThan(0.5);
    // 10 s nominal, minus up to 20% jitter (plus the few ms the writes take).
    expect(rows[0]!.min_s).toBeGreaterThanOrEqual(8);
    expect(rows[0]!.max_s).toBeLessThan(10.5);
  });
});

describe('Worker retries', () => {
  it('retry timing follows 1 s, 2 s, 4 s backoff, then DEAD after max_attempts', async () => {
    const { job } = await enqueue(pool, { type: 'always_fails', maxAttempts: 4 });
    const calledAt: number[] = []; // local monotonic clock
    const dbGapsS: number[] = []; // run_at of this attempt minus start of the previous one, on the DB clock
    let prevStartedAt: string | null = null;

    const { logs } = startWorker({
      always_fails: async ({ id, attempt }) => {
        calledAt.push(performance.now());
        const { rows } = await pool.query<{ started_at: string; gap: number | null }>(
          `SELECT started_at::text, extract(epoch FROM run_at - $2::timestamptz)::float8 AS gap FROM jobs WHERE id = $1`,
          [id, prevStartedAt],
        );
        if (rows[0]!.gap !== null) dbGapsS.push(rows[0]!.gap);
        prevStartedAt = rows[0]!.started_at;
        throw new Error(`attempt ${attempt} failed`);
      },
    });

    const dead = await waitFor(
      async () => {
        const row = await getJob(pool, job.id);
        return row.status === 'DEAD' ? row : null;
      },
      { timeoutMs: 15_000, what: 'job DEAD' },
    );

    expect(calledAt).toHaveLength(4);
    expect(dead).toMatchObject({
      status: 'DEAD',
      attempts: 4,
      last_error: 'Error: attempt 4 failed',
      locked_by: null,
      lease_expires_at: null,
    });
    expect(dead.finished_at).toBeInstanceOf(Date);

    const nominalS = [1, 2, 4];
    // Database clock: the retry's run_at was set at "failure time + delay",
    // and failure came after the previous start, so the gap is at least 80%
    // of nominal, and at most nominal plus the handler/write time.
    expect(dbGapsS).toHaveLength(3);
    dbGapsS.forEach((gap, i) => {
      expect(gap).toBeGreaterThanOrEqual(nominalS[i]! * 0.8);
      expect(gap).toBeLessThan(nominalS[i]! + 0.25);
    });
    // Local monotonic clock: same bounds, plus polling slack (20-30 ms polls).
    for (let i = 1; i < calledAt.length; i++) {
      const gapS = (calledAt[i]! - calledAt[i - 1]!) / 1000;
      expect(gapS).toBeGreaterThanOrEqual(nominalS[i - 1]! * 0.8);
      expect(gapS).toBeLessThan(nominalS[i - 1]! + 0.5);
    }

    const retryLogs = logs.filter((l) => l.msg === 'job failed; will retry');
    expect(retryLogs.map((l) => l.fields.attempt)).toEqual([1, 2, 3]);
    expect(logs.filter((l) => l.msg === 'job dead')).toHaveLength(1);
  });

  it('a job that fails and then succeeds ends DONE, keeping the last error for reference', async () => {
    const { job } = await enqueue(pool, { type: 'fails_twice', maxAttempts: 5 });
    startWorker(
      {
        fails_twice: async ({ attempt }) => {
          if (attempt <= 2) throw new Error(`transient failure ${attempt}`);
        },
      },
      { backoff: { baseMs: 50, maxMs: 1_000 } },
    );
    const done = await waitFor(async () => {
      const row = await getJob(pool, job.id);
      return row.status === 'DONE' ? row : null;
    });
    expect(done).toMatchObject({ attempts: 3, last_error: 'Error: transient failure 2' });
  });

  it('flaky jobs with enough attempts all end DONE', async () => {
    await insertJobs(pool, 40, { type: 'flaky', payload: { fail_percent: 50 }, maxAttempts: 25 });
    const { demoHandlers } = await import('../src/worker/demo-handlers.ts');
    startWorker(demoHandlers, { concurrency: 10, backoff: { baseMs: 10, maxMs: 100 } });
    await waitFor(
      async () => {
        const { rows } = await pool.query<{ n: number }>(`SELECT count(*)::int AS n FROM jobs WHERE status = 'DONE'`);
        return rows[0]!.n === 40;
      },
      { timeoutMs: 20_000, what: '40 flaky jobs DONE' },
    );
    // With a 50% failure rate, some jobs needed more than one attempt.
    const { rows } = await pool.query<{ retried: number }>(`SELECT count(*)::int AS retried FROM jobs WHERE attempts > 1`);
    expect(rows[0]!.retried).toBeGreaterThan(0);
  });
});
