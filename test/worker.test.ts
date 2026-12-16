import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { demoHandlers } from '../src/worker/demo-handlers.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, deferred, getJob, insertJobs, waitFor } from './helpers.ts';

const WORKER_APP_NAME = 'jobqueue-test-worker';

let pool: pg.Pool; // the test's own connections, for setup and assertions
let workerPool: pg.Pool; // what the worker under test uses
const workers: Worker[] = [];

beforeAll(() => {
  pool = createTestPool();
  workerPool = createPool({ connectionString: TEST_DATABASE_URL, max: 4, applicationName: WORKER_APP_NAME });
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

async function countByStatus(): Promise<Record<string, number>> {
  const { rows } = await pool.query<{ status: string; n: number }>(
    'SELECT status, count(*)::int AS n FROM jobs GROUP BY status',
  );
  return Object.fromEntries(rows.map((r) => [r.status, r.n]));
}

describe('Worker', () => {
  it('runs jobs to DONE and the fake email is recorded once per job', async () => {
    await insertJobs(pool, 50, { type: 'send_email', payload: { to: 'a@example.com', subject: 'hi' } });
    const { logs } = startWorker(demoHandlers, { concurrency: 5 });
    await waitFor(async () => (await countByStatus()).DONE === 50, {
      what: '50 jobs DONE',
      diagnose: async () => ({
        counts: await countByStatus(),
        errors: (await pool.query('SELECT DISTINCT last_error FROM jobs WHERE last_error IS NOT NULL')).rows,
        worker_logs: logs.filter((e) => e.level !== 'debug').slice(-10),
      }),
    });
    const { rows } = await pool.query<{ n: number; distinct_jobs: number }>(
      'SELECT count(*)::int AS n, count(DISTINCT job_id)::int AS distinct_jobs FROM sent_emails',
    );
    expect(rows[0]).toEqual({ n: 50, distinct_jobs: 50 });
  });

  it('commits the claim before the handler runs', async () => {
    const { job } = await enqueue(pool, { type: 'inspect' });
    const seen = deferred<{ status: string; lockedBy: string | null; idleInTx: number }>();
    const { worker } = startWorker({
      inspect: async ({ id }) => {
        // Look from a different session while the handler is running.
        const row = await getJob(pool, id);
        const { rows } = await pool.query<{ n: number }>(
          `SELECT count(*)::int AS n FROM pg_stat_activity
           WHERE application_name = $1 AND state LIKE 'idle in transaction%'`,
          [WORKER_APP_NAME],
        );
        seen.resolve({ status: row.status, lockedBy: row.locked_by, idleInTx: rows[0]!.n });
      },
    });
    const result = await seen.promise;
    expect(result).toEqual({ status: 'RUNNING', lockedBy: worker.id, idleInTx: 0 });
    await waitFor(async () => (await getJob(pool, job.id)).status === 'DONE');
  });

  it('never runs more jobs at once than its concurrency', async () => {
    await insertJobs(pool, 12, { type: 'tracked' });
    let running = 0;
    let maxRunning = 0;
    startWorker(
      {
        tracked: async () => {
          running++;
          maxRunning = Math.max(maxRunning, running);
          await new Promise((r) => setTimeout(r, 100));
          running--;
        },
      },
      { concurrency: 3 },
    );
    await waitFor(async () => (await countByStatus()).DONE === 12, { what: '12 jobs DONE' });
    expect(maxRunning).toBe(3);
  });

  it('a failing handler is retried, then the job becomes DEAD with the last error', async () => {
    const { job } = await enqueue(pool, { type: 'always_fails', maxAttempts: 3 });
    let calls = 0;
    startWorker({
      always_fails: async ({ attempt }) => {
        calls++;
        throw new Error(`failure on attempt ${attempt}`);
      },
    });
    const dead = await waitFor(async () => {
      const row = await getJob(pool, job.id);
      return row.status === 'DEAD' ? row : null;
    });
    expect(calls).toBe(3);
    expect(dead).toMatchObject({ attempts: 3, last_error: 'Error: failure on attempt 3' });
  });

  it('a job type with no handler fails the attempt', async () => {
    const { job } = await enqueue(pool, { type: 'unknown_type', maxAttempts: 1 });
    // "constructor" exists on every object's prototype; it must not count as a handler.
    const { job: proto } = await enqueue(pool, { type: 'constructor', maxAttempts: 1 });
    startWorker(demoHandlers);
    for (const [id, type] of [[job.id, 'unknown_type'], [proto.id, 'constructor']] as const) {
      const row = await waitFor(async () => {
        const r = await getJob(pool, id);
        return r.status === 'DEAD' ? r : null;
      });
      expect(row.last_error).toBe(`Error: no handler registered for job type "${type}"`);
    }
  });

  it('logs "lease lost" and changes nothing when its lease was taken over', async () => {
    const { job } = await enqueue(pool, { type: 'paused' });
    const started = deferred();
    const release = deferred();
    const { logs } = startWorker({
      paused: async () => {
        started.resolve();
        await release.promise;
      },
    });
    await started.promise;
    // Another worker re-claims the job (what happens after lease recovery).
    await pool.query(
      `UPDATE jobs SET locked_by = 'someone-else', lease_version = lease_version + 1 WHERE id = $1`,
      [job.id],
    );
    release.resolve();
    await waitFor(() => logs.some((l) => l.msg === 'lease lost'), { what: '"lease lost" log' });
    const lost = logs.find((l) => l.msg === 'lease lost')!;
    expect(lost.level).toBe('warn');
    expect(lost.fields).toMatchObject({ job_id: job.id, action: 'complete', lease_version: 1 });
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'RUNNING', locked_by: 'someone-else', lease_version: 2 });
  });

  it('stop() lets running jobs finish and claims nothing more', async () => {
    const ids = await insertJobs(pool, 5, { type: 'gate' });
    const gate = deferred();
    let startedCount = 0;
    const { worker } = startWorker({
      gate: async () => {
        startedCount++;
        await gate.promise;
      },
    }, { concurrency: 2 });
    await waitFor(() => startedCount === 2, { what: 'two jobs running' });
    const stopped = worker.stop();
    await new Promise((r) => setTimeout(r, 100));
    gate.resolve();
    await stopped;
    expect(worker.activeCount).toBe(0);
    expect(startedCount).toBe(2);
    const statuses = await Promise.all(ids.map(async (id) => (await getJob(pool, id)).status));
    expect(statuses.filter((s) => s === 'DONE')).toHaveLength(2);
    expect(statuses.filter((s) => s === 'READY')).toHaveLength(3);
  });
});
