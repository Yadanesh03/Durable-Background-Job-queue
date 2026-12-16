import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, getJob, waitFor } from './helpers.ts';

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

/*
 * Before the fix, each of these left its job RUNNING: describeError threw
 * (or produced text PostgreSQL rejects, so every failJob retry failed), the
 * failure was never written, and the job sat there until its lease expired.
 * Recovery then replaced the real error with "lease expired". The lease here
 * is the default 30 s, and each job must be DEAD within a few seconds with
 * its own error: that can only happen through the normal fail path.
 */
describe('a handler that throws something awkward', () => {
  const cases: { type: string; throwIt: () => never; expected: string | RegExp }[] = [
    {
      type: 'nul_in_message',
      throwIt: () => {
        throw new Error('db said: bad\u0000byte');
      },
      expected: 'Error: db said: bad\\u0000byte',
    },
    {
      type: 'lone_surrogate',
      throwIt: () => {
        throw new Error('cut \ud83d emoji');
      },
      expected: 'Error: cut � emoji',
    },
    {
      type: 'null_prototype',
      throwIt: () => {
        throw Object.create(null);
      },
      expected: 'Error: non-Error thrown: {}',
    },
    {
      type: 'revoked_proxy',
      throwIt: () => {
        const { proxy, revoke } = Proxy.revocable({}, {});
        revoke();
        throw proxy;
      },
      expected: /^Error: /,
    },
  ];

  it.each(cases)('$type: the failure is recorded at once and the job goes DEAD', async ({ type, throwIt, expected }) => {
    const handlers: HandlerMap = { [type]: async () => throwIt() };
    const { logger, entries } = captureLogger();
    const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, leaseMs: 30_000 });
    workers.push(worker);
    const { job } = await enqueue(pool, { type, maxAttempts: 1 });
    worker.start();

    const started = performance.now();
    await waitFor(async () => (await getJob(pool, job.id)).status === 'DEAD', {
      timeoutMs: 5_000,
      what: `${type} job DEAD through the fail path`,
      diagnose: async () => ({ job: await getJob(pool, job.id), logs: entries.filter((e) => e.level !== 'debug') }),
    });
    expect(performance.now() - started).toBeLessThan(5_000); // far below the 30 s lease

    const row = await getJob(pool, job.id);
    if (typeof expected === 'string') expect(row.last_error).toBe(expected);
    else expect(row.last_error).toMatch(expected);
    expect(row.last_error).not.toMatch(/lease expired/);
    expect(row.locked_by).toBeNull();
    // Nothing went wrong on the way: no crash, no failed or retried write.
    const problems = entries.filter((e) => e.level === 'error' || /failed; retrying|crashed|could not/.test(e.msg));
    expect(problems).toEqual([]);
    expect(entries.some((e) => e.msg === 'job dead')).toBe(true);
  });

  it('with attempts left, the job is retried normally', async () => {
    let calls = 0;
    const handlers: HandlerMap = {
      flaky_nul: async () => {
        calls++;
        if (calls === 1) throw new Error('first try \u0000');
      },
    };
    const { logger } = captureLogger();
    const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, backoff: { baseMs: 50, maxMs: 50 } });
    workers.push(worker);
    const { job } = await enqueue(pool, { type: 'flaky_nul', maxAttempts: 3 });
    worker.start();
    await waitFor(async () => (await getJob(pool, job.id)).status === 'DONE', { timeoutMs: 5_000, what: 'job DONE on the 2nd attempt' });
    const row = await getJob(pool, job.id);
    expect(row.attempts).toBe(2);
    expect(row.last_error).toBe('Error: first try \\u0000');
  });
});
