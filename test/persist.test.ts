import pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { isTransientDbError, Worker, type WorkerOptions } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, deferred, getJob, waitFor } from './helpers.ts';

let pool: pg.Pool;
const cleanups: (() => Promise<unknown>)[] = [];
const workers: Worker[] = [];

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
  await Promise.all(workers.splice(0).map((w) => w.stop()));
  for (const c of cleanups.splice(0).reverse()) await c();
});

/** A one-connection pool that gives up on a busy connection after 100 ms, so congestion is quick to cause. */
function tinyPool(name: string): pg.Pool {
  const p = createPool({ connectionString: TEST_DATABASE_URL, max: 1, applicationName: name, connectionTimeoutMs: 100 });
  cleanups.push(() => p.end());
  return p;
}

/** Takes the pool's only connection, so every other query queues and times out. */
async function hog(p: pg.Pool): Promise<() => void> {
  const client = await p.connect();
  let released = false;
  const release = () => {
    if (!released) client.release();
    released = true;
  };
  cleanups.push(async () => release());
  return release;
}

function startWorker(opts: Partial<WorkerOptions> & Pick<WorkerOptions, 'pool' | 'handlers'>) {
  const { logger, entries } = captureLogger();
  const worker = new Worker({ logger, pollIntervalMs: 20, ...opts });
  workers.push(worker);
  worker.start();
  return { worker, logs: entries };
}

describe('writing a result when the pool is congested', () => {
  it('keeps retrying while heartbeats hold the lease: every job completes, each run once', async () => {
    const jobPool = tinyPool('persist-test-jobs');
    const controlPool = tinyPool('persist-test-control');
    const gate = deferred();
    let started = 0;
    let calls = 0;
    const handlers: HandlerMap = {
      work: async () => {
        calls++;
        started++;
        await gate.promise;
      },
    };
    const ids: string[] = [];
    for (let i = 0; i < 3; i++) ids.push((await enqueue(pool, { type: 'work' })).job.id);
    const { logs } = startWorker({ pool: jobPool, controlPool, handlers, concurrency: 3 });
    await waitFor(() => started === 3, { what: 'all three handlers running' });

    // All slots are busy, so the claim loop is idle and the connection is free to take.
    const release = await hog(jobPool);
    gate.resolve(); // the handlers finish; their completions now queue for the hogged connection
    // Longer than the old retry budget (3 retries, ~1.8 s), well inside the 30 s lease.
    await new Promise((r) => setTimeout(r, 3_000));
    for (const id of ids) expect((await getJob(pool, id)).status).toBe('RUNNING');
    release();

    await waitFor(async () => (await Promise.all(ids.map((id) => getJob(pool, id)))).every((j) => j.status === 'DONE'), {
      timeoutMs: 5_000,
      what: 'all three jobs DONE after the congestion clears',
      diagnose: async () => logs.filter((e) => e.level !== 'debug').slice(-10),
    });
    for (const id of ids) expect(await getJob(pool, id)).toMatchObject({ attempts: 1, lease_version: 1 });
    expect(calls).toBe(3); // nobody ran them again
    expect(logs.filter((e) => e.level === 'error')).toEqual([]);
    // It really went past the old budget of 3 retries.
    const tries = logs.filter((e) => e.msg === 'complete failed; retrying').map((e) => e.fields.try as number);
    expect(Math.max(...tries)).toBeGreaterThan(3);
  });

  it('stops once the lease deadline passes (database unreachable for heartbeats too)', async () => {
    const jobPool = tinyPool('persist-test-jobs');
    const controlPool = tinyPool('persist-test-control');
    const gate = deferred();
    let started = false;
    const handlers: HandlerMap = {
      work: async () => {
        started = true;
        await gate.promise;
      },
    };
    const { job } = await enqueue(pool, { type: 'work' });
    const { logs } = startWorker({
      pool: jobPool,
      controlPool,
      handlers,
      concurrency: 1,
      leaseMs: 2_000,
      heartbeatIntervalMs: 500,
      leaseSafetyMarginMs: 200,
    });
    await waitFor(() => started, { what: 'handler running' });
    await hog(jobPool);
    await hog(controlPool); // heartbeats now fail as well
    gate.resolve();

    const gaveUp = await waitFor(() => logs.find((e) => e.msg === 'could not complete job; leaving it for lease recovery'), {
      timeoutMs: 8_000,
      what: 'the worker to give up after its lease deadline',
    });
    expect(gaveUp.fields.lease).toBe('expired');
    // It did not record a result it could no longer be sure was its to record.
    expect((await getJob(pool, job.id)).status).toBe('RUNNING');
  });

  it('does not retry a permanent error for as long as the lease lasts', async () => {
    // A trigger that makes completing a "poison" job fail with a CHECK violation (SQLSTATE 23514).
    await pool.query(`
      CREATE OR REPLACE FUNCTION test_poison_done() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'poison job cannot complete' USING ERRCODE = 'check_violation'; END $$;
      CREATE TRIGGER test_poison_done BEFORE UPDATE ON jobs
        FOR EACH ROW WHEN (NEW.status = 'DONE' AND NEW.type = 'poison') EXECUTE FUNCTION test_poison_done();`);
    cleanups.push(() => pool.query('DROP TRIGGER test_poison_done ON jobs; DROP FUNCTION test_poison_done();'));

    const workerPool = createPool({ connectionString: TEST_DATABASE_URL, max: 3, applicationName: 'persist-test' });
    cleanups.push(() => workerPool.end());
    await enqueue(pool, { type: 'poison' });
    const started = performance.now();
    const { logs } = startWorker({ pool: workerPool, handlers: { poison: async () => {} } });

    const gaveUp = await waitFor(() => logs.find((e) => e.msg === 'could not complete job; leaving it for lease recovery'), {
      timeoutMs: 5_000,
      what: 'the worker to give up on a permanent error',
    });
    expect(gaveUp.fields).toMatchObject({ tries: 4, lease: 'held' }); // lease fine, error not transient
    expect(performance.now() - started).toBeLessThan(5_000); // not the 30 s lease
  });
});

describe('isTransientDbError', () => {
  const dbError = (code: string) => Object.assign(new pg.DatabaseError('x', 0, 'error'), { code });

  it('treats errors reaching the database as transient', () => {
    expect(isTransientDbError(new Error('timeout exceeded when trying to connect'))).toBe(true);
    expect(isTransientDbError(Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }))).toBe(true);
    expect(isTransientDbError(Object.assign(new Error('x'), { code: 'EPIPE' }))).toBe(true);
    expect(isTransientDbError(new Error('Connection terminated unexpectedly'))).toBe(true);
  });

  it('treats connection, rollback, resource and operator SQLSTATEs as transient', () => {
    for (const code of ['08006', '40001', '40P01', '53300', '57P01', '58030']) expect(isTransientDbError(dbError(code)), code).toBe(true);
  });

  it('treats data, constraint and syntax errors as permanent', () => {
    for (const code of ['22P02', '23505', '23514', '42601', '42P01', 'XX000']) expect(isTransientDbError(dbError(code)), code).toBe(false);
  });
});
