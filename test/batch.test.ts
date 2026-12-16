import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, deferred, insertJobs, waitFor } from './helpers.ts';

let pool: pg.Pool;
let workerPool: pg.Pool;
const workers: Worker[] = [];
const gates = new Map<string, () => void>();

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
  for (const open of gates.values()) open();
  gates.clear();
  await Promise.all(workers.splice(0).map((w) => w.shutdown(2_000)));
});

function startWorker(handlers: HandlerMap, opts: Partial<WorkerOptions> = {}) {
  const { logger, entries } = captureLogger();
  const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, ...opts });
  workers.push(worker);
  worker.start();
  const claims = () =>
    entries.filter((e) => e.msg === 'claimed jobs').map((e) => e.fields as { count: number; requested: number });
  return { worker, claims };
}

/** Handlers that each wait until the test opens their gate. */
function gatedHandlers(): { handlers: HandlerMap; running: Set<string> } {
  const running = new Set<string>();
  const handlers: HandlerMap = {
    gated: async ({ id }) => {
      running.add(id);
      const gate = deferred();
      gates.set(id, gate.resolve);
      await gate.promise;
      running.delete(id);
    },
  };
  return { handlers, running };
}

async function runningIds(workerId: string): Promise<Set<string>> {
  const { rows } = await pool.query<{ id: string }>(
    `SELECT id FROM jobs WHERE status = 'RUNNING' AND locked_by = $1`,
    [workerId],
  );
  return new Set(rows.map((r) => r.id));
}

describe('batch claiming', () => {
  it('claims up to batchSize jobs in a single query', async () => {
    await insertJobs(pool, 50, { type: 'gated' });
    const { handlers, running } = gatedHandlers();
    const { claims } = startWorker(handlers, { concurrency: 50, batchSize: 50 });
    await waitFor(() => running.size === 50, { what: '50 handlers running' });
    expect(claims()[0]).toMatchObject({ count: 50, requested: 50 });
    expect(claims()).toHaveLength(1);
  });

  it('a smaller batch size needs more claim queries for the same work', async () => {
    await insertJobs(pool, 10, { type: 'gated' });
    const { handlers, running } = gatedHandlers();
    const { claims } = startWorker(handlers, { concurrency: 10, batchSize: 1 });
    await waitFor(() => running.size === 10, { what: '10 handlers running' });
    expect(claims().map((c) => c.count)).toEqual(Array(10).fill(1));
  });

  it('never claims more jobs than it has free slots, and every claimed job starts immediately', async () => {
    await insertJobs(pool, 20, { type: 'gated' });
    const { handlers, running } = gatedHandlers();
    const { worker, claims } = startWorker(handlers, { concurrency: 3, batchSize: 10 });

    await waitFor(() => running.size === 3, { what: '3 handlers running' });
    // Give the claim loop time to try (and correctly refrain from) claiming more.
    await new Promise((r) => setTimeout(r, 300));
    expect(await runningIds(worker.id)).toEqual(running);
    expect(claims().every((c) => c.requested <= 3)).toBe(true);

    // Free exactly one slot: exactly one more job may be claimed.
    const before = claims().length;
    gates.get([...running][0]!)!();
    await waitFor(async () => (await runningIds(worker.id)).size === 3 && running.size === 3, { what: 'slot refilled' });
    await new Promise((r) => setTimeout(r, 300));
    const after = claims().slice(before);
    expect(after).toHaveLength(1);
    expect(after[0]).toMatchObject({ count: 1, requested: 1 });

    // Throughout: the jobs the database says this worker holds are exactly
    // the jobs whose handlers are running. No claimed job sits waiting.
    for (let round = 0; round < 5; round++) {
      expect(await runningIds(worker.id)).toEqual(running);
      for (const id of [...running].slice(0, 2)) gates.get(id)!();
      await waitFor(async () => running.size === 3 || (await runningIds(worker.id)).size < 3, { what: 'refill' });
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(Math.max(...claims().map((c) => c.count))).toBeLessThanOrEqual(3);
  });

  it('rejects a batch size below 1', () => {
    expect(() => new Worker({ pool: workerPool, handlers: {}, batchSize: 0 })).toThrow(RangeError);
  });
});
