import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { CLAIM_SQL, claimJobs } from '../src/queue/claim.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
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
  await Promise.all(workers.splice(0).map((w) => w.shutdown(2_000)));
});

function startWorker(handlers: HandlerMap, opts: Partial<WorkerOptions> = {}) {
  const { logger, entries } = captureLogger();
  const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, ...opts });
  workers.push(worker);
  worker.start();
  return { worker, logs: entries };
}

/**
 * A job that has been waiting `waitedMs` already. Inserted directly: since
 * Phase 1, enqueue() treats a run_at in the past as now.
 */
async function insertWaiting(priority: number, waitedMs: number, type = 'x'): Promise<string> {
  const { rows } = await pool.query<{ id: string }>(
    `INSERT INTO jobs (type, priority, run_at, sort_at)
     SELECT $1, $2::int, t, t - make_interval(mins => $2::int)
     FROM (SELECT now() - $3::double precision * interval '1 millisecond' AS t) AS s
     RETURNING id`,
    [type, priority, waitedMs],
  );
  return rows[0]!.id;
}

/**
 * Claims up to `max` jobs ONE PER QUERY and returns their ids in claim
 * order. One at a time on purpose: claimJobs() re-sorts a batch in
 * JavaScript, so claiming everything in one batch would test that sort,
 * not the ORDER BY in the claim query.
 */
async function claimIds(max: number): Promise<string[]> {
  const ids: string[] = [];
  while (ids.length < max) {
    const [job] = await claimJobs(pool, { workerId: 'w', limit: 1, leaseMs: 30_000 });
    if (!job) break;
    ids.push(job.id);
  }
  return ids;
}

describe('priority ordering (claim)', () => {
  it('higher priority runs first', async () => {
    // Enqueued lowest first, so id order is the opposite of priority order.
    const { job: p0 } = await enqueue(pool, { type: 'x', priority: 0 });
    const { job: p5 } = await enqueue(pool, { type: 'x', priority: 5 });
    const { job: p9 } = await enqueue(pool, { type: 'x', priority: 9 });
    expect(await claimIds(3)).toEqual([p9.id, p5.id, p0.id]);
  });

  it('each priority point is worth exactly 60 s of waiting', async () => {
    const waited61 = await insertWaiting(0, 61_000);
    const fresh1 = await insertWaiting(1, 0);
    const waited59 = await insertWaiting(0, 59_000);
    // sort_at: now-61s, now-60s, now-59s.
    expect(await claimIds(3)).toEqual([waited61, fresh1, waited59]);
  });

  it('an old low-priority job beats new priority 9 jobs once it has waited over 9 minutes', async () => {
    const old = await insertWaiting(0, 9 * 60_000 + 1_000);
    const urgent: string[] = [];
    for (let i = 0; i < 5; i++) urgent.push((await enqueue(pool, { type: 'x', priority: 9 })).job.id);
    expect(await claimIds(6)).toEqual([old, ...urgent]);
  });

  it('a high-priority job scheduled for later does not hold back due jobs', async () => {
    // sort_at = now + 60 s - 9 min: early in the index, but run_at is in the future.
    const { job: later } = await enqueue(pool, { type: 'x', priority: 9, delayMs: 60_000 });
    const { job: due } = await enqueue(pool, { type: 'x', priority: 0 });
    expect(await claimIds(10)).toEqual([due.id]);
    expect((await getJob(pool, later.id)).status).toBe('READY');
  });

  it('the claim reads jobs_ready_sort_idx, not the whole table', async () => {
    // A realistic shape: many finished jobs, a few waiting ones.
    await pool.query(
      `INSERT INTO jobs (type, status, run_at, sort_at, attempts, finished_at)
       SELECT 'old', 'DONE', now(), now(), 1, now() FROM generate_series(1, 20000)`,
    );
    for (let p = 0; p < 10; p++) await insertWaiting(p, 1_000);
    await pool.query('ANALYZE jobs');
    // The real claim statement. Plain EXPLAIN plans the UPDATE without running it.
    const { rows } = await pool.query<{ 'QUERY PLAN': unknown }>(`EXPLAIN (FORMAT JSON) ${CLAIM_SQL}`, ['w', 10, 30_000]);
    const plan = JSON.stringify(rows[0]!['QUERY PLAN']);
    expect(plan).toContain('"Index Name":"jobs_ready_sort_idx"');
    expect(plan).not.toContain('"Node Type":"Seq Scan"');
    // And nothing was claimed by planning it.
    const { rows: running } = await pool.query(`SELECT 1 FROM jobs WHERE status = 'RUNNING'`);
    expect(running).toHaveLength(0);
  });
});

describe('priority ordering (worker)', () => {
  it('a single worker runs a mixed backlog in priority order', async () => {
    const ids: Record<string, number> = {};
    for (const p of [0, 3, 9, 1, 9, 5]) {
      const { job } = await enqueue(pool, { type: 'record', priority: p });
      ids[job.id] = p;
    }
    const order: number[] = [];
    startWorker({ record: async ({ id }) => void order.push(ids[id]!) }, { concurrency: 1, batchSize: 1 });
    await waitFor(() => order.length === 6);
    expect(order).toEqual([9, 9, 5, 3, 1, 0]);
  });

  it('an old low-priority job is not starved by a steady stream of priority 9 jobs', async () => {
    // Feed priority 9 jobs faster than the worker will run them (one every
    // ~10 ms vs ~30 ms per job), so a backlog of urgent work exists for the
    // whole test. The backlog is built BEFORE the worker starts: an idle
    // worker would otherwise take the old job simply because it was the only
    // one there, which proves nothing about priorities.
    let feeding = true;
    let fed = 0;
    const feeder = (async () => {
      while (feeding) {
        await enqueue(pool, { type: 'record', priority: 9 });
        fed++;
        await new Promise((r) => setTimeout(r, 10));
      }
    })();
    await waitFor(() => fed >= 15, { what: 'urgent backlog' });

    // Waiting 9 min - 0.5 s: it goes after the urgent jobs already queued and
    // those enqueued in the next 0.5 s (sort_at = enqueue time - 9 min), but
    // ahead of every urgent job enqueued later.
    const old = await insertWaiting(0, 9 * 60_000 - 500, 'record');
    const oldSortAt = (await getJob(pool, old)).sort_at.getTime();

    // Before the worker starts, wait until at least 20 urgent jobs sort AFTER
    // the old one. Claims follow sort_at, so the worker cannot run any of
    // them before the old job: they are guaranteed to still be waiting when
    // it runs, however fast or slow the feeder and the worker are.
    const OVERTAKEN = 20;
    await waitFor(
      async () => {
        const { rows } = await pool.query<{ n: number }>(
          `SELECT count(*)::int AS n FROM jobs WHERE priority = 9 AND sort_at > (SELECT sort_at FROM jobs WHERE id = $1)`,
          [old],
        );
        return rows[0]!.n >= OVERTAKEN;
      },
      { what: `${OVERTAKEN} urgent jobs queued behind the old one` },
    );

    const ran: { id: string; sortAt: number }[] = [];
    let urgentWaitingWhenOldRan = -1;
    startWorker(
      {
        record: async ({ id }) => {
          const row = await getJob(pool, id);
          ran.push({ id, sortAt: row.sort_at.getTime() });
          if (id === old) {
            const { rows } = await pool.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM jobs WHERE status = 'READY' AND priority = 9`,
            );
            urgentWaitingWhenOldRan = rows[0]!.n;
          }
          await new Promise((r) => setTimeout(r, 30));
        },
      },
      { concurrency: 1, batchSize: 1 },
    );

    try {
      await waitFor(() => ran.some((r) => r.id === old), { timeoutMs: 20_000, what: 'old job to run' });
    } finally {
      feeding = false;
      await feeder;
    }
    const oldIndex = ran.findIndex((r) => r.id === old);
    // It ran while urgent jobs were still queued (the feeder never stopped):
    // it overtook them instead of waiting for the stream to dry up.
    expect(urgentWaitingWhenOldRan).toBeGreaterThanOrEqual(OVERTAKEN);
    // Everything that ran before it had an earlier sort_at (strict queue order).
    for (const r of ran.slice(0, oldIndex)) expect(r.sortAt).toBeLessThanOrEqual(oldSortAt);
    // And some urgent jobs did go first: priority still mattered.
    expect(oldIndex).toBeGreaterThan(0);
  });
});
