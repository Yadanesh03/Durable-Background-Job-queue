import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { claimJobs } from '../src/queue/claim.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { Job } from '../src/queue/types.ts';
import { connectClient, createTestPool, resetDb } from './db.ts';
import { getJob, insertJobs } from './helpers.ts';

let pool: pg.Pool;
beforeAll(() => {
  pool = createTestPool();
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});

const claim = (db: pg.Pool | pg.Client, limit = 1, workerId = 'w1') =>
  claimJobs(db, { workerId, limit, leaseMs: 30_000 });

describe('claimJobs', () => {
  it('marks a due job RUNNING with a 30 s lease, one more attempt and a new lease_version', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    const [claimed] = await claim(pool, 1, 'worker-a');
    expect(claimed).toMatchObject({
      id: job.id,
      status: 'RUNNING',
      locked_by: 'worker-a',
      attempts: 1,
      lease_version: 1,
    });
    // Both timestamps come from the same now(): the lease is exactly 30 s.
    expect(claimed!.lease_expires_at!.getTime() - claimed!.started_at!.getTime()).toBe(30_000);
  });

  it('commits immediately: other sessions see the job as RUNNING', async () => {
    await enqueue(pool, { type: 'noop' });
    const [claimed] = await claim(pool);
    const other = await connectClient();
    try {
      const seen = await getJob(other, claimed!.id);
      expect(seen.status).toBe('RUNNING');
    } finally {
      await other.end();
    }
  });

  it('only claims READY jobs whose run_at has passed', async () => {
    await enqueue(pool, { type: 'future', delayMs: 60_000 });
    const { job: done } = await enqueue(pool, { type: 'done' });
    const { job: cancelled } = await enqueue(pool, { type: 'cancelled' });
    await pool.query(`UPDATE jobs SET status = 'DONE' WHERE id = $1`, [done.id]);
    await pool.query(`UPDATE jobs SET status = 'CANCELLED' WHERE id = $1`, [cancelled.id]);
    expect(await claim(pool, 10)).toEqual([]);

    const { job: due } = await enqueue(pool, { type: 'due' });
    const claimed = await claim(pool, 10);
    expect(claimed.map((j) => j.id)).toEqual([due.id]);
    expect(await claim(pool, 10)).toEqual([]); // now RUNNING
  });

  it('claims at most `limit` jobs, oldest sort_at first, then lowest id', async () => {
    const ids: string[] = [];
    // Jobs that have been waiting 1-5 minutes. Inserted directly: enqueue()
    // never stores a run_at in the past. Out of order, so that id order and
    // sort_at order disagree.
    for (const minutesAgo of [1, 5, 3, 5, 2]) {
      const { rows } = await pool.query<{ id: string }>(
        `INSERT INTO jobs (type, run_at, sort_at)
         VALUES ('noop', now() - make_interval(mins => $1), now() - make_interval(mins => $1))
         RETURNING id`,
        [minutesAgo],
      );
      ids.push(rows[0]!.id);
    }
    const first = await claim(pool, 3);
    // 5 min ago (id 2), 5 min ago (id 4), 3 min ago (id 3).
    expect(first.map((j) => j.id)).toEqual([ids[1], ids[3], ids[2]]);
    const rest = await claim(pool, 3);
    expect(rest.map((j) => j.id)).toEqual([ids[4], ids[0]]);
  });

  it('a second claim of the same job gets a higher lease_version', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    await claim(pool);
    // Put it back the way lease recovery does.
    await pool.query(`UPDATE jobs SET status = 'READY', locked_by = NULL, lease_expires_at = NULL WHERE id = $1`, [job.id]);
    const [again] = await claim(pool, 1, 'w2');
    expect(again).toMatchObject({ lease_version: 2, attempts: 2, locked_by: 'w2' });
  });
});

describe('concurrent claiming', () => {
  it('20 workers claiming at once never get the same job', async () => {
    const TOTAL = 2000;
    await insertJobs(pool, TOTAL);
    // 20 separate sessions, so the claims really run in parallel in PostgreSQL.
    const clients = await Promise.all(Array.from({ length: 20 }, () => connectClient()));
    try {
      const perWorker = await Promise.all(
        clients.map(async (client, w) => {
          const mine: Job[] = [];
          for (;;) {
            // Mixed batch sizes make the workers overlap in varied ways.
            const got = await claim(client, 1 + ((w + mine.length) % 7), `worker-${w}`);
            if (got.length === 0) return mine;
            mine.push(...got);
          }
        }),
      );
      const all = perWorker.flat();
      expect(all).toHaveLength(TOTAL);
      expect(new Set(all.map((j) => j.id)).size).toBe(TOTAL);
      // Every worker took part, so this really was concurrent.
      expect(perWorker.filter((jobs) => jobs.length > 0).length).toBeGreaterThan(10);

      // The database agrees: each job was claimed exactly once, by the
      // worker that received it.
      const { rows } = await pool.query<{ claimed_once: number; bad: number }>(
        `SELECT count(*) FILTER (WHERE attempts = 1 AND lease_version = 1 AND status = 'RUNNING')::int AS claimed_once,
                count(*) FILTER (WHERE NOT (attempts = 1 AND lease_version = 1))::int AS bad
         FROM jobs`,
      );
      expect(rows[0]).toEqual({ claimed_once: TOTAL, bad: 0 });
      const owner = new Map(all.map((j) => [j.id, j.locked_by]));
      const { rows: locks } = await pool.query<{ id: string; locked_by: string }>('SELECT id, locked_by FROM jobs');
      for (const r of locks) expect(r.locked_by).toBe(owner.get(r.id));
    } finally {
      await Promise.all(clients.map((c) => c.end()));
    }
  });
});
