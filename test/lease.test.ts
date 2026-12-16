import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { claimJobs } from '../src/queue/claim.ts';
import { completeJob, failJob, releaseJob } from '../src/queue/complete.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { extendLeases, leaseKey, recoverExpiredLeases, type RecoveredJob } from '../src/queue/lease.ts';
import type { Job } from '../src/queue/types.ts';
import { connectClient, createTestPool, resetDb } from './db.ts';
import { getJob, insertJobs } from './helpers.ts';

let pool: pg.Pool;
beforeAll(() => {
  pool = createTestPool(20);
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});

const claim = async (workerId: string, limit = 1): Promise<Job[]> =>
  claimJobs(pool, { workerId, limit, leaseMs: 30_000 });

/** Makes leases look expired, as if their worker stopped heartbeating long ago. */
async function expireLeases(ids?: string[]): Promise<void> {
  await pool.query(
    `UPDATE jobs SET lease_expires_at = now() - interval '1 second'
     WHERE status = 'RUNNING' AND ($1::bigint[] IS NULL OR id = ANY($1::bigint[]))`,
    [ids ?? null],
  );
}

const ref = (j: Job) => ({ id: j.id, leaseVersion: j.lease_version });

describe('extendLeases (heartbeat)', () => {
  it('extends a held lease to now() + lease on the database clock', async () => {
    await enqueue(pool, { type: 'x' });
    const [job] = await claim('w');
    const renewed = await extendLeases(pool, [ref(job!)], 60_000);
    expect([...renewed]).toEqual([leaseKey(job!.id, job!.lease_version)]);
    const { rows } = await pool.query<{ remaining: number }>(
      `SELECT extract(epoch FROM lease_expires_at - now())::float8 AS remaining FROM jobs WHERE id = $1`,
      [job!.id],
    );
    expect(rows[0]!.remaining).toBeGreaterThan(59);
    expect(rows[0]!.remaining).toBeLessThanOrEqual(60);
  });

  it('renews only claims that match id, RUNNING, lease_version and an unexpired lease', async () => {
    await insertJobs(pool, 4);
    const [ok, wrongVersion, notRunning, expired] = await claim('w', 4);
    await pool.query(`UPDATE jobs SET status = 'DONE', locked_by = NULL, lease_expires_at = NULL WHERE id = $1`, [notRunning!.id]);
    await expireLeases([expired!.id]);
    const before = await getJob(pool, expired!.id);

    const renewed = await extendLeases(
      pool,
      [ref(ok!), { id: wrongVersion!.id, leaseVersion: 99 }, ref(notRunning!), ref(expired!)],
      30_000,
    );
    expect([...renewed]).toEqual([leaseKey(ok!.id, ok!.lease_version)]);
    // An expired lease is not revived, even though recovery has not run yet.
    expect(await getJob(pool, expired!.id)).toEqual(before);
  });
});

describe('recoverExpiredLeases', () => {
  it('returns expired jobs to READY, keeping their place in the queue', async () => {
    await enqueue(pool, { type: 'x' });
    const [job] = await claim('crashed-worker');
    await expireLeases();
    const recovered = await recoverExpiredLeases(pool);
    expect(recovered).toEqual<RecoveredJob[]>([
      { id: job!.id, status: 'READY', previousOwner: 'crashed-worker', leaseVersion: 1 },
    ]);
    const row = await getJob(pool, job!.id);
    expect(row).toMatchObject({ status: 'READY', attempts: 1, lease_version: 1, locked_by: null, lease_expires_at: null, finished_at: null });
    expect(row.last_error).toMatch(/^lease expired: worker crashed-worker stopped renewing it/);
    expect(row.run_at).toEqual(job!.run_at);
    expect(row.sort_at).toEqual(job!.sort_at);
  });

  it('marks the job DEAD if the expired claim was its last attempt', async () => {
    await enqueue(pool, { type: 'x', maxAttempts: 1 });
    const [job] = await claim('crashed-worker');
    await expireLeases();
    expect((await recoverExpiredLeases(pool))[0]!.status).toBe('DEAD');
    const row = await getJob(pool, job!.id);
    expect(row).toMatchObject({ status: 'DEAD', attempts: 1 });
    expect(row.finished_at).toBeInstanceOf(Date);
  });

  it('leaves unexpired leases alone', async () => {
    await insertJobs(pool, 3);
    await claim('w', 3);
    expect(await recoverExpiredLeases(pool)).toEqual([]);
  });

  it('skips a row another transaction holds instead of waiting for it', async () => {
    await insertJobs(pool, 2);
    const [busy, free] = await claim('w', 2);
    await expireLeases();
    const other = await connectClient();
    try {
      await other.query('BEGIN');
      // Stand-in for a worker's completion holding the row lock right now.
      await other.query('SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE', [busy!.id]);
      const t0 = performance.now();
      const recovered = await recoverExpiredLeases(pool);
      expect(performance.now() - t0).toBeLessThan(1_000);
      expect(recovered.map((r) => r.id)).toEqual([free!.id]);
    } finally {
      await other.query('ROLLBACK');
      await other.end();
    }
    expect((await recoverExpiredLeases(pool)).map((r) => r.id)).toEqual([busy!.id]);
  });

  it.each([2, 8])('%i recovery loops running at once recover each expired job exactly once', async (loops) => {
    const TOTAL = 2_000;
    await insertJobs(pool, TOTAL);
    expect(await claim('crashed-worker', TOTAL)).toHaveLength(TOTAL);
    await expireLeases();

    // Separate sessions, small batches: the loops interleave many times.
    const clients = await Promise.all(Array.from({ length: loops }, () => connectClient()));
    try {
      const perLoop = await Promise.all(
        clients.map(async (client) => {
          const mine: string[] = [];
          for (;;) {
            const batch = await recoverExpiredLeases(client, 25);
            mine.push(...batch.map((r) => r.id));
            if (batch.length === 0) return mine;
          }
        }),
      );
      const all = perLoop.flat();
      expect(all).toHaveLength(TOTAL);
      expect(new Set(all).size).toBe(TOTAL);
      // Every loop recovered something, so they really did run concurrently.
      for (const mine of perLoop) expect(mine.length).toBeGreaterThan(0);
    } finally {
      await Promise.all(clients.map((c) => c.end()));
    }
    const { rows } = await pool.query<{ status: string; attempts: number; lease_version: number; n: number }>(
      `SELECT status, attempts, lease_version, count(*)::int AS n FROM jobs GROUP BY 1, 2, 3`,
    );
    expect(rows).toEqual([{ status: 'READY', attempts: 1, lease_version: 1, n: TOTAL }]);
  });
});

describe('a worker whose job was reclaimed', () => {
  it('cannot heartbeat, complete, fail or release it', async () => {
    await enqueue(pool, { type: 'x' });
    const [a] = await claim('worker-a');
    await expireLeases();
    await recoverExpiredLeases(pool);
    const [b] = await claim('worker-b');
    expect(b).toMatchObject({ id: a!.id, lease_version: a!.lease_version + 1, locked_by: 'worker-b' });

    expect(await extendLeases(pool, [ref(a!)], 30_000)).toEqual(new Set());
    expect(await completeJob(pool, ref(a!))).toBe(false);
    expect(await failJob(pool, ref(a!), 'Error: stale', 0)).toBeNull();
    expect(await releaseJob(pool, ref(a!))).toBe(false);

    // B's claim is exactly as B left it, lease expiry included.
    expect(await getJob(pool, a!.id)).toEqual(b);
    expect(await extendLeases(pool, [ref(b!)], 30_000)).toEqual(new Set([leaseKey(b!.id, b!.lease_version)]));
  });
});

describe('releaseJob', () => {
  it('returns the job to READY and refunds the attempt', async () => {
    await enqueue(pool, { type: 'x', maxAttempts: 1 });
    const [job] = await claim('w');
    expect(await releaseJob(pool, ref(job!))).toBe(true);
    // attempts 0 again, so even a max_attempts = 1 job is still claimable.
    expect(await getJob(pool, job!.id)).toMatchObject({ status: 'READY', attempts: 0, lease_version: 1, locked_by: null });
    expect(await claim('w2')).toHaveLength(1);
  });
});
