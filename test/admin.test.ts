import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { cancelJob, getStats, listJobs, retryDeadJob } from '../src/queue/admin.ts';
import { claimJobs } from '../src/queue/claim.ts';
import { completeJob, failJob } from '../src/queue/complete.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { connectClient, createTestPool, resetDb } from './db.ts';
import { getJob, insertJobs, waitFor } from './helpers.ts';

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

const LEASE = { workerId: 'w-test', leaseMs: 30_000 };

/** Makes a DEAD job the normal way: claim it and fail its only attempt. */
async function makeDeadJob(priority = 0): Promise<string> {
  const { job } = await enqueue(pool, { type: 'noop', maxAttempts: 1, priority });
  const [claimed] = await claimJobs(pool, { ...LEASE, limit: 1 });
  expect(claimed!.id).toBe(job.id);
  expect(await failJob(pool, { id: job.id, leaseVersion: claimed!.lease_version }, 'boom', 0)).toBe('DEAD');
  return job.id;
}

/** True once `pid` is waiting for a row lock (pg_stat_activity). */
async function isWaitingOnLock(pid: number): Promise<boolean> {
  const { rows } = await pool.query<{ wait_event_type: string | null }>(
    'SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1',
    [pid],
  );
  return rows[0]?.wait_event_type === 'Lock';
}

describe('cancel vs claim: exactly one wins', () => {
  it('claim first: cancel waits for the row lock, then sees RUNNING and refuses', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    const claimer = await connectClient();
    const canceller = await connectClient();
    try {
      await claimer.query('BEGIN');
      const claimed = await claimJobs(claimer, { ...LEASE, limit: 1 }); // row locked, not yet committed
      expect(claimed.map((j) => j.id)).toEqual([job.id]);

      const cancelPid = (await canceller.query<{ pid: number }>('SELECT pg_backend_pid() AS pid')).rows[0]!.pid;
      const cancelling = cancelJob(canceller, job.id);
      // Prove the interleaving: the cancel is blocked on the claim's row lock.
      await waitFor(() => isWaitingOnLock(cancelPid), { what: 'cancel to block on the row lock' });

      await claimer.query('COMMIT');
      // After the lock is released, cancel re-checks status = 'READY' against
      // the committed row (READ COMMITTED re-evaluation) and matches nothing.
      expect(await cancelling).toEqual({ ok: false, reason: 'invalid_state', status: 'RUNNING' });
      expect((await getJob(pool, job.id)).status).toBe('RUNNING');
    } finally {
      await claimer.query('ROLLBACK').catch(() => undefined);
      await claimer.end();
      await canceller.end();
    }
  });

  it('cancel first: claim skips the locked row instead of waiting, and never gets it', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    const canceller = await connectClient();
    try {
      await canceller.query('BEGIN');
      const result = await cancelJob(canceller, job.id); // row locked, not yet committed
      expect(result.ok).toBe(true);

      // SKIP LOCKED: returns at once with nothing, rather than blocking.
      const started = performance.now();
      expect(await claimJobs(pool, { ...LEASE, limit: 1 })).toEqual([]);
      expect(performance.now() - started).toBeLessThan(1000);

      await canceller.query('COMMIT');
      expect(await claimJobs(pool, { ...LEASE, limit: 1 })).toEqual([]);
      const row = await getJob(pool, job.id);
      expect(row.status).toBe('CANCELLED');
      expect(row.attempts).toBe(0);
      expect(row.finished_at).not.toBeNull();
    } finally {
      await canceller.query('ROLLBACK').catch(() => undefined);
      await canceller.end();
    }
  });

  it('under contention (8 claimers vs cancelling all 600 jobs at once) every job has exactly one winner', async () => {
    const ids = await insertJobs(pool, 600);
    const claimerPools = Array.from({ length: 8 }, () => createTestPool(1));
    try {
      const claimedBy = new Map<string, number>();
      let claimsDone = 0;
      const claimers = claimerPools.map(async (p, i) => {
        // Keep claiming until a claim comes back empty: nothing READY is left.
        for (;;) {
          const jobs = await claimJobs(p, { workerId: `w${i}`, leaseMs: 30_000, limit: 5 });
          if (jobs.length === 0) return;
          for (const j of jobs) {
            expect(claimedBy.has(j.id)).toBe(false); // never claimed twice
            claimedBy.set(j.id, i);
          }
          claimsDone++;
        }
      });
      // Shuffled, so cancels hit rows in a different order than claims do.
      const shuffled = [...ids].sort(() => Math.random() - 0.5);
      const cancels = shuffled.map(async (id) => ({ id, result: await cancelJob(pool, id) }));
      const [cancelResults] = await Promise.all([Promise.all(cancels), Promise.all(claimers)]);

      const cancelled = new Set(cancelResults.filter((c) => c.result.ok).map((c) => c.id));
      for (const c of cancelResults) {
        if (c.result.ok) expect(claimedBy.has(c.id)).toBe(false);
        else expect(c.result).toEqual({ ok: false, reason: 'invalid_state', status: 'RUNNING' });
      }
      // Every job went one way or the other, never both, never neither.
      expect(cancelled.size + claimedBy.size).toBe(ids.length);

      const { rows } = await pool.query<{ id: string; status: string }>('SELECT id, status FROM jobs');
      for (const r of rows) expect(r.status).toBe(cancelled.has(r.id) ? 'CANCELLED' : 'RUNNING');
      // Both sides really competed (not one finishing before the other started).
      expect(cancelled.size).toBeGreaterThan(0);
      expect(claimedBy.size).toBeGreaterThan(0);
      expect(claimsDone).toBeGreaterThan(0);
    } finally {
      await Promise.all(claimerPools.map((p) => p.end()));
    }
  });
});

describe('cancelJob', () => {
  it('cancels READY jobs, including scheduled ones and ones waiting to retry', async () => {
    const { job: due } = await enqueue(pool, { type: 'noop' });
    const { job: later } = await enqueue(pool, { type: 'noop', delayMs: 3_600_000 });
    const { job: retrying } = await enqueue(pool, { type: 'noop', maxAttempts: 3, priority: 9 });
    const [c] = await claimJobs(pool, { ...LEASE, limit: 1 });
    expect(c!.id).toBe(retrying.id);
    expect(await failJob(pool, { id: c!.id, leaseVersion: c!.lease_version }, 'x', 60_000)).toBe('READY');

    for (const id of [due.id, later.id, retrying.id]) {
      const r = await cancelJob(pool, id);
      expect(r.ok && r.job.status).toBe('CANCELLED');
    }
    expect(await claimJobs(pool, { ...LEASE, limit: 10 })).toEqual([]);
  });

  it('refuses RUNNING, DONE, DEAD and CANCELLED jobs, and reports missing ones', async () => {
    const [running, done] = await insertJobs(pool, 2);
    const claimed = await claimJobs(pool, { ...LEASE, limit: 2 });
    const doneJob = claimed.find((j) => j.id === done)!;
    expect(await completeJob(pool, { id: done!, leaseVersion: doneJob.lease_version })).toBe(true);
    const dead = await makeDeadJob();
    const { job: cancelled } = await enqueue(pool, { type: 'noop' });
    expect((await cancelJob(pool, cancelled.id)).ok).toBe(true);

    expect(await cancelJob(pool, running!)).toEqual({ ok: false, reason: 'invalid_state', status: 'RUNNING' });
    expect(await cancelJob(pool, done!)).toEqual({ ok: false, reason: 'invalid_state', status: 'DONE' });
    expect(await cancelJob(pool, dead)).toEqual({ ok: false, reason: 'invalid_state', status: 'DEAD' });
    expect(await cancelJob(pool, cancelled.id)).toEqual({ ok: false, reason: 'invalid_state', status: 'CANCELLED' });
    expect(await cancelJob(pool, '999999')).toEqual({ ok: false, reason: 'not_found' });
  });
});

describe('retryDeadJob', () => {
  it('gives a DEAD job fresh attempts, due now, keeping its last error until it runs again', async () => {
    const id = await makeDeadJob(4);
    const before = await getJob(pool, id);
    const r = await retryDeadJob(pool, id);
    expect(r.ok).toBe(true);
    const job = await getJob(pool, id);
    const { rows } = await pool.query<{ now: Date }>('SELECT now() AS now');
    expect(job).toMatchObject({ status: 'READY', attempts: 0, finished_at: null, last_error: 'boom', locked_by: null });
    expect(job.lease_version).toBe(before.lease_version); // the next claim bumps it
    expect(Math.abs(job.run_at.getTime() - rows[0]!.now.getTime())).toBeLessThan(2000);
    expect(job.sort_at.getTime()).toBe(job.run_at.getTime() - 4 * 60_000); // priority still applies

    // It runs again normally, with its full max_attempts.
    const [claimed] = await claimJobs(pool, { ...LEASE, limit: 1 });
    expect(claimed).toMatchObject({ id, attempts: 1, lease_version: before.lease_version + 1 });
    expect(await completeJob(pool, { id, leaseVersion: claimed!.lease_version })).toBe(true);
    expect((await getJob(pool, id)).status).toBe('DONE');
  });

  it('refuses jobs that are not DEAD, and reports missing ones', async () => {
    const [ready] = await insertJobs(pool, 1);
    expect(await retryDeadJob(pool, ready!)).toEqual({ ok: false, reason: 'invalid_state', status: 'READY' });
    await claimJobs(pool, { ...LEASE, limit: 1 });
    expect(await retryDeadJob(pool, ready!)).toEqual({ ok: false, reason: 'invalid_state', status: 'RUNNING' });
    expect(await retryDeadJob(pool, '999999')).toEqual({ ok: false, reason: 'not_found' });
  });

  it('two retries of the same job at once: one succeeds, the other sees READY', async () => {
    const id = await makeDeadJob();
    const results = await Promise.all([retryDeadJob(pool, id), retryDeadJob(pool, id)]);
    expect(results.filter((r) => r.ok)).toHaveLength(1);
    expect(results.find((r) => !r.ok)).toEqual({ ok: false, reason: 'invalid_state', status: 'READY' });
  });
});

describe('listJobs', () => {
  it('pages newest first with no duplicates or gaps, even while new jobs arrive', async () => {
    const ids = await insertJobs(pool, 25);
    const seen: string[] = [];
    let cursor: string | undefined;
    let pages = 0;
    for (;;) {
      const page = await listJobs(pool, { limit: 10, cursor });
      seen.push(...page.jobs.map((j) => j.id));
      pages++;
      if (pages === 1) await insertJobs(pool, 5); // newer jobs must not shift later pages
      if (!page.nextCursor) break;
      cursor = page.nextCursor;
    }
    expect(pages).toBe(3);
    expect(seen).toEqual([...ids].sort((a, b) => Number(b) - Number(a)));
  });

  it('the last page has no next cursor, also when it is exactly full', async () => {
    await insertJobs(pool, 10);
    const page = await listJobs(pool, { limit: 10 });
    expect(page.jobs).toHaveLength(10);
    expect(page.nextCursor).toBeNull();
  });

  it('filters by status and type together', async () => {
    await insertJobs(pool, 3, { type: 'a' });
    await insertJobs(pool, 2, { type: 'b' });
    const claimed = await claimJobs(pool, { ...LEASE, limit: 5 });
    const runningA = claimed.filter((j) => j.type === 'a');
    await insertJobs(pool, 4, { type: 'a' });

    expect((await listJobs(pool, { limit: 50, type: 'a' })).jobs).toHaveLength(7);
    expect((await listJobs(pool, { limit: 50, status: 'READY' })).jobs).toHaveLength(4);
    const both = await listJobs(pool, { limit: 50, status: 'RUNNING', type: 'a' });
    expect(both.jobs.map((j) => j.id).sort()).toEqual(runningA.map((j) => j.id).sort());
    expect((await listJobs(pool, { limit: 50, status: 'DEAD' })).jobs).toEqual([]);
  });
});

describe('getStats', () => {
  it('counts every status, the due backlog, recent throughput and the oldest waiting job', async () => {
    // 3 due READY jobs; the oldest has waited 120 s.
    const due = await insertJobs(pool, 3, { priority: 2 });
    await pool.query(
      `UPDATE jobs SET run_at = now() - interval '120 seconds', sort_at = now() - interval '120 seconds' - make_interval(mins => priority)
       WHERE id = $1`,
      [due[1]],
    );
    await enqueue(pool, { type: 'later', delayMs: 3_600_000 });
    await enqueue(pool, { type: 'later', delayMs: 3_600_000 });
    // 1 RUNNING, 3 DONE (2 in the last 10 s, 1 forty seconds ago), 1 DEAD, 1 CANCELLED.
    await insertJobs(pool, 4, { type: 'x', priority: 9 });
    const claimed = await claimJobs(pool, { ...LEASE, limit: 4 });
    for (const j of claimed.slice(0, 3)) await completeJob(pool, { id: j.id, leaseVersion: j.lease_version });
    await pool.query(`UPDATE jobs SET finished_at = now() - interval '40 seconds' WHERE id = $1`, [claimed[0]!.id]);
    await makeDeadJob(9);
    const { job: c } = await enqueue(pool, { type: 'c' });
    await cancelJob(pool, c.id);

    const s = await getStats(pool);
    expect(s.counts).toEqual({ READY: 5, RUNNING: 1, DONE: 3, DEAD: 1, CANCELLED: 1 });
    expect(s.ready_due).toBe(3);
    expect(s.ready_scheduled).toBe(2);
    expect(s.throughput).toEqual({ done_last_10s: 2, done_last_60s: 3, jobs_per_sec_10s: 0.2, jobs_per_sec_60s: 0.05 });
    expect(s.oldest_waiting).toMatchObject({ id: due[1], type: 'noop', priority: 2 });
    expect(s.oldest_waiting!.waiting_seconds).toBeGreaterThanOrEqual(119);
    expect(s.oldest_waiting!.waiting_seconds).toBeLessThan(130);
    expect(s.as_of).toBeInstanceOf(Date);
  });

  it('has no oldest waiting job when nothing is due', async () => {
    await enqueue(pool, { type: 'later', delayMs: 60_000 });
    const s = await getStats(pool);
    expect(s.oldest_waiting).toBeNull();
    expect(s.counts.READY).toBe(1);
    expect(s.ready_due).toBe(0);
  });
});
