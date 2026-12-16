import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { claimJobs } from '../src/queue/claim.ts';
import { completeJob, describeError, failJob, MAX_ERROR_LENGTH } from '../src/queue/complete.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import type { Job } from '../src/queue/types.ts';
import { createTestPool, resetDb } from './db.ts';
import { getJob } from './helpers.ts';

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

async function enqueueAndClaim(maxAttempts = 5, workerId = 'w1'): Promise<Job> {
  await enqueue(pool, { type: 'noop', maxAttempts });
  const [job] = await claimJobs(pool, { workerId, limit: 1, leaseMs: 30_000 });
  return job!;
}

/** What lease recovery will do to an expired job: hand it back to the queue. */
async function simulateLeaseRecovery(id: string): Promise<void> {
  await pool.query(
    `UPDATE jobs SET status = 'READY', locked_by = NULL, lease_expires_at = NULL WHERE id = $1 AND status = 'RUNNING'`,
    [id],
  );
}

describe('completeJob', () => {
  it('marks the job DONE and clears the lease', async () => {
    const job = await enqueueAndClaim();
    expect(await completeJob(pool, { id: job.id, leaseVersion: job.lease_version })).toBe(true);
    const row = await getJob(pool, job.id);
    expect(row).toMatchObject({ status: 'DONE', locked_by: null, lease_expires_at: null, attempts: 1 });
    expect(row.finished_at).toBeInstanceOf(Date);
  });

  it('changes nothing when lease_version does not match', async () => {
    const job = await enqueueAndClaim();
    expect(await completeJob(pool, { id: job.id, leaseVersion: job.lease_version + 1 })).toBe(false);
    expect(await getJob(pool, job.id)).toEqual(job);
  });

  it('changes nothing when the job is no longer RUNNING', async () => {
    const job = await enqueueAndClaim();
    await simulateLeaseRecovery(job.id);
    expect(await completeJob(pool, { id: job.id, leaseVersion: job.lease_version })).toBe(false);
    expect((await getJob(pool, job.id)).status).toBe('READY');
  });

  it('an old worker cannot complete or fail a job after losing its lease', async () => {
    const a = await enqueueAndClaim(5, 'worker-a');
    await simulateLeaseRecovery(a.id);
    const [b] = await claimJobs(pool, { workerId: 'worker-b', limit: 1, leaseMs: 30_000 });
    expect(b!.id).toBe(a.id);
    expect(b!.lease_version).toBe(a.lease_version + 1);

    // The job is RUNNING again, so only lease_version tells A's claim apart.
    expect(await completeJob(pool, { id: a.id, leaseVersion: a.lease_version })).toBe(false);
    expect(await failJob(pool, { id: a.id, leaseVersion: a.lease_version }, 'stale', 0)).toBeNull();
    expect(await getJob(pool, a.id)).toEqual(b);

    expect(await completeJob(pool, { id: b!.id, leaseVersion: b!.lease_version })).toBe(true);
    // And B's version cannot be used twice.
    expect(await completeJob(pool, { id: b!.id, leaseVersion: b!.lease_version })).toBe(false);
  });
});

describe('failJob', () => {
  it('returns the job to READY with the error when attempts remain', async () => {
    const job = await enqueueAndClaim(3);
    expect(await failJob(pool, { id: job.id, leaseVersion: job.lease_version }, 'Error: boom', 0)).toBe('READY');
    expect(await getJob(pool, job.id)).toMatchObject({
      status: 'READY',
      last_error: 'Error: boom',
      attempts: 1,
      locked_by: null,
      lease_expires_at: null,
      finished_at: null,
    });
  });

  it('marks the job DEAD when the last attempt fails', async () => {
    const job = await enqueueAndClaim(1);
    expect(await failJob(pool, { id: job.id, leaseVersion: job.lease_version }, 'Error: final', 0)).toBe('DEAD');
    const row = await getJob(pool, job.id);
    expect(row).toMatchObject({ status: 'DEAD', attempts: 1, last_error: 'Error: final' });
    expect(row.finished_at).toBeInstanceOf(Date);
  });

  it('changes nothing when lease_version does not match', async () => {
    const job = await enqueueAndClaim();
    expect(await failJob(pool, { id: job.id, leaseVersion: 99 }, 'x', 0)).toBeNull();
    expect(await getJob(pool, job.id)).toEqual(job);
  });
});

describe('describeError', () => {
  it('formats errors and truncates long messages', () => {
    expect(describeError(new TypeError('bad'))).toBe('TypeError: bad');
    expect(describeError('plain')).toBe('Error: plain');
    const long = describeError(new Error('x'.repeat(5000)));
    expect(long).toHaveLength(MAX_ERROR_LENGTH);
    expect(long.endsWith('…')).toBe(true);
  });
});
