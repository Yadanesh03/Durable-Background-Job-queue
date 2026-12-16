import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { enqueue } from '../src/queue/enqueue.ts';
import { createTestPool, resetDb } from './db.ts';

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

/** Applies `set` to a fresh valid job and returns the violated constraint, or null. */
async function violation(set: string, base: { status?: string } = {}): Promise<string | null> {
  const { job } = await enqueue(pool, { type: 'schema_test' });
  if (base.status) await pool.query(`UPDATE jobs SET status = $2 WHERE id = $1`, [job.id, base.status]);
  try {
    await pool.query(`UPDATE jobs SET ${set} WHERE id = $1`, [job.id]);
    return null;
  } catch (err) {
    const e = err as { code?: string; constraint?: string };
    expect(e.code).toBe('23514'); // check_violation
    return e.constraint ?? 'unknown';
  }
}

describe('CHECK constraints', () => {
  it('status must be one of the five allowed values', async () => {
    expect(await violation(`status = 'PAUSED'`)).toBe('jobs_status_check');
    for (const s of ['DONE', 'DEAD', 'CANCELLED']) {
      expect(await violation(`status = '${s}'`)).toBeNull();
    }
  });

  it('priority is 0-9', async () => {
    expect(await violation(`priority = 10, sort_at = run_at - make_interval(mins => 10)`)).toBe('jobs_priority_check');
    expect(await violation(`priority = -1, sort_at = run_at - make_interval(mins => -1)`)).toBe('jobs_priority_check');
    expect(await violation(`priority = 9, sort_at = run_at - make_interval(mins => 9)`)).toBeNull();
  });

  it('max_attempts is at least 1', async () => {
    expect(await violation(`max_attempts = 0`, { status: 'CANCELLED' })).toBe('jobs_max_attempts_check');
  });

  it('attempts is between 0 and max_attempts', async () => {
    expect(await violation(`attempts = -1`, { status: 'DONE' })).toBe('jobs_attempts_check');
    expect(await violation(`attempts = 6`, { status: 'DONE' })).toBe('jobs_attempts_check');
    expect(await violation(`attempts = 5`, { status: 'DONE' })).toBeNull();
  });

  it('a READY job always has an attempt left', async () => {
    expect(await violation(`attempts = 5`)).toBe('jobs_ready_has_attempts_left');
  });

  it('locked_by and lease_expires_at are set exactly while RUNNING', async () => {
    // RUNNING without a lease.
    expect(await violation(`status = 'RUNNING'`)).toBe('jobs_lease_only_while_running');
    expect(await violation(`status = 'RUNNING', locked_by = 'w1'`)).toBe('jobs_lease_only_while_running');
    expect(await violation(`status = 'RUNNING', lease_expires_at = now()`)).toBe('jobs_lease_only_while_running');
    // A lease on a job that is not RUNNING.
    expect(await violation(`locked_by = 'w1'`)).toBe('jobs_lease_only_while_running');
    expect(await violation(`lease_expires_at = now()`, { status: 'DONE' })).toBe('jobs_lease_only_while_running');
    // The valid combination.
    expect(await violation(`status = 'RUNNING', locked_by = 'w1', lease_expires_at = now()`)).toBeNull();
  });

  it('sort_at must equal run_at minus priority minutes', async () => {
    expect(await violation(`sort_at = sort_at - interval '1 second'`)).toBe('jobs_sort_at_check');
    expect(await violation(`priority = 4`)).toBe('jobs_sort_at_check');
  });
});

describe('indexes', () => {
  it('has the two partial indexes the claim and recovery queries rely on', async () => {
    const { rows } = await pool.query<{ indexname: string; indexdef: string }>(
      `SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'jobs' ORDER BY indexname`,
    );
    const defs = Object.fromEntries(rows.map((r) => [r.indexname, r.indexdef]));
    expect(defs.jobs_ready_sort_idx).toMatch(/\(sort_at, id\) WHERE \(status = 'READY'::text\)/);
    expect(defs.jobs_running_lease_idx).toMatch(/\(lease_expires_at\) WHERE \(status = 'RUNNING'::text\)/);
  });
});
