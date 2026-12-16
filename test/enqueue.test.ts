import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { enqueue, IdempotencyConflictError } from '../src/queue/enqueue.ts';
import { connectClient, createTestPool, resetDb } from './db.ts';

let pool: pg.Pool;
beforeAll(() => {
  pool = createTestPool(25);
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});

async function countJobs(): Promise<number> {
  const { rows } = await pool.query<{ n: number }>('SELECT count(*)::int AS n FROM jobs');
  return rows[0]!.n;
}

describe('enqueue', () => {
  it('creates a READY job with defaults and run_at from the database clock', async () => {
    const { job, created } = await enqueue(pool, { type: 'noop' });
    expect(created).toBe(true);
    expect(typeof job.id).toBe('string');
    expect(job).toMatchObject({
      type: 'noop',
      payload: {},
      status: 'READY',
      priority: 0,
      attempts: 0,
      max_attempts: 5,
      lease_version: 0,
      locked_by: null,
      lease_expires_at: null,
      idempotency_key: null,
    });
    const { rows } = await pool.query<{ age: number }>(
      `SELECT extract(epoch FROM now() - run_at)::float8 AS age FROM jobs WHERE id = $1`,
      [job.id],
    );
    expect(rows[0]!.age).toBeGreaterThanOrEqual(0);
    expect(rows[0]!.age).toBeLessThan(5);
  });

  it('sets sort_at to run_at minus 60 s per priority point', async () => {
    const { job } = await enqueue(pool, { type: 'noop', priority: 7 });
    expect(job.run_at.getTime() - job.sort_at.getTime()).toBe(7 * 60_000);
  });

  it('supports a delay and an absolute run_at', async () => {
    const { job: delayed } = await enqueue(pool, { type: 'noop', delayMs: 60_000 });
    const { rows } = await pool.query<{ ahead: number }>(
      `SELECT extract(epoch FROM run_at - now())::float8 AS ahead FROM jobs WHERE id = $1`,
      [delayed.id],
    );
    expect(rows[0]!.ahead).toBeGreaterThan(55);
    expect(rows[0]!.ahead).toBeLessThanOrEqual(60);

    const at = new Date('2030-01-02T03:04:05.678Z');
    const { job: scheduled } = await enqueue(pool, { type: 'noop', runAt: at, priority: 2 });
    expect(scheduled.run_at.toISOString()).toBe(at.toISOString());
    expect(scheduled.sort_at.toISOString()).toBe('2030-01-02T03:02:05.678Z');
  });

  it('stores arrays and nested values as JSON, not PostgreSQL arrays', async () => {
    const payload = { to: ['a@example.com', 'b@example.com'], n: 1, deep: { ok: true } };
    const { job } = await enqueue(pool, { type: 'noop', payload });
    expect(job.payload).toEqual(payload);
    const top = await enqueue(pool, { type: 'noop', payload: [1, 2, 3] });
    expect(top.job.payload).toEqual([1, 2, 3]);
  });

  it('jobs without an idempotency key never conflict', async () => {
    await enqueue(pool, { type: 'noop' });
    await enqueue(pool, { type: 'noop' });
    expect(await countJobs()).toBe(2);
  });
});

describe('idempotency keys', () => {
  it('duplicate key with the same request creates one job and returns it', async () => {
    const first = await enqueue(pool, { type: 'email', payload: { a: 1, b: 2 }, idempotencyKey: 'k1' });
    // Key order differs: jsonb equality treats these payloads as the same.
    const second = await enqueue(pool, { type: 'email', payload: { b: 2, a: 1 }, idempotencyKey: 'k1' });
    expect(first.created).toBe(true);
    expect(second.created).toBe(false);
    expect(second.job.id).toBe(first.job.id);
    expect(await countJobs()).toBe(1);
  });

  it('same key with a different request is a conflict', async () => {
    await enqueue(pool, { type: 'email', payload: { a: 1 }, idempotencyKey: 'k2' });
    await expect(enqueue(pool, { type: 'email', payload: { a: 2 }, idempotencyKey: 'k2' })).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );
    await expect(enqueue(pool, { type: 'other', payload: { a: 1 }, idempotencyKey: 'k2' })).rejects.toBeInstanceOf(
      IdempotencyConflictError,
    );
    await expect(
      enqueue(pool, { type: 'email', payload: { a: 1 }, priority: 5, idempotencyKey: 'k2' }),
    ).rejects.toBeInstanceOf(IdempotencyConflictError);
    expect(await countJobs()).toBe(1);
  });

  it('same key with only a different schedule returns the existing job unchanged', async () => {
    const runAt = new Date('2031-01-01T00:00:00Z');
    const first = await enqueue(pool, { type: 'email', payload: { a: 1 }, runAt, idempotencyKey: 'sched' });
    const variants = [
      { runAt: new Date('2032-06-15T12:00:00Z') },
      { delayMs: 60_000 },
      {}, // no schedule at all: would mean "now"
    ];
    for (const schedule of variants) {
      const again = await enqueue(pool, { type: 'email', payload: { a: 1 }, idempotencyKey: 'sched', ...schedule });
      expect(again.created).toBe(false);
      expect(again.job.id).toBe(first.job.id);
      expect(again.job.run_at.toISOString()).toBe(runAt.toISOString());
    }
    expect(await countJobs()).toBe(1);
  });

  it('a conflict does not abort the caller’s transaction', async () => {
    await enqueue(pool, { type: 'email', payload: { a: 1 }, idempotencyKey: 'k3' });
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`INSERT INTO orders (customer_email, item, amount_cents) VALUES ('x@example.com', 'a', 1)`);
      await expect(
        enqueue(client, { type: 'email', payload: { a: 999 }, idempotencyKey: 'k3' }),
      ).rejects.toBeInstanceOf(IdempotencyConflictError);
      // Had enqueue raised a unique_violation, this statement would fail with
      // "current transaction is aborted".
      await client.query(`INSERT INTO orders (customer_email, item, amount_cents) VALUES ('y@example.com', 'b', 2)`);
      await client.query('COMMIT');
    } finally {
      client.release();
    }
    const { rows } = await pool.query<{ n: number }>('SELECT count(*)::int AS n FROM orders');
    expect(rows[0]!.n).toBe(2);
  });

  it('20 concurrent enqueues with the same key create exactly one job', async () => {
    const clients = await Promise.all(Array.from({ length: 20 }, () => connectClient()));
    try {
      const results = await Promise.all(
        clients.map((c) => enqueue(c, { type: 'email', payload: { order: 42 }, idempotencyKey: 'race' })),
      );
      expect(new Set(results.map((r) => r.job.id)).size).toBe(1);
      expect(results.filter((r) => r.created)).toHaveLength(1);
      expect(await countJobs()).toBe(1);
    } finally {
      await Promise.all(clients.map((c) => c.end()));
    }
  });

  it('waits for an uncommitted duplicate, then returns it once committed', async () => {
    const a = await connectClient();
    const b = await connectClient();
    try {
      await a.query('BEGIN');
      const fromA = await enqueue(a, { type: 'email', idempotencyKey: 'tx' });
      // B blocks on A's uncommitted row with the same key.
      let bDone = false;
      const fromB = enqueue(b, { type: 'email', idempotencyKey: 'tx' }).finally(() => {
        bDone = true;
      });
      await new Promise((r) => setTimeout(r, 200));
      expect(bDone).toBe(false);
      await a.query('COMMIT');
      const resultB = await fromB;
      expect(resultB.created).toBe(false);
      expect(resultB.job.id).toBe(fromA.job.id);
    } finally {
      await a.end();
      await b.end();
    }
  });

  it('if the first transaction rolls back, the waiting duplicate creates the job', async () => {
    const a = await connectClient();
    const b = await connectClient();
    try {
      await a.query('BEGIN');
      await enqueue(a, { type: 'email', idempotencyKey: 'tx2' });
      const fromB = enqueue(b, { type: 'email', idempotencyKey: 'tx2' });
      await new Promise((r) => setTimeout(r, 200));
      await a.query('ROLLBACK');
      const resultB = await fromB;
      expect(resultB.created).toBe(true);
      expect(await countJobs()).toBe(1);
    } finally {
      await a.end();
      await b.end();
    }
  });
});

describe('transactional enqueue', () => {
  it('a rolled-back transaction leaves no job and no business data', async () => {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const order = await client.query<{ id: string }>(
        `INSERT INTO orders (customer_email, item, amount_cents) VALUES ('x@example.com', 'book', 1200) RETURNING id`,
      );
      await enqueue(client, { type: 'send_email', payload: { order_id: order.rows[0]!.id } });
      // Not visible to other sessions before commit.
      expect(await countJobs()).toBe(0);
      await client.query('ROLLBACK');
    } finally {
      client.release();
    }
    expect(await countJobs()).toBe(0);
    const { rows } = await pool.query<{ n: number }>('SELECT count(*)::int AS n FROM orders');
    expect(rows[0]!.n).toBe(0);
  });

  it('a committed transaction saves the job and the business data together', async () => {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`INSERT INTO orders (customer_email, item, amount_cents) VALUES ('x@example.com', 'book', 1200)`);
      await enqueue(client, { type: 'send_email' });
      await client.query('COMMIT');
    } finally {
      client.release();
    }
    expect(await countJobs()).toBe(1);
  });
});
