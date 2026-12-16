import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { flaky, sendEmail, slow } from '../src/worker/demo-handlers.ts';
import type { JobContext } from '../src/worker/handler.ts';
import { createTestPool, resetDb } from './db.ts';
import { captureLogger } from './helpers.ts';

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

function ctx(overrides: Partial<JobContext> = {}): JobContext {
  return {
    id: '1',
    type: 'test',
    payload: {},
    attempt: 1,
    maxAttempts: 5,
    signal: new AbortController().signal,
    db: pool,
    logger: captureLogger().logger,
    ...overrides,
  };
}

describe('send_email', () => {
  it('records the email once, however many times the job runs', async () => {
    const { logger, entries } = captureLogger();
    const c = ctx({ id: '42', payload: { to: 'x@example.com', subject: 'Order shipped' }, logger });
    await sendEmail(c);
    await sendEmail(c);
    await sendEmail(c);
    const { rows } = await pool.query('SELECT job_id, recipient, subject FROM sent_emails');
    expect(rows).toEqual([{ job_id: '42', recipient: 'x@example.com', subject: 'Order shipped' }]);
    expect(entries.filter((e) => e.msg === 'email already sent; repeat suppressed')).toHaveLength(2);
  });

  it('rejects an invalid payload', async () => {
    await expect(sendEmail(ctx({ payload: { to: 123 } }))).rejects.toThrow();
  });

  it('does not send if already aborted', async () => {
    const ac = new AbortController();
    ac.abort();
    await expect(sendEmail(ctx({ signal: ac.signal }))).rejects.toThrow();
    expect((await pool.query('SELECT 1 FROM sent_emails')).rowCount).toBe(0);
  });
});

describe('flaky', () => {
  it('never fails at 0% and always fails at 100%', async () => {
    for (let i = 0; i < 50; i++) {
      await expect(flaky(ctx({ payload: { fail_percent: 0 } }))).resolves.toBeUndefined();
      await expect(flaky(ctx({ payload: { fail_percent: 100 } }))).rejects.toThrow('flaky failure');
    }
  });
});

describe('slow', () => {
  it('sleeps for the requested time', async () => {
    const t0 = performance.now();
    await slow(ctx({ payload: { ms: 100 } }));
    expect(performance.now() - t0).toBeGreaterThanOrEqual(95);
  });

  it('stops promptly when the signal aborts', async () => {
    const ac = new AbortController();
    const t0 = performance.now();
    setTimeout(() => ac.abort(new Error('lease lost')), 50);
    await expect(slow(ctx({ payload: { ms: 60_000 }, signal: ac.signal }))).rejects.toThrow();
    expect(performance.now() - t0).toBeLessThan(1_000);
  });
});
