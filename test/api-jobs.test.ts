import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createTestPool, resetDb } from './db.ts';
import { postJson, requestWithHost, startApp, type RunningApp } from './http.ts';

let pool: pg.Pool;
let app: RunningApp;
beforeAll(async () => {
  pool = createTestPool();
  app = await startApp(pool);
});
afterAll(async () => {
  await app.close();
  await pool.end();
});
beforeEach(async () => {
  await resetDb(pool);
});

describe('POST /jobs', () => {
  it('creates a job and returns 201', async () => {
    const res = await postJson(`${app.baseUrl}/jobs`, {
      type: 'send_email',
      payload: { to: 'a@example.com' },
      priority: 3,
      max_attempts: 7,
    });
    expect(res.status).toBe(201);
    expect(res.body.created).toBe(true);
    expect(res.body.job).toMatchObject({
      type: 'send_email',
      payload: { to: 'a@example.com' },
      status: 'READY',
      priority: 3,
      max_attempts: 7,
      attempts: 0,
    });
    expect(typeof res.body.job.id).toBe('string');
    expect(new Date(res.body.job.run_at).getTime() - new Date(res.body.job.sort_at).getTime()).toBe(180_000);
  });

  it('accepts run_at or delay_ms', async () => {
    const at = await postJson(`${app.baseUrl}/jobs`, { type: 'x', run_at: '2031-05-06T07:08:09Z' });
    expect(at.status).toBe(201);
    expect(at.body.job.run_at).toBe('2031-05-06T07:08:09.000Z');
    const delayed = await postJson(`${app.baseUrl}/jobs`, { type: 'x', delay_ms: 5000 });
    expect(delayed.status).toBe(201);
  });

  it('returns the existing job (200) for a repeated idempotent request', async () => {
    const body = { type: 'send_email', payload: { order: 1 }, idempotency_key: 'order-1' };
    const first = await postJson(`${app.baseUrl}/jobs`, body);
    const second = await postJson(`${app.baseUrl}/jobs`, body);
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
    expect(second.body.created).toBe(false);
    expect(second.body.job.id).toBe(first.body.job.id);
  });

  // Each field that defines "the same request" must, on its own, cause a 409.
  it.each([
    ['payload', { payload: { order: 2 } }],
    ['type', { type: 'send_sms' }],
    ['priority', { priority: 4 }],
    ['max_attempts', { max_attempts: 9 }],
  ])('returns 409 when the key was used for a request with a different %s', async (_field, change) => {
    const original = { type: 'send_email', payload: { order: 1 }, idempotency_key: 'k' };
    const first = await postJson(`${app.baseUrl}/jobs`, original);
    const res = await postJson(`${app.baseUrl}/jobs`, { ...original, ...change });
    expect(first.status).toBe(201);
    expect(res.status).toBe(409);
    expect(res.body).toEqual({
      error: {
        code: 'idempotency_conflict',
        message: expect.any(String),
        details: { existing_job_id: first.body.job.id },
      },
    });
    const { rows } = await pool.query('SELECT payload FROM jobs');
    expect(rows).toEqual([{ payload: { order: 1 } }]);
  });

  // The schedule is not part of request identity: a delay is relative to
  // "now", and a retried job's run_at moves. So a repeat that differs only in
  // run_at gets the original job back, with the original schedule untouched.
  it.each([
    ['a different run_at', { run_at: '2031-01-01T00:00:00Z' }, { run_at: '2032-06-15T12:00:00Z' }],
    ['run_at vs. none', { run_at: '2031-01-01T00:00:00Z' }, {}],
    ['none vs. run_at', {}, { run_at: '2031-01-01T00:00:00Z' }],
    ['run_at vs. delay_ms', { run_at: '2031-01-01T00:00:00Z' }, { delay_ms: 60_000 }],
  ])('returns the existing job (200) when the key is reused with only %s', async (_case, firstSchedule, secondSchedule) => {
    const base = { type: 'send_email', payload: { order: 7 }, idempotency_key: 'sched' };
    const first = await postJson(`${app.baseUrl}/jobs`, { ...base, ...firstSchedule });
    const second = await postJson(`${app.baseUrl}/jobs`, { ...base, ...secondSchedule });
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
    expect(second.body.created).toBe(false);
    expect(second.body.job.id).toBe(first.body.job.id);
    expect(second.body.job.run_at).toBe(first.body.job.run_at);
    const { rows } = await pool.query<{ run_at: Date }>('SELECT run_at FROM jobs');
    expect(rows).toHaveLength(1);
    expect(rows[0]!.run_at.toISOString()).toBe(first.body.job.run_at);
  });

  it.each([
    [{}, 'type'],
    [{ type: '' }, 'type'],
    [{ type: 'has space' }, 'type'],
    [{ type: 'x', priority: 10 }, 'priority'],
    [{ type: 'x', priority: 1.5 }, 'priority'],
    [{ type: 'x', max_attempts: 0 }, 'max_attempts'],
    [{ type: 'x', run_at: 'tomorrow' }, 'run_at'],
    [{ type: 'x', delay_ms: -1 }, 'delay_ms'],
    [{ type: 'x', run_at: '2031-01-01T00:00:00Z', delay_ms: 5 }, 'delay_ms'],
    [{ type: 'x', surprise: true }, ''],
  ])('rejects invalid body %j with a validation_error', async (body, path) => {
    const res = await postJson(`${app.baseUrl}/jobs`, body);
    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('validation_error');
    expect(res.body.error.details.map((d: { path: string }) => d.path)).toContain(path);
    const { rows } = await pool.query('SELECT 1 FROM jobs');
    expect(rows).toHaveLength(0);
  });

  it('rejects malformed JSON with invalid_json', async () => {
    const res = await postJson(`${app.baseUrl}/jobs`, '{"type": ');
    expect(res.status).toBe(400);
    expect(res.body).toEqual({ error: { code: 'invalid_json', message: expect.any(String) } });
  });

  it('rejects oversized bodies with payload_too_large', async () => {
    const res = await postJson(`${app.baseUrl}/jobs`, { type: 'x', payload: { blob: 'a'.repeat(300_000) } });
    expect(res.status).toBe(413);
    expect(res.body.error.code).toBe('payload_too_large');
  });
});

describe('HTTP basics', () => {
  it('unknown routes return a JSON 404', async () => {
    const res = await fetch(`${app.baseUrl}/nope`);
    expect(res.status).toBe(404);
    expect(await res.json()).toEqual({ error: { code: 'not_found', message: 'no route for GET /nope' } });
  });

  it('rejects requests whose Host is not loopback (DNS rebinding guard)', async () => {
    const bad = await requestWithHost(app.port, 'evil.example:80', '/nope');
    expect(bad.status).toBe(403);
    expect(bad.body.error.code).toBe('forbidden_host');
    const ok = await requestWithHost(app.port, `localhost:${app.port}`, '/nope');
    expect(ok.status).toBe(404);
  });
});

describe('POST /jobs: Phase 1 fixes', () => {
  it('treats a run_at in the past as now', async () => {
    const urgent = await postJson(`${app.baseUrl}/jobs`, { type: 'urgent', priority: 9 });
    const res = await postJson(`${app.baseUrl}/jobs`, { type: 'backdated', run_at: '2000-01-01T00:00:00Z' });
    expect(res.status).toBe(201);
    // Stored at the database's now(): after the urgent job, never in 2000.
    expect(new Date(res.body.job.run_at).getTime()).toBeGreaterThanOrEqual(new Date(urgent.body.job.run_at).getTime());
    expect(res.body.job.sort_at).toBe(res.body.job.run_at);
    expect(new Date(res.body.job.sort_at).getTime()).toBeGreaterThan(new Date(urgent.body.job.sort_at).getTime());
  });

  it('stores payload: null as JSON null, and a missing payload as {}', async () => {
    const withNull = await postJson(`${app.baseUrl}/jobs`, { type: 'x', payload: null });
    const missing = await postJson(`${app.baseUrl}/jobs`, { type: 'x' });
    expect(withNull.status).toBe(201);
    expect(withNull.body.job.payload).toBeNull();
    expect(missing.body.job.payload).toEqual({});
    const { rows } = await pool.query<{ id: string; t: string }>(
      'SELECT id, jsonb_typeof(payload) AS t FROM jobs ORDER BY id',
    );
    expect(rows).toEqual([
      { id: withNull.body.job.id, t: 'null' },
      { id: missing.body.job.id, t: 'object' },
    ]);
  });

  // Raw bodies, exactly as a client would send them: JSON escapes for NUL
  // and for a lone surrogate are valid JSON, but PostgreSQL cannot store them.
  it.each([
    ['NUL in a payload string', '{"type":"x","payload":{"note":"a\\u0000b"}}', 'payload.note'],
    ['NUL in a payload key', '{"type":"x","payload":{"k\\u0000":1}}', 'payload.k\u0000'],
    ['a lone surrogate in the payload', '{"type":"x","payload":{"items":[{"name":"\\ud800"}]}}', 'payload.items.0.name'],
    ['a lone surrogate as the payload', '{"type":"x","payload":"\\udc00"}', 'payload'],
    ['NUL in the idempotency key', '{"type":"x","idempotency_key":"k\\u0000"}', 'idempotency_key'],
    ['a lone surrogate in the idempotency key', '{"type":"x","idempotency_key":"k\\ud800"}', 'idempotency_key'],
  ])('returns 400 validation_error for %s', async (_name, rawBody, path) => {
    const res = await postJson(`${app.baseUrl}/jobs`, rawBody);
    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('validation_error');
    expect(res.body.error.details).toContainEqual({ path, message: expect.any(String) });
    const { rows } = await pool.query('SELECT 1 FROM jobs');
    expect(rows).toHaveLength(0);
  });

  it('still accepts valid non-ASCII text and emoji', async () => {
    const res = await postJson(`${app.baseUrl}/jobs`, {
      type: 'x',
      payload: { text: 'héllo 世界 😀' },
      idempotency_key: 'clé-😀',
    });
    expect(res.status).toBe(201);
    expect(res.body.job.payload).toEqual({ text: 'héllo 世界 😀' });
  });
});
