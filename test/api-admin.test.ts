import { readFile } from 'node:fs/promises';
import type pg from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { claimJobs } from '../src/queue/claim.ts';
import { failJob } from '../src/queue/complete.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { createTestPool, resetDb } from './db.ts';
import { getJob, insertJobs } from './helpers.ts';
import { rawRequest, startApp, type RunningApp } from './http.ts';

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

const get = (path: string, headers?: Record<string, string>) => rawRequest(app.port, { path, headers });
const post = (path: string, body?: unknown, headers?: Record<string, string>) =>
  rawRequest(app.port, { method: 'POST', path, body, headers });

async function makeDeadJob(): Promise<string> {
  const { job } = await enqueue(pool, { type: 'noop', maxAttempts: 1 });
  const [c] = await claimJobs(pool, { workerId: 'w', leaseMs: 30_000, limit: 1 });
  expect(c!.id).toBe(job.id); // it must be this job that dies, not an older READY one
  expect(await failJob(pool, { id: c!.id, leaseVersion: c!.lease_version }, 'boom', 0)).toBe('DEAD');
  return job.id;
}

describe('GET /jobs/:id', () => {
  it('returns the job, with the id as a string and times as ISO strings', async () => {
    const { job } = await enqueue(pool, { type: 'noop', payload: { a: 1 } });
    const res = await get(`/jobs/${job.id}`);
    expect(res.status).toBe(200);
    expect(res.body.job).toMatchObject({ id: job.id, type: 'noop', status: 'READY', payload: { a: 1 } });
    expect(typeof res.body.job.run_at).toBe('string');
    expect(res.headers['cache-control']).toBe('no-store');
  });

  it('404 for a missing job; 400 (not a 500 from PostgreSQL) for ids that are not BIGINTs', async () => {
    expect((await get('/jobs/9223372036854775807')).body.error.code).toBe('job_not_found');
    expect((await get('/jobs/9223372036854775807')).status).toBe(404);
    for (const bad of ['abc', '0', '-1', '1.5', '01', '9223372036854775808', '1e3', '%20']) {
      const res = await get(`/jobs/${bad}`);
      expect(res.status, bad).toBe(400);
      expect(res.body.error.code, bad).toBe('validation_error');
    }
  });
});

describe('GET /jobs', () => {
  it('lists newest first and pages with next_cursor', async () => {
    const ids = await insertJobs(pool, 7);
    const first = await get('/jobs?limit=3');
    expect(first.status).toBe(200);
    expect(first.body.jobs.map((j: { id: string }) => j.id)).toEqual([ids[6], ids[5], ids[4]]);
    expect(first.body.next_cursor).toBe(ids[4]);

    const all: string[] = [];
    let cursor: string | null = null;
    do {
      const res: { body: { jobs: { id: string }[]; next_cursor: string | null } } = await get(
        `/jobs?limit=3${cursor ? `&cursor=${cursor}` : ''}`,
      );
      all.push(...res.body.jobs.map((j) => j.id));
      cursor = res.body.next_cursor;
    } while (cursor);
    expect(all).toEqual([...ids].reverse());
  });

  it('filters by status and type', async () => {
    await insertJobs(pool, 2, { type: 'alpha' });
    await insertJobs(pool, 3, { type: 'beta' });
    await claimJobs(pool, { workerId: 'w', leaseMs: 30_000, limit: 1 });
    expect((await get('/jobs?type=beta')).body.jobs).toHaveLength(3);
    expect((await get('/jobs?status=RUNNING')).body.jobs).toHaveLength(1);
    expect((await get('/jobs?status=READY&type=alpha')).body.jobs).toHaveLength(1);
  });

  it('type filters PostgreSQL cannot store are a 400, not a 500', async () => {
    await insertJobs(pool, 1, { type: 'alpha' });
    // %00 is NUL; %ED%A0%80 is a UTF-16 surrogate encoded as (invalid) UTF-8.
    for (const q of ['type=%00', 'type=alpha%00', 'type=%ED%A0%80', 'type=a%20b', 'type=']) {
      const res = await get(`/jobs?${q}`);
      expect(res.status, q).toBe(400);
      expect(res.body.error.code, q).toBe('validation_error');
      expect(res.body.error.details[0].path, q).toBe('type');
    }
    // Every valid type character still works.
    expect((await get('/jobs?type=alpha')).body.jobs).toHaveLength(1);
    expect((await get('/jobs?type=a.b:c_d-1')).status).toBe(200);
  });

  it('rejects bad filters with 400', async () => {
    for (const q of ['status=bogus', 'status=ready', 'status=READY&status=DONE', 'limit=0', 'limit=201', 'limit=x', 'cursor=abc', 'sort=id']) {
      const res = await get(`/jobs?${q}`);
      expect(res.status, q).toBe(400);
      expect(res.body.error.code, q).toBe('validation_error');
    }
  });
});

describe('POST /jobs/:id/cancel', () => {
  it('cancels a READY job', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    const res = await post(`/jobs/${job.id}/cancel`);
    expect(res.status).toBe(200);
    expect(res.body.job).toMatchObject({ id: job.id, status: 'CANCELLED' });
    expect((await getJob(pool, job.id)).status).toBe('CANCELLED');
  });

  it('409 for a job that is not READY, naming its status; 404 for a missing one', async () => {
    const [id] = await insertJobs(pool, 1);
    await claimJobs(pool, { workerId: 'w', leaseMs: 30_000, limit: 1 });
    const res = await post(`/jobs/${id}/cancel`);
    expect(res.status).toBe(409);
    expect(res.body.error).toEqual({
      code: 'invalid_state',
      message: 'only READY jobs can be cancelled; this job is RUNNING',
      details: { status: 'RUNNING' },
    });
    expect((await post('/jobs/424242/cancel')).status).toBe(404);
    expect((await post('/jobs/abc/cancel')).status).toBe(400);
  });
});

describe('POST /jobs/:id/retry', () => {
  it('requeues a DEAD job with attempts reset', async () => {
    const id = await makeDeadJob();
    const res = await post(`/jobs/${id}/retry`);
    expect(res.status).toBe(200);
    expect(res.body.job).toMatchObject({ id, status: 'READY', attempts: 0, last_error: 'boom', finished_at: null });
  });

  it('409 for a job that is not DEAD; 404 for a missing one', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    const res = await post(`/jobs/${job.id}/retry`);
    expect(res.status).toBe(409);
    expect(res.body.error.details).toEqual({ status: 'READY' });
    expect((await post('/jobs/424242/retry')).status).toBe(404);
  });
});

describe('GET /stats', () => {
  it('returns counts, throughput and the oldest waiting job', async () => {
    await makeDeadJob(); // first: it claims the oldest READY job
    await insertJobs(pool, 2);
    const res = await get('/stats');
    expect(res.status).toBe(200);
    expect(res.body.counts).toEqual({ READY: 2, RUNNING: 0, DONE: 0, DEAD: 1, CANCELLED: 0 });
    expect(res.body.throughput).toEqual({ done_last_10s: 0, done_last_60s: 0, jobs_per_sec_10s: 0, jobs_per_sec_60s: 0 });
    expect(res.body.oldest_waiting).toMatchObject({ type: 'noop', priority: 0 });
    expect(typeof res.body.oldest_waiting.waiting_seconds).toBe('number');
    expect(typeof res.body.as_of).toBe('string');
  });
});

describe('POST /demo/orders', () => {
  const order = { customer_email: 'ana@example.com', item: 'Teapot', amount_cents: 2599 };

  it('saves the order and its email job together', async () => {
    const res = await post('/demo/orders', order);
    expect(res.status).toBe(201);
    const { order: saved, job } = res.body;
    expect(saved).toMatchObject({ customer_email: 'ana@example.com', item: 'Teapot', amount_cents: 2599 });
    expect(job).toMatchObject({
      type: 'send_email',
      status: 'READY',
      idempotency_key: `order-confirmation:${saved.id}`,
      payload: { to: 'ana@example.com', subject: `Order #${saved.id} confirmed`, order_id: saved.id },
    });
    expect((await pool.query('SELECT 1 FROM orders')).rowCount).toBe(1);
    expect((await pool.query('SELECT 1 FROM jobs')).rowCount).toBe(1);
  });

  it('a failure after both writes rolls back both: no order, no job', async () => {
    const res = await post('/demo/orders', { ...order, simulate_failure: true });
    expect(res.status).toBe(500);
    expect(res.body.error.code).toBe('simulated_failure');
    expect((await pool.query('SELECT 1 FROM orders')).rowCount).toBe(0);
    expect((await pool.query('SELECT 1 FROM jobs')).rowCount).toBe(0);
    // The identity sequences moved on (sequences are not transactional), but nothing was kept.
  });

  it('text PostgreSQL cannot store is a 400, not a 500, and nothing is saved', async () => {
    const cases: [string, Record<string, unknown>][] = [
      ['NUL in item', { ...order, item: 'Tea\u0000pot' }],
      ['lone surrogate in item', { ...order, item: 'Tea\ud800pot' }],
      ['NUL in customer_email', { ...order, customer_email: 'ana\u0000@example.com' }],
    ];
    for (const [label, body] of cases) {
      const res = await post('/demo/orders', body);
      expect(res.status, label).toBe(400);
      expect(res.body.error.code, label).toBe('validation_error');
    }
    expect((await pool.query('SELECT 1 FROM orders')).rowCount).toBe(0);
    expect((await pool.query('SELECT 1 FROM jobs')).rowCount).toBe(0);
    // Ordinary non-ASCII text is fine.
    const ok = await post('/demo/orders', { ...order, item: 'Théière 🫖' });
    expect(ok.status).toBe(201);
    expect(ok.body.order.item).toBe('Théière 🫖');
  });

  it('validates input', async () => {
    for (const bad of [
      { ...order, customer_email: 'not-an-email' },
      { ...order, amount_cents: -1 },
      { ...order, amount_cents: 1.5 },
      { ...order, item: '' },
      { ...order, extra: true },
    ]) {
      const res = await post('/demo/orders', bad);
      expect(res.status).toBe(400);
      expect(res.body.error.code).toBe('validation_error');
    }
    expect((await pool.query('SELECT 1 FROM orders')).rowCount).toBe(0);
  });
});

describe('cross-site request protection', () => {
  it('refuses a state change whose Origin is another site, and changes nothing', async () => {
    const { job } = await enqueue(pool, { type: 'noop' });
    for (const origin of ['http://evil.example', 'null', `http://localhost.evil.example:${app.port}`, `https://127.0.0.1:${app.port}`]) {
      const res = await post(`/jobs/${job.id}/cancel`, undefined, { origin });
      expect(res.status, origin).toBe(403);
      expect(res.body.error.code, origin).toBe('forbidden_origin');
    }
    expect((await post('/jobs', { type: 'x' }, { origin: 'http://evil.example' })).status).toBe(403);
    expect((await getJob(pool, job.id)).status).toBe('READY');
    expect((await pool.query('SELECT 1 FROM jobs')).rowCount).toBe(1);
  });

  it('allows the dashboard (same origin) and non-browser clients (no Origin)', async () => {
    const a = await enqueue(pool, { type: 'noop' });
    const b = await enqueue(pool, { type: 'noop' });
    expect((await post(`/jobs/${a.job.id}/cancel`, undefined, { origin: `http://127.0.0.1:${app.port}` })).status).toBe(200);
    expect((await post(`/jobs/${b.job.id}/cancel`)).status).toBe(200);
  });

  it('reads are not blocked by Origin (a foreign page cannot read the response without CORS headers)', async () => {
    const res = await get('/stats', { origin: 'http://evil.example' });
    expect(res.status).toBe(200);
    expect(res.headers['access-control-allow-origin']).toBeUndefined();
  });

  it('a request addressed to a non-loopback host is refused (DNS rebinding)', async () => {
    const res = await get('/jobs', { host: `evil.example:${app.port}` });
    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('forbidden_host');
  });
});

describe('dashboard', () => {
  it('is served at / with a strict Content-Security-Policy', async () => {
    const res = await get('/');
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toMatch(/^text\/html/);
    const csp = res.headers['content-security-policy'] as string;
    expect(csp).toContain("script-src 'self'");
    expect(csp).toContain("default-src 'none'");
    expect(csp).not.toContain('unsafe-inline');
    expect(res.headers['x-content-type-options']).toBe('nosniff');
    expect(res.text).toContain('<script src="/dashboard.js" defer></script>');

    expect((await get('/dashboard.js')).headers['content-type']).toMatch(/javascript/);
    expect((await get('/dashboard.css')).headers['content-type']).toMatch(/^text\/css/);
  });

  it('has no inline script or style, which the CSP would block anyway', async () => {
    const html = (await get('/')).text;
    for (const tag of html.match(/<script\b[^>]*>/g) ?? []) expect(tag).toMatch(/\ssrc="/);
    expect(html).not.toMatch(/<style\b/);
    expect(html).not.toMatch(/\son[a-z]+=/i);
    expect(html).not.toMatch(/\sstyle=/i);
  });

  it('never turns data into markup: no HTML-parsing DOM APIs in dashboard.js', async () => {
    const js = await readFile(new URL('../public/dashboard.js', import.meta.url), 'utf8');
    const code = js.replace(/\/\/.*$/gm, ''); // ignore comments that mention the rule
    for (const api of ['innerHTML', 'outerHTML', 'insertAdjacentHTML', 'document.write', 'eval(', 'new Function', 'createContextualFragment']) {
      expect(code, api).not.toContain(api);
    }
    expect(code).toContain('textContent');
  });
});
