import type pg from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool } from '../src/db/pool.ts';
import { enqueue } from '../src/queue/enqueue.ts';
import { WorkerShutdownError } from '../src/worker/abort-reasons.ts';
import type { HandlerMap } from '../src/worker/handler.ts';
import { Worker, type WorkerOptions } from '../src/worker/worker.ts';
import { createTestPool, resetDb, TEST_DATABASE_URL } from './db.ts';
import { captureLogger, deferred, getJob, waitFor } from './helpers.ts';
import { spawnWorker, type TestWorkerProcess as WorkerProcess } from './worker-process.ts';

let pool: pg.Pool;
let workerPool: pg.Pool;
const workers: Worker[] = [];
const processes: WorkerProcess[] = [];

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
  await Promise.all(workers.splice(0).map((w) => w.shutdown(1_000)));
  for (const p of processes.splice(0)) p.kill();
});

function startWorker(handlers: HandlerMap, opts: Partial<WorkerOptions> = {}) {
  const { logger, entries } = captureLogger();
  const worker = new Worker({ pool: workerPool, handlers, logger, pollIntervalMs: 20, ...opts });
  workers.push(worker);
  worker.start();
  return { worker, logs: entries };
}

describe('Worker.shutdown (in process)', () => {
  it('lets a running job finish within the timeout and claims nothing new', async () => {
    const { job } = await enqueue(pool, { type: 'quick' });
    const started = deferred();
    const { worker } = startWorker({
      quick: async () => {
        started.resolve();
        await new Promise((r) => setTimeout(r, 300));
      },
    });
    await started.promise;
    const t0 = performance.now();
    const stopping = worker.shutdown(5_000);
    const { job: later } = await enqueue(pool, { type: 'quick' });
    await stopping;
    expect(performance.now() - t0).toBeLessThan(2_000);
    expect((await getJob(pool, job.id)).status).toBe('DONE');
    expect(await getJob(pool, later.id)).toMatchObject({ status: 'READY', attempts: 0 });
  });

  it('after the timeout, aborts the handler and hands the job back with the attempt refunded', async () => {
    const { job } = await enqueue(pool, { type: 'endless', maxAttempts: 1 });
    const reason = deferred<unknown>();
    const { worker } = startWorker({
      endless: ({ signal }) =>
        new Promise((_r, reject) => {
          signal.addEventListener('abort', () => {
            reason.resolve(signal.reason);
            reject(signal.reason);
          });
        }),
    });
    await waitFor(() => worker.activeCount === 1);
    const t0 = performance.now();
    await worker.shutdown(400);
    const took = performance.now() - t0;
    expect(took).toBeGreaterThanOrEqual(380);
    expect(took).toBeLessThan(2_000);
    expect(await reason.promise).toBeInstanceOf(WorkerShutdownError);
    // max_attempts is 1: had the interruption counted, the job would be DEAD.
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'READY', attempts: 0, lease_version: 1, locked_by: null, lease_expires_at: null });
    expect(worker.stats.released).toBe(1);
  });

  it('releases the job even if the handler ignores the abort signal', async () => {
    const { job } = await enqueue(pool, { type: 'stubborn' });
    const finish = deferred();
    const finished = deferred();
    const { worker, logs } = startWorker(
      {
        stubborn: async () => {
          await finish.promise; // never looks at the signal
          finished.resolve();
        },
      },
      { abortGraceMs: 200 },
    );
    await waitFor(() => worker.activeCount === 1);
    await worker.shutdown(200);
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'READY', attempts: 0, locked_by: null });
    expect(logs.some((l) => l.msg === 'handler ignored abort; job released anyway')).toBe(true);

    // When the stubborn handler finally returns, the worker must not mark
    // the job DONE: it no longer owns it.
    finish.resolve();
    await finished.promise;
    await new Promise((r) => setTimeout(r, 200));
    expect((await getJob(pool, job.id)).status).toBe('READY');
  });
});

describe('worker process (spawned with node, stopped over IPC)', () => {
  const env = {
    LEASE_MS: '2000',
    HEARTBEAT_INTERVAL_MS: '300',
    RECOVERY_INTERVAL_MS: '200',
    POLL_INTERVAL_MS: '20',
  };

  it('on a shutdown message: finishes the running job, claims nothing new, exits 0', async () => {
    const w = spawnWorker(env);
    processes.push(w);
    await w.ready;
    const { job } = await enqueue(pool, { type: 'slow', payload: { ms: 1_500 } });
    await waitFor(async () => (await getJob(pool, job.id)).status === 'RUNNING', { what: 'job running' });

    const t0 = performance.now();
    w.send({ type: 'shutdown' });
    await waitFor(() => w.logs.some((l) => l.msg === 'worker shutting down'), { what: 'shutdown started' });
    const { job: later } = await enqueue(pool, { type: 'slow', payload: { ms: 10 } });
    const code = await w.exited;
    const took = performance.now() - t0;

    expect(code).toBe(0);
    expect(took).toBeLessThan(1_500 + 3_000);
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'DONE', attempts: 1 });
    expect(await getJob(pool, later.id)).toMatchObject({ status: 'READY', attempts: 0 });
  });

  it('with SHUTDOWN_TIMEOUT_MS reached: hands the job back and exits 0', async () => {
    const w = spawnWorker({ ...env, SHUTDOWN_TIMEOUT_MS: '500' });
    processes.push(w);
    await w.ready;
    const { job } = await enqueue(pool, { type: 'slow', payload: { ms: 60_000 } });
    await waitFor(async () => (await getJob(pool, job.id)).status === 'RUNNING', { what: 'job running' });

    const t0 = performance.now();
    w.send({ type: 'shutdown' });
    expect(await w.exited).toBe(0);
    expect(performance.now() - t0).toBeLessThan(5_000);
    expect(await getJob(pool, job.id)).toMatchObject({ status: 'READY', attempts: 0, locked_by: null });
    expect(w.logs.some((l) => l.msg === 'job released for another worker (shutdown)')).toBe(true);
  });

  it('shuts down gracefully when its parent closes the IPC channel', async () => {
    const w = spawnWorker(env);
    processes.push(w);
    await w.ready;
    w.disconnect();
    expect(await w.exited).toBe(0);
    expect(w.logs.some((l) => l.msg === 'shutdown requested' && l.reason === 'ipc disconnected')).toBe(true);
  });

  it('a job held by a SIGKILLed worker is recovered and finished by another worker', async () => {
    const victim = spawnWorker(env);
    processes.push(victim);
    const victimId = await victim.ready;
    const { job } = await enqueue(pool, { type: 'slow', payload: { ms: 60_000 } });
    await waitFor(async () => (await getJob(pool, job.id)).locked_by === victimId, { what: 'victim holds the job' });

    victim.kill(); // SIGKILL: no shutdown, no release, the lease just stops being renewed
    expect(await victim.exited).not.toBe(0);
    expect((await getJob(pool, job.id)).status).toBe('RUNNING');

    const { worker, logs } = startWorker({ slow: async () => undefined }, { recoveryIntervalMs: 100 });
    const done = await waitFor(
      async () => {
        const row = await getJob(pool, job.id);
        return row.status === 'DONE' ? row : null;
      },
      { timeoutMs: 10_000, what: 'job DONE by the second worker' },
    );
    expect(done).toMatchObject({ attempts: 2, lease_version: 2 });
    expect(worker.stats.recovered).toBe(1);
    expect(logs.find((l) => l.msg === 'lease recovered')?.fields.previous_owner).toBe(victimId);
  });
});
