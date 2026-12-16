import { randomBytes } from 'node:crypto';
import os from 'node:os';
import type pg from 'pg';
import { createLogger, serializeError, type Logger } from '../log.ts';
import { computeBackoffMs, DEFAULT_BACKOFF, type BackoffPolicy } from '../queue/backoff.ts';
import { claimJobs } from '../queue/claim.ts';
import { completeJob, describeError, failJob, type LeaseRef } from '../queue/complete.ts';
import type { Job } from '../queue/types.ts';
import type { HandlerMap } from './handler.ts';

export interface WorkerOptions {
  pool: pg.Pool;
  handlers: HandlerMap;
  /** Defaults to host:pid:random, unique per worker instance. */
  workerId?: string;
  /** Jobs this worker runs at the same time. Default 10. */
  concurrency?: number;
  /** Lease length on the database clock. Default 30 s. */
  leaseMs?: number;
  /** Wait between claim attempts when the queue is empty. Default 250 ms. */
  pollIntervalMs?: number;
  /** Retry delays after a failed attempt. Default 1 s doubling to 5 min. */
  backoff?: BackoffPolicy;
  logger?: Logger;
}

interface ActiveJob {
  job: Job;
  controller: AbortController;
  done: Promise<void>;
}

type Persisted<T> = { ok: true; value: T } | { ok: false };

export function defaultWorkerId(): string {
  return `${os.hostname()}:${process.pid}:${randomBytes(3).toString('hex')}`;
}

export class Worker {
  readonly id: string;
  private readonly pool: pg.Pool;
  private readonly handlers: HandlerMap;
  private readonly concurrency: number;
  private readonly leaseMs: number;
  private readonly pollIntervalMs: number;
  private readonly backoff: BackoffPolicy;
  private readonly logger: Logger;

  /** Keyed by "id:lease_version": one entry per claim, not per job. */
  private readonly active = new Map<string, ActiveJob>();
  private running = false;
  private loopDone: Promise<void> | null = null;
  private wakeLoop: (() => void) | null = null;

  constructor(opts: WorkerOptions) {
    this.id = opts.workerId ?? defaultWorkerId();
    this.pool = opts.pool;
    this.handlers = opts.handlers;
    this.concurrency = opts.concurrency ?? 10;
    this.leaseMs = opts.leaseMs ?? 30_000;
    this.pollIntervalMs = opts.pollIntervalMs ?? 250;
    this.backoff = opts.backoff ?? DEFAULT_BACKOFF;
    this.logger = (opts.logger ?? createLogger()).child({ worker: this.id });
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new RangeError('concurrency must be a positive integer');
    }
  }

  /** Number of jobs currently held by this worker. */
  get activeCount(): number {
    return this.active.size;
  }

  start(): void {
    if (this.loopDone) throw new Error('worker already started');
    this.running = true;
    this.loopDone = this.claimLoop();
    this.logger.info('worker started', { concurrency: this.concurrency, lease_ms: this.leaseMs });
  }

  /** Stops claiming new jobs and waits for the running ones to finish. */
  async stop(): Promise<void> {
    this.running = false;
    this.wake();
    await this.loopDone;
    await Promise.all([...this.active.values()].map((a) => a.done));
    this.logger.info('worker stopped');
  }

  private wake(): void {
    const w = this.wakeLoop;
    this.wakeLoop = null;
    w?.();
  }

  /** Sleeps up to `ms`, or less if wake() is called (a slot freed, or stop). */
  private pause(ms: number): Promise<void> {
    return new Promise((resolve) => {
      let timer: NodeJS.Timeout | undefined;
      const done = () => {
        clearTimeout(timer);
        if (this.wakeLoop === done) this.wakeLoop = null;
        resolve();
      };
      this.wakeLoop = done;
      timer = setTimeout(done, ms);
    });
  }

  private async claimLoop(): Promise<void> {
    let errorDelayMs = 0;
    while (this.running) {
      const free = this.concurrency - this.active.size;
      if (free <= 0) {
        // Every slot is busy. A finishing job calls wake(), so this returns
        // as soon as a slot frees; the timeout is only a safety net.
        await this.pause(this.pollIntervalMs);
        continue;
      }
      let jobs: Job[];
      try {
        // One job per claim for now. The claim is already committed when
        // claimJobs returns, so the handler never runs inside a transaction.
        jobs = await claimJobs(this.pool, { workerId: this.id, limit: 1, leaseMs: this.leaseMs });
        errorDelayMs = 0;
      } catch (err) {
        // Database unreachable or overloaded: back off instead of spinning.
        errorDelayMs = Math.min(5_000, errorDelayMs === 0 ? 100 : errorDelayMs * 2);
        this.logger.error('claim failed', { err: serializeError(err), retry_in_ms: errorDelayMs });
        await this.pause(errorDelayMs);
        continue;
      }
      for (const job of jobs) this.startJob(job);
      if (jobs.length === 0) {
        // Jitter keeps many idle workers from polling in lockstep.
        await this.pause(this.pollIntervalMs * (0.5 + Math.random()));
      }
    }
  }

  private startJob(job: Job): void {
    const key = `${job.id}:${job.lease_version}`;
    const controller = new AbortController();
    const done = this.execute(job, controller.signal)
      .catch((err: unknown) => {
        this.logger.error('job execution crashed', { job_id: job.id, err: serializeError(err) });
      })
      .finally(() => {
        this.active.delete(key);
        this.wake();
      });
    this.active.set(key, { job, controller, done });
  }

  private async execute(job: Job, signal: AbortSignal): Promise<void> {
    const log = this.logger.child({
      job_id: job.id,
      type: job.type,
      attempt: job.attempts,
      lease_version: job.lease_version,
    });
    const startedAt = performance.now();

    // Object.hasOwn: a job type such as "constructor" or "__proto__" must not
    // resolve to something inherited from Object.prototype.
    const handler = Object.hasOwn(this.handlers, job.type) ? this.handlers[job.type] : undefined;
    let error: unknown = null;
    let succeeded = false;
    if (!handler) {
      // Not DEAD immediately: a newer worker version may know this type, so
      // the job takes the normal retry path.
      error = new Error(`no handler registered for job type "${job.type}"`);
    } else {
      try {
        await handler({
          id: job.id,
          type: job.type,
          payload: job.payload,
          attempt: job.attempts,
          maxAttempts: job.max_attempts,
          signal,
          db: this.pool,
          logger: log,
        });
        succeeded = true;
      } catch (err) {
        error = err;
      }
    }

    const ref: LeaseRef = { id: job.id, leaseVersion: job.lease_version };
    const ms = Math.round(performance.now() - startedAt);
    if (succeeded) {
      const res = await this.persist(() => completeJob(this.pool, ref), log, 'complete');
      if (!res.ok) return;
      if (res.value) log.debug('job done', { ms });
      else log.warn('lease lost', { action: 'complete', ms });
    } else {
      const message = describeError(error);
      // job.attempts already counts this execution (the claim incremented
      // it), so it is the number of the attempt that just failed. failJob
      // ignores the delay when no attempts remain and the job goes DEAD.
      const retryDelayMs = computeBackoffMs(job.attempts, this.backoff);
      const res = await this.persist(() => failJob(this.pool, ref, message, retryDelayMs), log, 'fail');
      if (!res.ok) return;
      if (res.value === null) log.warn('lease lost', { action: 'fail', ms, error: message });
      else if (res.value === 'DEAD') log.warn('job dead', { ms, error: message, attempts: job.attempts });
      else log.info('job failed; will retry', { ms, error: message, retry_in_ms: retryDelayMs });
    }
  }

  /**
   * Retries a completion write that failed with a database error. Lease loss
   * is not an error (the write just matches no row), so it is never retried.
   * If every try fails the job stays RUNNING with our lease; once that expires
   * the job will be recovered and run again, which at-least-once allows.
   */
  private async persist<T>(write: () => Promise<T>, log: Logger, action: string): Promise<Persisted<T>> {
    const delays = [200, 400, 800];
    for (let i = 0; ; i++) {
      try {
        return { ok: true, value: await write() };
      } catch (err) {
        const delay = delays[i];
        if (delay === undefined) {
          log.error(`could not ${action} job; leaving it for lease recovery`, { err: serializeError(err) });
          return { ok: false };
        }
        log.warn(`${action} failed; retrying`, { err: serializeError(err), retry_in_ms: delay });
        await new Promise((r) => setTimeout(r, delay));
      }
    }
  }
}
