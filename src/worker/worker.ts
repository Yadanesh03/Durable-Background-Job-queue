import { randomBytes } from 'node:crypto';
import os from 'node:os';
import pg from 'pg';
import { createLogger, serializeError, type Logger } from '../log.ts';
import { computeBackoffMs, DEFAULT_BACKOFF, type BackoffPolicy } from '../queue/backoff.ts';
import { claimJobs } from '../queue/claim.ts';
import { completeJob, describeError, failJob, releaseJob, type LeaseRef } from '../queue/complete.ts';
import { extendLeases, leaseKey, recoverExpiredLeases } from '../queue/lease.ts';
import type { Job } from '../queue/types.ts';
import { LeaseDeadlineError, LeaseLostError, WorkerShutdownError } from './abort-reasons.ts';
import type { HandlerMap } from './handler.ts';

export interface WorkerOptions {
  /** Claims, completions and handler queries. */
  pool: pg.Pool;
  /**
   * Heartbeats and lease recovery. A separate connection keeps renewals from
   * queueing behind a burst of handler queries in `pool`, where a long wait
   * could cost a job its lease even though the worker is healthy. Defaults
   * to `pool`.
   */
  controlPool?: pg.Pool;
  handlers: HandlerMap;
  /** Defaults to host:pid:random, unique per worker instance. */
  workerId?: string;
  /** Jobs this worker runs at the same time. Default 10. */
  concurrency?: number;
  /**
   * Most jobs fetched by one claim query. Larger batches mean fewer round
   * trips; the worker still never claims more than it has free slots.
   * Default 10.
   */
  batchSize?: number;
  /** Lease length on the database clock. Default 30 s. */
  leaseMs?: number;
  /** How often leases are renewed. Default 10 s. */
  heartbeatIntervalMs?: number;
  /**
   * Local deadline = (moment the last successful claim/heartbeat was sent) +
   * leaseMs - this margin. Covers the time a handler needs to notice the
   * abort, and drift between the local and database clocks.
   * Default: 10% of the lease, at most 2 s.
   */
  leaseSafetyMarginMs?: number;
  /** How often expired leases are looked for. Default 5 s. */
  recoveryIntervalMs?: number;
  /** Wait between claim attempts when the queue is empty. Default 250 ms. */
  pollIntervalMs?: number;
  /** Retry delays after a failed attempt. Default 1 s doubling to 5 min. */
  backoff?: BackoffPolicy;
  /** How long shutdown waits for running jobs before aborting them. Default 25 s. */
  shutdownTimeoutMs?: number;
  /** After aborting, how long to wait for handlers to stop. Default 2 s. */
  abortGraceMs?: number;
  logger?: Logger;
}

/** What a claim's lease is doing, as far as this worker knows. */
type LeaseState =
  | 'held' // renewed in time; keep heartbeating
  | 'lost' // a heartbeat proved another claim owns the job
  | 'expired'; // the local deadline passed without a renewal

interface ActiveJob {
  key: string;
  job: Job;
  ref: LeaseRef;
  log: Logger;
  controller: AbortController;
  /** 'running' while the handler runs, 'finalizing' while its result is written. */
  phase: 'running' | 'finalizing';
  lease: LeaseState;
  /** performance.now() just before the last successful claim/heartbeat was sent. */
  renewedSentAt: number;
  /** performance.now() value at which the handler must be aborted. */
  deadline: number;
  deadlineTimer: NodeJS.Timeout | undefined;
  /** Shutdown already released the job while its handler ignored the abort. */
  abandoned: boolean;
  done: Promise<void>;
}

export interface WorkerStats {
  claimed: number;
  completed: number;
  failed: number;
  dead: number;
  released: number;
  leasesLost: number;
  deadlinesMissed: number;
  recovered: number;
}

type Persisted<T> = { ok: true; value: T } | { ok: false };

/**
 * Whether retrying the same statement can succeed later. Errors that are not
 * from PostgreSQL (waiting for a pool connection timed out, the connection
 * was reset or refused, the client-side query timeout fired) are about
 * reaching the database, so yes. Of PostgreSQL's own errors, only these
 * SQLSTATE classes are: 08 connection exception, 40 transaction rollback
 * (serialization failure, deadlock), 53 insufficient resources (e.g. too
 * many connections), 57 operator intervention (e.g. admin shutdown), 58
 * system error. Anything else (bad data, constraint, syntax) is permanent.
 */
export function isTransientDbError(err: unknown): boolean {
  if (!(err instanceof pg.DatabaseError)) return true;
  return ['08', '40', '53', '57', '58'].includes((err.code ?? '').slice(0, 2));
}

const RECOVERY_BATCH = 100;
/** Heartbeats are not awaited by the timer; this bounds how many overlap. */
const MAX_HEARTBEATS_IN_FLIGHT = 2;

export function defaultWorkerId(): string {
  return `${os.hostname()}:${process.pid}:${randomBytes(3).toString('hex')}`;
}

export class Worker {
  readonly id: string;
  readonly stats: WorkerStats = {
    claimed: 0,
    completed: 0,
    failed: 0,
    dead: 0,
    released: 0,
    leasesLost: 0,
    deadlinesMissed: 0,
    recovered: 0,
  };

  private readonly pool: pg.Pool;
  private readonly controlPool: pg.Pool;
  private readonly handlers: HandlerMap;
  private readonly concurrency: number;
  private readonly batchSize: number;
  private readonly leaseMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly safetyMarginMs: number;
  private readonly recoveryIntervalMs: number;
  private readonly pollIntervalMs: number;
  private readonly backoff: BackoffPolicy;
  private readonly shutdownTimeoutMs: number;
  private readonly abortGraceMs: number;
  private readonly logger: Logger;

  /** Keyed by "id:lease_version": one entry per claim, not per job. */
  private readonly active = new Map<string, ActiveJob>();
  private running = false;
  private claimLoopDone: Promise<void> | null = null;
  private claimLoopFinished = false;
  private wakeLoop: (() => void) | null = null;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private heartbeatsInFlight = 0;
  private recoveryTimer: NodeJS.Timeout | undefined;
  private recoveryEnabled = false;
  private shutdownPromise: Promise<void> | null = null;

  constructor(opts: WorkerOptions) {
    this.id = opts.workerId ?? defaultWorkerId();
    this.pool = opts.pool;
    this.controlPool = opts.controlPool ?? opts.pool;
    this.handlers = opts.handlers;
    this.concurrency = opts.concurrency ?? 10;
    this.batchSize = opts.batchSize ?? 10;
    this.leaseMs = opts.leaseMs ?? 30_000;
    this.heartbeatIntervalMs = opts.heartbeatIntervalMs ?? 10_000;
    this.safetyMarginMs = opts.leaseSafetyMarginMs ?? Math.min(2_000, Math.round(this.leaseMs / 10));
    this.recoveryIntervalMs = opts.recoveryIntervalMs ?? 5_000;
    this.pollIntervalMs = opts.pollIntervalMs ?? 250;
    this.backoff = opts.backoff ?? DEFAULT_BACKOFF;
    this.shutdownTimeoutMs = opts.shutdownTimeoutMs ?? 25_000;
    this.abortGraceMs = opts.abortGraceMs ?? 2_000;
    this.logger = (opts.logger ?? createLogger()).child({ worker: this.id });

    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new RangeError('concurrency must be a positive integer');
    }
    if (!Number.isInteger(this.batchSize) || this.batchSize < 1) {
      throw new RangeError('batchSize must be a positive integer');
    }
    // Two heartbeats must fit inside the usable part of the lease, so one
    // slow or failed heartbeat does not cost the job its lease: the next
    // one still arrives before the local deadline.
    const usable = this.leaseMs - this.safetyMarginMs;
    if (!(this.safetyMarginMs >= 0 && usable > 0 && this.heartbeatIntervalMs * 2 < usable)) {
      throw new RangeError(
        `heartbeatIntervalMs (${this.heartbeatIntervalMs}) must be less than half of ` +
          `leaseMs (${this.leaseMs}) minus leaseSafetyMarginMs (${this.safetyMarginMs})`,
      );
    }
  }

  /** Number of claims currently held by this worker. */
  get activeCount(): number {
    return this.active.size;
  }

  start(): void {
    if (this.claimLoopDone) throw new Error('worker already started');
    this.running = true;
    this.claimLoopDone = this.claimLoop().finally(() => {
      this.claimLoopFinished = true;
    });
    this.scheduleHeartbeat();
    this.recoveryEnabled = true;
    this.scheduleRecovery(0);
    this.logger.info('worker started', {
      concurrency: this.concurrency,
      batch_size: this.batchSize,
      lease_ms: this.leaseMs,
      heartbeat_ms: this.heartbeatIntervalMs,
      recovery_ms: this.recoveryIntervalMs,
    });
  }

  /** Same as shutdown() with the configured timeout. */
  stop(): Promise<void> {
    return this.shutdown();
  }

  /**
   * Graceful shutdown: stop claiming and recovering, let running jobs finish
   * for up to `timeoutMs`, then abort what is left and hand it back to the
   * queue. Safe to call more than once; every call returns the same promise.
   */
  shutdown(timeoutMs: number = this.shutdownTimeoutMs): Promise<void> {
    this.shutdownPromise ??= this.doShutdown(timeoutMs);
    return this.shutdownPromise;
  }

  private async doShutdown(timeoutMs: number): Promise<void> {
    this.logger.info('worker shutting down', { active: this.active.size, timeout_ms: timeoutMs });
    // 1. Stop taking work. Heartbeats keep running so the jobs we still hold
    //    keep their leases while they finish.
    this.running = false;
    this.wake();
    this.recoveryEnabled = false;
    clearTimeout(this.recoveryTimer);

    // 2. Wait for running jobs (and any claim already in flight, whose jobs
    //    will be started and must finish too).
    const finished = await this.waitUntil(() => this.claimLoopFinished && this.active.size === 0, timeoutMs);

    if (!finished) {
      // 3. Out of time: abort the handlers. They hand their jobs back via
      //    releaseJob() in execute(), which refunds the attempt.
      const running = [...this.active.values()].filter((e) => e.phase === 'running');
      this.logger.warn('shutdown timeout reached; aborting running jobs', { count: running.length });
      for (const e of running) e.controller.abort(new WorkerShutdownError());

      // 4. Handlers that ignore the signal: release their jobs ourselves so
      //    they do not wait for lease expiry. The handler may still be
      //    running, which at-least-once delivery allows; the process is
      //    about to exit anyway.
      const settled = await this.waitUntil(() => this.active.size === 0, this.abortGraceMs);
      if (!settled) {
        const stuck = [...this.active.values()].filter((e) => e.phase === 'running' && !e.abandoned);
        for (const e of stuck) {
          e.abandoned = true;
          clearTimeout(e.deadlineTimer);
          const res = await this.persist(() => releaseJob(this.pool, e.ref), e, 'release');
          if (res.ok && res.value) this.stats.released++;
          e.log.warn('handler ignored abort; job released anyway', { released: res.ok && res.value });
        }
      }
    }

    clearTimeout(this.heartbeatTimer);
    this.heartbeatTimer = undefined;
    for (const e of this.active.values()) clearTimeout(e.deadlineTimer);
    this.logger.info('worker stopped', { ...this.stats });
  }

  // ---------------------------------------------------------------- claiming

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

  private async waitUntil(condition: () => boolean, timeoutMs: number): Promise<boolean> {
    const end = performance.now() + timeoutMs;
    while (!condition()) {
      if (performance.now() >= end) return false;
      await new Promise((r) => setTimeout(r, Math.min(20, Math.max(1, end - performance.now()))));
    }
    return true;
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
      // Never claim more than there are free slots: a claimed job's lease
      // is already running, so a job that had to wait here for a slot would
      // burn its lease (and block other workers from it) while doing
      // nothing. `free` is read before the await, and only this loop adds
      // jobs, so while the claim is in flight free slots can only grow.
      // Every job returned therefore starts at once.
      const limit = Math.min(this.batchSize, free);
      // Read the clock BEFORE sending the claim. The database starts the
      // lease at its now(), which is no earlier than this moment, so a
      // deadline measured from here can only be early, never late.
      const sentAt = performance.now();
      try {
        // The claim is already committed when claimJobs returns, so the
        // handler never runs inside a transaction.
        jobs = await claimJobs(this.pool, { workerId: this.id, limit, leaseMs: this.leaseMs });
        errorDelayMs = 0;
      } catch (err) {
        // Database unreachable or overloaded: back off instead of spinning.
        errorDelayMs = Math.min(5_000, errorDelayMs === 0 ? 100 : errorDelayMs * 2);
        this.logger.error('claim failed', { err: serializeError(err), retry_in_ms: errorDelayMs });
        await this.pause(errorDelayMs);
        continue;
      }
      // Jobs claimed by a request that was in flight when shutdown began are
      // started anyway: they are ours now, and shutdown waits for them.
      if (jobs.length > 0) this.logger.debug('claimed jobs', { count: jobs.length, requested: limit });
      for (const job of jobs) this.startJob(job, sentAt);
      if (jobs.length === 0) {
        // Jitter keeps many idle workers from polling in lockstep.
        await this.pause(this.pollIntervalMs * (0.5 + Math.random()));
      }
    }
  }

  private startJob(job: Job, claimSentAt: number): void {
    this.stats.claimed++;
    const key = leaseKey(job.id, job.lease_version);
    const entry: ActiveJob = {
      key,
      job,
      ref: { id: job.id, leaseVersion: job.lease_version },
      log: this.logger.child({ job_id: job.id, type: job.type, attempt: job.attempts, lease_version: job.lease_version }),
      controller: new AbortController(),
      phase: 'running',
      lease: 'held',
      renewedSentAt: Number.NEGATIVE_INFINITY,
      deadline: 0,
      deadlineTimer: undefined,
      abandoned: false,
      done: Promise.resolve(),
    };
    this.renewLease(entry, claimSentAt);
    this.active.set(key, entry);
    entry.done = this.execute(entry)
      .catch((err: unknown) => {
        entry.log.error('job execution crashed', { err: serializeError(err) });
      })
      .finally(() => {
        clearTimeout(entry.deadlineTimer);
        this.active.delete(key);
        this.wake();
      });
  }

  // ----------------------------------------------------- leases and deadline

  /**
   * Records a successful renewal whose request was sent at `sentAt`, and
   * (re)arms the local deadline. Results can arrive out of order when
   * heartbeats overlap, so an older one never moves the deadline back.
   */
  private renewLease(entry: ActiveJob, sentAt: number): void {
    if (entry.lease !== 'held' || sentAt <= entry.renewedSentAt) return;
    entry.renewedSentAt = sentAt;
    entry.deadline = sentAt + this.leaseMs - this.safetyMarginMs;
    clearTimeout(entry.deadlineTimer);
    // Node timers run on the monotonic clock, as does performance.now(), so
    // wall-clock jumps (NTP, DST, a user changing the time) cannot move it.
    entry.deadlineTimer = setTimeout(() => this.onDeadline(entry), Math.max(0, entry.deadline - performance.now()));
  }

  private onDeadline(entry: ActiveJob): void {
    if (entry.lease !== 'held' || entry.abandoned) return;
    const now = performance.now();
    if (now < entry.deadline) {
      // A renewal moved the deadline after this timer was set.
      entry.deadlineTimer = setTimeout(() => this.onDeadline(entry), entry.deadline - now);
      return;
    }
    entry.lease = 'expired';
    this.stats.deadlinesMissed++;
    const msSince = Math.round(now - entry.renewedSentAt);
    if (entry.phase === 'running') {
      entry.log.warn('lease deadline passed; aborting handler', { ms_since_renewal_sent: msSince });
      entry.controller.abort(new LeaseDeadlineError(entry.job.id, msSince));
    } else {
      // The handler already finished; its result is being written, and that
      // write is fenced, so there is nothing to abort.
      entry.log.warn('lease deadline passed while saving the result', { ms_since_renewal_sent: msSince });
    }
  }

  private scheduleHeartbeat(): void {
    // Fixed cadence, not "interval after the previous one finished": a
    // heartbeat stuck on a dead connection must not delay the next one.
    this.heartbeatTimer = setTimeout(() => {
      this.scheduleHeartbeat();
      if (this.heartbeatsInFlight >= MAX_HEARTBEATS_IN_FLIGHT) {
        this.logger.warn('heartbeat skipped: previous heartbeats still in flight', { in_flight: this.heartbeatsInFlight });
        return;
      }
      void this.heartbeat();
    }, this.heartbeatIntervalMs);
  }

  /** Renews every lease still held; aborts handlers whose lease is gone. */
  private async heartbeat(): Promise<void> {
    const entries = [...this.active.values()].filter((e) => e.lease === 'held' && !e.abandoned);
    if (entries.length === 0) return;
    this.heartbeatsInFlight++;
    const sentAt = performance.now();
    let renewed: Set<string>;
    try {
      renewed = await extendLeases(this.controlPool, entries.map((e) => e.ref), this.leaseMs);
    } catch (err) {
      // Deadlines are untouched, so if this keeps failing each handler is
      // aborted when its own deadline passes.
      this.logger.warn('heartbeat failed', { err: serializeError(err), jobs: entries.length });
      return;
    } finally {
      this.heartbeatsInFlight--;
    }
    for (const e of entries) {
      if (renewed.has(e.key)) {
        this.renewLease(e, sentAt);
      } else if (e.lease === 'held' && e.phase === 'running') {
        // Recovered or re-claimed elsewhere. Stop now: any further work is
        // wasted, and the job's next owner may already be running it.
        e.lease = 'lost';
        clearTimeout(e.deadlineTimer);
        this.stats.leasesLost++;
        e.log.warn('lease lost', { action: 'heartbeat' });
        e.controller.abort(new LeaseLostError(e.job.id));
      }
      // A 'finalizing' job that was not renewed most likely just completed
      // (its row is DONE now). Its fenced write reports the outcome.
    }
  }

  // ---------------------------------------------------------------- recovery

  private scheduleRecovery(delayMs: number): void {
    if (!this.recoveryEnabled) return;
    this.recoveryTimer = setTimeout(async () => {
      try {
        await this.recoverOnce();
      } catch (err) {
        this.logger.warn('lease recovery failed', { err: serializeError(err) });
      }
      // Jitter so many workers do not all scan at the same instant.
      this.scheduleRecovery(this.recoveryIntervalMs * (0.8 + 0.4 * Math.random()));
    }, delayMs);
  }

  /** Recovers every expired lease, in batches. Returns how many. */
  async recoverOnce(): Promise<number> {
    let total = 0;
    for (;;) {
      const recovered = await recoverExpiredLeases(this.controlPool, RECOVERY_BATCH);
      for (const r of recovered) {
        this.logger.warn('lease recovered', {
          job_id: r.id,
          previous_owner: r.previousOwner,
          lease_version: r.leaseVersion,
          new_status: r.status,
        });
      }
      total += recovered.length;
      this.stats.recovered += recovered.length;
      if (recovered.length < RECOVERY_BATCH || !this.recoveryEnabled) return total;
    }
  }

  // --------------------------------------------------------------- execution

  private async execute(entry: ActiveJob): Promise<void> {
    const { job, log, controller } = entry;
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
          signal: controller.signal,
          db: this.pool,
          logger: log,
        });
        succeeded = true;
      } catch (err) {
        error = err;
      }
    }
    entry.phase = 'finalizing';
    const ms = Math.round(performance.now() - startedAt);

    if (entry.abandoned) return; // shutdown released it already
    if (entry.lease === 'lost') {
      // A heartbeat proved someone else owns the job: any write would be
      // fenced out anyway, so do not even try.
      log.info('handler settled after its lease was lost; result discarded', { ms, succeeded });
      return;
    }

    // From here on every write is fenced on lease_version. That includes the
    // 'expired' case (deadline passed while the database was unreachable):
    // if the lease is in fact still ours the write lands; if the job was
    // recovered meanwhile it changes nothing and we log "lease lost".
    const ref = entry.ref;
    const reason: unknown = controller.signal.aborted ? controller.signal.reason : undefined;

    if (succeeded) {
      const res = await this.persist(() => completeJob(this.pool, ref), entry, 'complete');
      if (!res.ok) return;
      if (res.value) {
        this.stats.completed++;
        log.debug('job done', { ms });
      } else {
        this.stats.leasesLost++;
        log.warn('lease lost', { action: 'complete', ms });
      }
      return;
    }

    if (reason instanceof WorkerShutdownError) {
      const res = await this.persist(() => releaseJob(this.pool, ref), entry, 'release');
      if (!res.ok) return;
      if (res.value) {
        this.stats.released++;
        log.info('job released for another worker (shutdown)', { ms });
      } else {
        this.stats.leasesLost++;
        log.warn('lease lost', { action: 'release', ms });
      }
      return;
    }

    // Prefer the abort reason: "LeaseDeadlineError: ..." says more than the
    // generic AbortError the handler rethrew.
    const message = describeError(reason ?? error);
    // job.attempts already counts this execution (the claim incremented
    // it), so it is the number of the attempt that just failed. failJob
    // ignores the delay when no attempts remain and the job goes DEAD.
    const retryDelayMs = computeBackoffMs(job.attempts, this.backoff);
    const res = await this.persist(() => failJob(this.pool, ref, message, retryDelayMs), entry, 'fail');
    if (!res.ok) return;
    if (res.value === null) {
      this.stats.leasesLost++;
      log.warn('lease lost', { action: 'fail', ms, error: message });
    } else if (res.value === 'DEAD') {
      this.stats.dead++;
      log.warn('job dead', { ms, error: message, attempts: job.attempts });
    } else {
      this.stats.failed++;
      log.info('job failed; will retry', { ms, error: message, retry_in_ms: retryDelayMs });
    }
  }

  /**
   * Writes a job's result, retrying on database errors. Lease loss is not
   * an error (the fenced write just matches no row), so it is never retried.
   *
   * How long to keep trying is tied to the lease, not to a fixed count.
   * Giving up leaves the job RUNNING until its lease expires, and then
   * another worker runs it again: a repeat execution. So while heartbeats
   * still renew the lease, keep trying. Heartbeats use their own connection,
   * so a pool that is merely congested (more finished jobs than connections,
   * "timeout exceeded when trying to connect" while queueing for one) does
   * not stop them, and the write gets through once the queue drains. If the
   * database is really unreachable, heartbeats fail too, the local deadline
   * passes (lease 'expired'), and we stop: from then on another worker may
   * own the job, which is exactly when lease recovery should take over.
   * Only transient errors earn the longer retry: a permanent one (say, a
   * constraint violation) would fail the same way every time, and retrying
   * it for as long as heartbeats succeed would keep the job RUNNING forever.
   * The first few retries happen regardless, as before.
   */
  private async persist<T>(write: () => Promise<T>, entry: ActiveJob, action: string): Promise<Persisted<T>> {
    const log = entry.log;
    const MIN_TRIES = 3;
    for (let i = 0; ; i++) {
      try {
        return { ok: true, value: await write() };
      } catch (err) {
        const leaseStillOurs = entry.lease === 'held' && !entry.abandoned;
        if (i >= MIN_TRIES && !(leaseStillOurs && isTransientDbError(err))) {
          log.error(`could not ${action} job; leaving it for lease recovery`, {
            err: serializeError(err),
            tries: i + 1,
            lease: entry.abandoned ? 'abandoned' : entry.lease,
          });
          return { ok: false };
        }
        const delay = Math.min(2_000, 200 * 2 ** i);
        log.warn(`${action} failed; retrying`, { err: serializeError(err), retry_in_ms: delay, try: i + 1 });
        await new Promise((r) => setTimeout(r, delay));
      }
    }
  }
}
