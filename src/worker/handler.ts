import type pg from 'pg';
import type { Logger } from '../log.ts';

/**
 * What a handler gets for one execution of one job.
 *
 * Delivery is AT-LEAST-ONCE. A handler can run more than once for the same
 * job: a worker may crash after the side effect but before recording DONE,
 * or stall past its lease while another worker re-runs the job. Handlers must
 * therefore be safe to repeat, typically by keying their side effect on `id`
 * (see send_email in demo-handlers.ts).
 */
export interface JobContext {
  /** Stable across retries: use it as the idempotency key for side effects. */
  id: string;
  type: string;
  payload: unknown;
  /** 1 on the first execution, 2 on the first retry, ... */
  attempt: number;
  maxAttempts: number;
  /**
   * Aborted when this worker must stop working on the job: its lease was lost
   * or is about to expire, or the worker is shutting down. Pass it to
   * anything that accepts a signal and stop promptly when it fires.
   */
  signal: AbortSignal;
  /** The worker's pool, for handlers that write to the database. */
  db: pg.Pool;
  logger: Logger;
}

/** Resolve to succeed. Throw (or reject) to fail the attempt. */
export type JobHandler = (ctx: JobContext) => Promise<void>;

export type HandlerMap = Readonly<Record<string, JobHandler>>;
