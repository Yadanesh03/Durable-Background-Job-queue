import type { Queryable } from '../db/pool.ts';

/** Identifies one claim of one job: the id plus the fencing token it was given. */
export interface LeaseRef {
  id: string;
  leaseVersion: number;
}

/*
 * Fencing. Every write a worker makes after claiming is conditional on
 *   status = 'RUNNING' AND lease_version = <the version my claim returned>.
 *
 * status alone is not enough. Picture worker A claiming a job (version 1),
 * then stalling (a GC pause, a frozen laptop) past its lease. Recovery makes
 * the job READY, worker B claims it (version 2), and the job is RUNNING again.
 * When A wakes up, "status = 'RUNNING'" is true, so A would overwrite B's
 * run. Each claim increments lease_version, so A's version 1 no longer
 * matches and A's write changes nothing.
 *
 * locked_by is not checked: it is a label, and the same worker id could in
 * principle claim the same job twice (claim, lose it, claim it again). The
 * version is unique per claim, so it alone identifies the claim.
 *
 * When no row matches, the functions return false/null and change nothing.
 * The caller logs "lease lost". It must not retry or "fix" the row: someone
 * else owns it now.
 */

/** Marks the job DONE. Returns false if the lease was lost. */
export async function completeJob(db: Queryable, ref: LeaseRef): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE jobs
     SET status = 'DONE',
         finished_at = now(),
         locked_by = NULL,
         lease_expires_at = NULL
     WHERE id = $1
       AND status = 'RUNNING'
       AND lease_version = $2`,
    [ref.id, ref.leaseVersion],
  );
  return rowCount === 1;
}

export type FailOutcome = 'READY' | 'DEAD';

/** Longest error text stored in last_error. */
export const MAX_ERROR_LENGTH = 2000;

export function describeError(err: unknown): string {
  const text = err instanceof Error ? `${err.name}: ${err.message}` : `Error: ${String(err)}`;
  return text.length > MAX_ERROR_LENGTH ? text.slice(0, MAX_ERROR_LENGTH - 1) + '…' : text;
}

/**
 * Hands a job back to the queue without counting the attempt: used when a
 * worker shuts down and has to abort a job that was not finished in time.
 * The interruption is the worker's doing, not the job's, so the attempt the
 * claim counted is refunded; otherwise a job could go DEAD just because it
 * happened to be running during a few deploys. run_at and sort_at are kept,
 * so the job is due at once and near the front of the queue.
 *
 * Fenced like complete and fail. Returns false if the lease was lost.
 */
export async function releaseJob(db: Queryable, ref: LeaseRef): Promise<boolean> {
  const { rowCount } = await db.query(
    `UPDATE jobs
     SET status = 'READY',
         attempts = attempts - 1,
         locked_by = NULL,
         lease_expires_at = NULL
     WHERE id = $1
       AND status = 'RUNNING'
       AND lease_version = $2`,
    [ref.id, ref.leaseVersion],
  );
  return rowCount === 1;
}

/**
 * Records a failed attempt. Returns the new status, or null if the lease was
 * lost.
 *
 * - Attempts left (attempts < max_attempts): back to READY, due
 *   `retryDelayMs` from now on the database clock (see backoff.ts). sort_at
 *   is recalculated from the new run_at, so a retry queues behind work that
 *   was already waiting, keeping its priority head start.
 * - No attempts left: DEAD, with finished_at set. run_at and sort_at are left
 *   as they were; a DEAD job is never scheduled.
 *
 * attempts itself is not changed here: the claim already counted this
 * attempt. That is also why a worker that crashes mid-job still uses up an
 * attempt, which is what eventually stops a job that crashes its worker
 * every time.
 */
export async function failJob(
  db: Queryable,
  ref: LeaseRef,
  error: string,
  retryDelayMs: number,
): Promise<FailOutcome | null> {
  if (!Number.isFinite(retryDelayMs) || retryDelayMs < 0) {
    throw new RangeError(`retryDelayMs must be a finite number >= 0, got ${retryDelayMs}`);
  }
  const { rows } = await db.query<{ status: FailOutcome }>(
    `UPDATE jobs AS j
     SET status      = CASE WHEN j.attempts >= j.max_attempts THEN 'DEAD' ELSE 'READY' END,
         finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
         run_at      = CASE WHEN j.attempts >= j.max_attempts THEN j.run_at
                            ELSE r.next_run_at END,
         sort_at     = CASE WHEN j.attempts >= j.max_attempts THEN j.sort_at
                            ELSE r.next_run_at - make_interval(mins => j.priority) END,
         last_error  = $3,
         locked_by   = NULL,
         lease_expires_at = NULL
     FROM (SELECT now() + $4::double precision * interval '1 millisecond' AS next_run_at) AS r
     WHERE j.id = $1
       AND j.status = 'RUNNING'
       AND j.lease_version = $2
     RETURNING j.status`,
    [ref.id, ref.leaseVersion, error, retryDelayMs],
  );
  return rows[0]?.status ?? null;
}
