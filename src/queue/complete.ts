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
 * Records a failed attempt. The job goes back to READY if it has attempts
 * left (attempts was already incremented by the claim), otherwise to DEAD.
 * Returns the new status, or null if the lease was lost.
 *
 * The retry is due immediately; backoff is added in the next phase.
 */
export async function failJob(db: Queryable, ref: LeaseRef, error: string): Promise<FailOutcome | null> {
  const { rows } = await db.query<{ status: FailOutcome }>(
    `UPDATE jobs
     SET status = CASE WHEN attempts >= max_attempts THEN 'DEAD' ELSE 'READY' END,
         finished_at = CASE WHEN attempts >= max_attempts THEN now() END,
         run_at = now(),
         sort_at = now() - make_interval(mins => priority),
         last_error = $3,
         locked_by = NULL,
         lease_expires_at = NULL
     WHERE id = $1
       AND status = 'RUNNING'
       AND lease_version = $2
     RETURNING status`,
    [ref.id, ref.leaseVersion, error],
  );
  return rows[0]?.status ?? null;
}
