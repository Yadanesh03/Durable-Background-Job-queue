import type { Queryable } from '../db/pool.ts';
import { jobColumns, type Job } from './types.ts';

export interface ClaimOptions {
  /** Written to locked_by, for humans and logs. Fencing uses lease_version. */
  workerId: string;
  /** Maximum number of jobs to claim. */
  limit: number;
  /** Lease length. The lease is measured on the database clock. */
  leaseMs: number;
}

/*
 * One statement, run on its own (autocommit) at READ COMMITTED, so the claim
 * is committed the moment it returns: before any handler starts.
 *
 * Why not keep a transaction open while the handler runs? An open transaction
 * holds its row locks and its connection for the whole job (a pool of 4
 * connections would cap a worker at 4 running jobs), and it pins the xmin
 * horizon, so VACUUM cannot clean any dead rows in the database until it ends.
 * A lease is a lock that lives in the row itself and costs nothing while held.
 *
 * Why MATERIALIZED? It forces the CTE to run exactly once, as its own step.
 * Written as "UPDATE ... WHERE id IN (SELECT ... LIMIT n FOR UPDATE SKIP
 * LOCKED)", the planner is free to turn the subquery into a join and
 * re-evaluate it, which can lock and update more than n rows.
 *
 * Why FOR UPDATE SKIP LOCKED? Concurrent claimers each lock the first rows
 * nobody else has locked, instead of queueing behind one another on the same
 * row. Two claimers can never both lock one row, so they can never both get
 * it.
 *
 * Why READ COMMITTED? If a row changed after our snapshot was taken (say a
 * concurrent cancel committed), locking it makes PostgreSQL re-check the WHERE
 * clause against the newest row version, and the row is dropped if it no
 * longer qualifies. Under REPEATABLE READ the same situation is a
 * serialization error instead.
 *
 * "sort_at <= now()" is implied by "run_at <= now()" (sort_at is never later
 * than run_at), but stating it lets the scan of jobs_ready_sort_idx stop at
 * the first future sort_at instead of reading the whole READY range.
 *
 * The UPDATE also re-checks status = 'READY'. The row lock already guarantees
 * it; the extra condition costs nothing and keeps the statement correct on its
 * own if the CTE is ever edited.
 */
export const CLAIM_SQL = `
WITH picked AS MATERIALIZED (
  SELECT id
  FROM jobs
  WHERE status = 'READY'
    AND sort_at <= now()
    AND run_at <= now()
  ORDER BY sort_at, id
  LIMIT $2
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET status           = 'RUNNING',
    locked_by        = $1,
    lease_expires_at = now() + $3::double precision * interval '1 millisecond',
    attempts         = j.attempts + 1,
    -- New fencing token for this claim. Anything still holding the previous
    -- value (a worker that stalled and lost its lease) is now locked out.
    lease_version    = j.lease_version + 1,
    started_at       = now()
FROM picked
WHERE j.id = picked.id
  AND j.status = 'READY'
RETURNING ${jobColumns('j')}`;

export async function claimJobs(db: Queryable, opts: ClaimOptions): Promise<Job[]> {
  if (opts.limit < 1) return [];
  const { rows } = await db.query<Job>(CLAIM_SQL, [opts.workerId, opts.limit, opts.leaseMs]);
  // RETURNING has no guaranteed order; restore queue order for the caller.
  return rows.sort(
    (a, b) => a.sort_at.getTime() - b.sort_at.getTime() || Number(BigInt(a.id) - BigInt(b.id)),
  );
}
