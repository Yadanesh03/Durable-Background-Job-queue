import type { Queryable } from '../db/pool.ts';
import type { LeaseRef } from './complete.ts';

/** Identifies one claim: "id:lease_version". */
export function leaseKey(id: string, leaseVersion: number): string {
  return `${id}:${leaseVersion}`;
}

/**
 * Heartbeat: pushes lease_expires_at to now() + leaseMs (database clock) for
 * every claim in `refs` that this worker still holds. Returns the keys of
 * the claims that were renewed; any claim missing from the result is lost.
 *
 * A claim is renewed only if all of these hold:
 *  - lease_version matches: nobody re-claimed the job since (fencing);
 *  - status is RUNNING: it was not recovered, completed or failed;
 *  - the lease has not yet expired on the database clock. Once expired, a
 *    lease belongs to recovery even if recovery has not run yet. Without
 *    this rule a stalled worker could wake up and revive a lease that
 *    everyone else already treats as dead.
 *
 * One statement for all of a worker's jobs. Deadlocks are not possible: the
 * only other multi-row writers are claim (READY rows only) and recovery
 * (SKIP LOCKED, so it never waits), and two heartbeats never match the same
 * row because a (id, lease_version) pair belongs to exactly one claim.
 */
export async function extendLeases(db: Queryable, refs: readonly LeaseRef[], leaseMs: number): Promise<Set<string>> {
  if (refs.length === 0) return new Set();
  const { rows } = await db.query<{ id: string; lease_version: number }>(
    `UPDATE jobs AS j
     SET lease_expires_at = now() + $3::double precision * interval '1 millisecond'
     FROM unnest($1::bigint[], $2::int[]) AS h(id, lease_version)
     WHERE j.id = h.id
       AND j.lease_version = h.lease_version
       AND j.status = 'RUNNING'
       AND j.lease_expires_at > now()
     RETURNING j.id, j.lease_version`,
    [refs.map((r) => r.id), refs.map((r) => r.leaseVersion), leaseMs],
  );
  return new Set(rows.map((r) => leaseKey(r.id, r.lease_version)));
}

export interface RecoveredJob {
  id: string;
  status: 'READY' | 'DEAD';
  /** The worker that held the expired lease. */
  previousOwner: string;
  /** Version of the expired claim (the next claim will get +1). */
  leaseVersion: number;
}

/*
 * Recovery: RUNNING jobs whose lease has expired go back to READY, or to
 * DEAD if that claim was their last attempt (the claim already counted it).
 *
 * Safe with any number of workers running it at once: FOR UPDATE SKIP
 * LOCKED means two recoverers never lock the same row, so each expired job
 * is recovered exactly once, and a recoverer never waits on a row that a
 * worker is completing or heartbeating right now; it skips it and looks
 * again next round.
 *
 * MATERIALIZED for the same reason as in the claim: the CTE must run once,
 * as written, so LIMIT bounds the rows locked and updated.
 *
 * lease_version is not changed. The job is no longer RUNNING, so the old
 * owner's writes already fail their "status = 'RUNNING'" check; the next
 * claim then increments the version, so they keep failing after the job is
 * RUNNING again.
 *
 * run_at and sort_at are kept: the job was due when it was claimed, and its
 * old sort_at puts it back near the front of the queue, which is fair for a
 * job that already waited once.
 */
const RECOVER_SQL = `
WITH expired AS MATERIALIZED (
  SELECT id, locked_by
  FROM jobs
  WHERE status = 'RUNNING'
    AND lease_expires_at < now()
  ORDER BY lease_expires_at
  LIMIT $1
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET status           = CASE WHEN j.attempts >= j.max_attempts THEN 'DEAD' ELSE 'READY' END,
    finished_at      = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
    last_error       = format('lease expired: worker %s stopped renewing it (crashed, stalled or lost its database connection)', expired.locked_by),
    locked_by        = NULL,
    lease_expires_at = NULL
FROM expired
WHERE j.id = expired.id
  AND j.status = 'RUNNING'
  AND j.lease_expires_at < now()
RETURNING j.id, j.status, expired.locked_by AS previous_owner, j.lease_version`;

/** Recovers up to `limit` expired leases. Call again while it returns `limit` rows. */
export async function recoverExpiredLeases(db: Queryable, limit = 100): Promise<RecoveredJob[]> {
  const { rows } = await db.query<{ id: string; status: 'READY' | 'DEAD'; previous_owner: string; lease_version: number }>(
    RECOVER_SQL,
    [limit],
  );
  return rows.map((r) => ({ id: r.id, status: r.status, previousOwner: r.previous_owner, leaseVersion: r.lease_version }));
}
