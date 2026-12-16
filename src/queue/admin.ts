import type { Queryable } from '../db/pool.ts';
import { JOB_COLUMNS, type Job, type JobStatus } from './types.ts';

export async function findJob(db: Queryable, id: string): Promise<Job | null> {
  const { rows } = await db.query<Job>(`SELECT ${JOB_COLUMNS} FROM jobs WHERE id = $1`, [id]);
  return rows[0] ?? null;
}

export interface ListFilter {
  status?: JobStatus | undefined;
  type?: string | undefined;
  /** Return jobs with an id lower than this (the previous page's next_cursor). */
  cursor?: string | undefined;
  limit: number;
}

/**
 * Newest first, with keyset pagination on id. Unlike OFFSET, a keyset page
 * costs the same however deep you go, and jobs added meanwhile do not shift
 * later pages (no duplicates, no gaps).
 */
export async function listJobs(db: Queryable, f: ListFilter): Promise<{ jobs: Job[]; nextCursor: string | null }> {
  const { rows } = await db.query<Job>(
    `SELECT ${JOB_COLUMNS} FROM jobs
     WHERE ($1::text IS NULL OR status = $1)
       AND ($2::text IS NULL OR type = $2)
       AND ($3::bigint IS NULL OR id < $3)
     ORDER BY id DESC
     LIMIT $4`,
    // One extra row tells us whether another page exists.
    [f.status ?? null, f.type ?? null, f.cursor ?? null, f.limit + 1],
  );
  const hasMore = rows.length > f.limit;
  const jobs = hasMore ? rows.slice(0, f.limit) : rows;
  return { jobs, nextCursor: hasMore ? jobs[jobs.length - 1]!.id : null };
}

export type StateChange =
  | { ok: true; job: Job }
  | { ok: false; reason: 'not_found' }
  | { ok: false; reason: 'invalid_state'; status: JobStatus };

/**
 * Explains why a guarded UPDATE matched no row. Run as its own statement,
 * so it sees the state that won: e.g. RUNNING if a claim beat the cancel.
 */
async function whyNot(db: Queryable, id: string): Promise<StateChange> {
  const { rows } = await db.query<{ status: JobStatus }>('SELECT status FROM jobs WHERE id = $1', [id]);
  const row = rows[0];
  return row ? { ok: false, reason: 'invalid_state', status: row.status } : { ok: false, reason: 'not_found' };
}

/*
 * Cancel races claim safely without any extra locking. Both are single
 * UPDATEs on the same row, and PostgreSQL serializes them with the row lock:
 *  - claim first: its CTE holds the row lock; cancel waits, then re-checks
 *    "status = 'READY'" against the committed row, sees RUNNING, matches
 *    nothing, and the API answers 409.
 *  - cancel first: claim's FOR UPDATE SKIP LOCKED skips the locked row, and
 *    after cancel commits the row is no longer READY.
 * Exactly one of them wins. A RUNNING job cannot be cancelled: the handler
 * may already have caused side effects, and there is no way to take them back.
 */
export async function cancelJob(db: Queryable, id: string): Promise<StateChange> {
  const { rows } = await db.query<Job>(
    `UPDATE jobs SET status = 'CANCELLED', finished_at = now()
     WHERE id = $1 AND status = 'READY'
     RETURNING ${JOB_COLUMNS}`,
    [id],
  );
  return rows[0] ? { ok: true, job: rows[0] } : whyNot(db, id);
}

/**
 * Gives a DEAD job a fresh set of attempts, due now. attempts must go back
 * to 0: a READY job needs an attempt left (CHECK jobs_ready_has_attempts_left).
 * last_error is kept so the reason it died stays visible until it runs again.
 * lease_version is kept; the next claim increments it as usual.
 */
export async function retryDeadJob(db: Queryable, id: string): Promise<StateChange> {
  const { rows } = await db.query<Job>(
    `UPDATE jobs
     SET status = 'READY',
         attempts = 0,
         run_at = now(),
         sort_at = now() - make_interval(mins => priority),
         finished_at = NULL
     WHERE id = $1 AND status = 'DEAD'
     RETURNING ${JOB_COLUMNS}`,
    [id],
  );
  return rows[0] ? { ok: true, job: rows[0] } : whyNot(db, id);
}

export interface Stats {
  counts: Record<JobStatus, number>;
  /** READY jobs whose run_at has passed: the actual backlog. */
  ready_due: number;
  /** READY jobs scheduled for later (delays and retry backoff). */
  ready_scheduled: number;
  throughput: {
    done_last_10s: number;
    done_last_60s: number;
    jobs_per_sec_10s: number;
    jobs_per_sec_60s: number;
  };
  oldest_waiting: {
    id: string;
    type: string;
    priority: number;
    run_at: Date;
    waiting_seconds: number;
  } | null;
  /** The database clock the numbers were computed against. */
  as_of: Date;
}

/**
 * One scan of the table for all counters. That is exact and fine for
 * hundreds of thousands of rows, but it is O(table size): on a very large
 * table, purge or archive finished jobs (see README, limitations).
 * Throughput counts DONE jobs only, by finished_at on the database clock.
 */
export async function getStats(db: Queryable): Promise<Stats> {
  const { rows } = await db.query<Record<string, string | Date>>(
    `SELECT
       count(*) FILTER (WHERE status = 'READY')     AS ready,
       count(*) FILTER (WHERE status = 'RUNNING')   AS running,
       count(*) FILTER (WHERE status = 'DONE')      AS done,
       count(*) FILTER (WHERE status = 'DEAD')      AS dead,
       count(*) FILTER (WHERE status = 'CANCELLED') AS cancelled,
       count(*) FILTER (WHERE status = 'READY' AND run_at <= now()) AS ready_due,
       count(*) FILTER (WHERE status = 'DONE' AND finished_at > now() - interval '10 seconds') AS done_10s,
       count(*) FILTER (WHERE status = 'DONE' AND finished_at > now() - interval '60 seconds') AS done_60s,
       now() AS as_of
     FROM jobs`,
  );
  const r = rows[0]!;
  const n = (k: string) => Number(r[k]);
  const oldest = await db.query<{ id: string; type: string; priority: number; run_at: Date; waiting_seconds: number }>(
    `SELECT id, type, priority, run_at, extract(epoch FROM now() - run_at)::float8 AS waiting_seconds
     FROM jobs
     WHERE status = 'READY' AND run_at <= now()
     ORDER BY run_at, id
     LIMIT 1`,
  );
  return {
    counts: { READY: n('ready'), RUNNING: n('running'), DONE: n('done'), DEAD: n('dead'), CANCELLED: n('cancelled') },
    ready_due: n('ready_due'),
    ready_scheduled: n('ready') - n('ready_due'),
    throughput: {
      done_last_10s: n('done_10s'),
      done_last_60s: n('done_60s'),
      jobs_per_sec_10s: Math.round((n('done_10s') / 10) * 100) / 100,
      jobs_per_sec_60s: Math.round((n('done_60s') / 60) * 100) / 100,
    },
    oldest_waiting: oldest.rows[0] ?? null,
    as_of: r.as_of as Date,
  };
}
