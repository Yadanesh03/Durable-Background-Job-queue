import type { Queryable } from '../db/pool.ts';
import { JOB_COLUMNS, type Job } from './types.ts';

export interface EnqueueInput {
  type: string;
  payload?: unknown;
  /** 0-9, 9 is most urgent. Default 0. */
  priority?: number;
  /** Default 5. */
  maxAttempts?: number;
  /** Absolute earliest run time. Mutually exclusive with delayMs. */
  runAt?: Date;
  /** Run no earlier than this many ms from now (database clock). */
  delayMs?: number;
  idempotencyKey?: string | null;
}

export interface EnqueueResult {
  job: Job;
  /** false when an existing job with the same idempotency key was returned. */
  created: boolean;
}

/** Same idempotency key, but the request differs from the one stored. */
export class IdempotencyConflictError extends Error {
  readonly existing: Job;
  constructor(existing: Job) {
    super(`idempotency key ${JSON.stringify(existing.idempotency_key)} was already used for a different request`);
    this.name = 'IdempotencyConflictError';
    this.existing = existing;
  }
}

/**
 * Adds a job. `db` may be a Pool, or the client of a transaction the caller
 * has open: then the job becomes visible only if that transaction commits,
 * so business data and its job are saved atomically.
 *
 * Idempotency: INSERT ... ON CONFLICT DO NOTHING never raises a unique
 * violation. That is essential here. In PostgreSQL any error, including
 * 23505 unique_violation, aborts the whole surrounding transaction ("current
 * transaction is aborted, commands ignored until end of transaction block"),
 * so catching a duplicate-key error inside the caller's transaction would
 * leave the caller unable to save anything else. Instead we insert, and if
 * nothing was inserted we read the existing row.
 *
 * Must be called at READ COMMITTED (PostgreSQL's default). If a concurrent
 * transaction inserted the same key, our INSERT waits for it; once it
 * commits, the follow-up SELECT runs with a fresh snapshot and sees its row.
 */
export async function enqueue(db: Queryable, input: EnqueueInput): Promise<EnqueueResult> {
  if (input.runAt !== undefined && input.delayMs !== undefined) {
    throw new TypeError('runAt and delayMs are mutually exclusive');
  }
  const priority = input.priority ?? 0;
  const maxAttempts = input.maxAttempts ?? 5;
  // JSON.stringify + ::jsonb, because node-postgres would otherwise turn a JS
  // array into a PostgreSQL array literal instead of a JSON array.
  const payloadJson = JSON.stringify(input.payload ?? {});
  const key = input.idempotencyKey ?? null;

  // Two passes cover one rare race: the conflicting row is deleted between
  // our INSERT and our SELECT. A second INSERT then succeeds.
  for (let pass = 0; pass < 2; pass++) {
    const inserted = await db.query<Job>(
      `INSERT INTO jobs (type, payload, priority, max_attempts, run_at, sort_at, idempotency_key)
       SELECT $1::text, $2::jsonb, $3::int, $4::int, r.run_at, r.run_at - make_interval(mins => $3::int), $5::text
       FROM (
         -- run_at comes from the database clock unless the caller gave one.
         SELECT COALESCE($6::timestamptz, now() + $7::double precision * interval '1 millisecond') AS run_at
       ) AS r
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING ${JOB_COLUMNS}`,
      [input.type, payloadJson, priority, maxAttempts, key, input.runAt ?? null, input.delayMs ?? 0],
    );
    const row = inserted.rows[0];
    if (row) return { job: row, created: true };

    // Only an idempotency-key conflict can lead here: a NULL key never conflicts.
    // "Same request" compares the fields that never change after insert. The
    // schedule is deliberately excluded: delays are relative to "now", and a
    // retried job's run_at moves, so comparing it would turn honest client
    // retries into false conflicts. payload uses jsonb equality, so key order
    // and whitespace do not matter.
    const existing = await db.query<Job & { same_request: boolean }>(
      `SELECT ${JOB_COLUMNS},
              (type = $2 AND payload = $3::jsonb AND priority = $4 AND max_attempts = $5) AS same_request
       FROM jobs WHERE idempotency_key = $1`,
      [key, input.type, payloadJson, priority, maxAttempts],
    );
    const found = existing.rows[0];
    if (!found) continue;
    const { same_request, ...job } = found;
    if (!same_request) throw new IdempotencyConflictError(job);
    return { job, created: false };
  }
  throw new Error(`could not insert or find job with idempotency key ${JSON.stringify(key)}`);
}
