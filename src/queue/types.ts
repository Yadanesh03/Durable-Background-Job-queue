export const JOB_STATUSES = ['READY', 'RUNNING', 'DONE', 'DEAD', 'CANCELLED'] as const;
export type JobStatus = (typeof JOB_STATUSES)[number];

/** One row of the jobs table, exactly as node-postgres returns it. */
export interface Job {
  /** BIGINT: node-postgres returns it as a string to avoid precision loss. */
  id: string;
  type: string;
  payload: unknown;
  status: JobStatus;
  priority: number;
  run_at: Date;
  sort_at: Date;
  attempts: number;
  max_attempts: number;
  locked_by: string | null;
  lease_expires_at: Date | null;
  lease_version: number;
  idempotency_key: string | null;
  last_error: string | null;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
}

/** Explicit column list, so adding a column never silently changes results. */
export const JOB_COLUMNS = `id, type, payload, status, priority, run_at, sort_at, attempts,
  max_attempts, locked_by, lease_expires_at, lease_version, idempotency_key, last_error,
  created_at, started_at, finished_at`;

/** Same list with a table alias prefix, for UPDATE ... FROM ... RETURNING. */
export function jobColumns(alias: string): string {
  return JOB_COLUMNS.split(',')
    .map((c) => `${alias}.${c.trim()}`)
    .join(', ');
}
