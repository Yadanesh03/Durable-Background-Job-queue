import type pg from 'pg';
import type { Logger, LogLevel } from '../src/log.ts';
import type { Job } from '../src/queue/types.ts';

export interface LogEntry {
  level: Exclude<LogLevel, 'silent'>;
  msg: string;
  fields: Record<string, unknown>;
}

/** A Logger that records entries instead of printing them. */
export function captureLogger(): { logger: Logger; entries: LogEntry[] } {
  const entries: LogEntry[] = [];
  const make = (base: Record<string, unknown>): Logger => {
    const write = (level: LogEntry['level']) => (msg: string, fields?: Record<string, unknown>) => {
      entries.push({ level, msg, fields: { ...base, ...fields } });
    };
    return {
      debug: write('debug'),
      info: write('info'),
      warn: write('warn'),
      error: write('error'),
      child: (fields) => make({ ...base, ...fields }),
    };
  };
  return { logger: make({}), entries };
}

/** Polls `check` until it returns a truthy value or the timeout passes. */
export async function waitFor<T>(
  check: () => Promise<T> | T,
  {
    timeoutMs = 10_000,
    intervalMs = 25,
    what = 'condition',
    diagnose,
  }: {
    timeoutMs?: number;
    intervalMs?: number;
    what?: string;
    /** Called on timeout; its text is added to the error, to show the state that was reached instead. */
    diagnose?: () => Promise<unknown>;
  } = {},
): Promise<NonNullable<T>> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value) return value as NonNullable<T>;
    if (Date.now() > deadline) {
      const detail = diagnose ? `; state: ${JSON.stringify(await diagnose().catch((e: unknown) => String(e)))}` : '';
      throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}${detail}`);
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

/** Inserts n due jobs in one statement (faster than n enqueue() calls). */
export async function insertJobs(
  db: pg.Pool | pg.Client,
  n: number,
  { type = 'noop', payload = {}, priority = 0, maxAttempts = 5 }: { type?: string; payload?: unknown; priority?: number; maxAttempts?: number } = {},
): Promise<string[]> {
  const { rows } = await db.query<{ id: string }>(
    `INSERT INTO jobs (type, payload, priority, max_attempts, run_at, sort_at)
     SELECT $1::text, $2::jsonb, $3::int, $4::int, now(), now() - make_interval(mins => $3::int)
     FROM generate_series(1, $5::int)
     RETURNING id`,
    [type, JSON.stringify(payload), priority, maxAttempts, n],
  );
  return rows.map((r) => r.id);
}

export async function getJob(db: pg.Pool | pg.Client, id: string): Promise<Job> {
  const { rows } = await db.query<Job>('SELECT * FROM jobs WHERE id = $1', [id]);
  if (!rows[0]) throw new Error(`job ${id} not found`);
  return rows[0];
}

/** A promise you can resolve from outside, for pausing handlers mid-job. */
export function deferred<T = void>(): { promise: Promise<T>; resolve: (v: T) => void } {
  let resolve!: (v: T) => void;
  const promise = new Promise<T>((r) => (resolve = r));
  return { promise, resolve };
}
