import pg from 'pg';
import type { Logger } from '../log.ts';
import { serializeError } from '../log.ts';

/**
 * Anything that can run a query: a Pool, a checked-out PoolClient, or a
 * Client. enqueue() takes this so callers can pass the client that holds
 * their open transaction.
 */
export interface Queryable {
  query<R extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    values?: unknown[],
  ): Promise<pg.QueryResult<R>>;
}

export interface PoolOptions {
  connectionString: string;
  max: number;
  applicationName: string;
  /** Longest wait for a connection, opening one or queueing for a free one. Default 5000. */
  connectionTimeoutMs?: number;
  /**
   * Client-side timeout per query. When it fires, pool.query() releases the
   * client with an error, and the pool destroys that connection instead of
   * reusing it. That matters when the network silently drops packets: without
   * it a query can hang until TCP gives up, minutes later.
   */
  queryTimeoutMs?: number;
  logger?: Logger;
}

export function createPool(opts: PoolOptions): pg.Pool {
  const pool = new pg.Pool({
    connectionString: opts.connectionString,
    max: opts.max,
    application_name: opts.applicationName,
    // node-postgres applies this both to opening a connection and to
    // waiting for a free one in the pool's queue.
    connectionTimeoutMillis: opts.connectionTimeoutMs ?? 5_000,
    idleTimeoutMillis: 30_000,
    keepAlive: true,
    ...(opts.queryTimeoutMs !== undefined ? { query_timeout: opts.queryTimeoutMs } : {}),
  });
  // An idle client can fail (database restart, network loss). Without an
  // 'error' listener, node-postgres re-emits it as an uncaught exception that
  // kills the process. The pool already discards the broken client.
  pool.on('error', (err) => {
    opts.logger?.warn('idle database client error', { err: serializeError(err) });
  });
  return pool;
}

/** Runs fn inside BEGIN/COMMIT on one client, rolling back on any error. */
export async function withTransaction<T>(pool: pg.Pool, fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  // If ROLLBACK itself fails the connection is in an unknown state; passing
  // an error to release() makes the pool destroy it instead of reusing it.
  let releaseError: Error | undefined;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch((rollbackErr: unknown) => {
      releaseError = rollbackErr instanceof Error ? rollbackErr : new Error(String(rollbackErr));
    });
    throw err;
  } finally {
    client.release(releaseError);
  }
}
