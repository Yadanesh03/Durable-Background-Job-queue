import pg from 'pg';
import '../src/config.ts'; // loads .env, if present
import { createPool } from '../src/db/pool.ts';

/** Tests use their own database so they never touch your dev data. */
export const TEST_DATABASE_URL =
  process.env.TEST_DATABASE_URL ?? 'postgres://jobqueue:jobqueue@127.0.0.1:5433/jobqueue_test';

export function createTestPool(max = 10): pg.Pool {
  return createPool({ connectionString: TEST_DATABASE_URL, max, applicationName: 'jobqueue-test' });
}

/** A standalone connection, for tests that need many independent sessions. */
export async function connectClient(): Promise<pg.Client> {
  const client = new pg.Client({ connectionString: TEST_DATABASE_URL, application_name: 'jobqueue-test' });
  await client.connect();
  return client;
}

export async function resetDb(pool: pg.Pool): Promise<void> {
  await pool.query('TRUNCATE jobs, orders, sent_emails RESTART IDENTITY');
}
