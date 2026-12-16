import { ensureDatabase } from '../src/db/ensure-database.ts';
import { migrate } from '../src/db/migrate.ts';
import { TEST_DATABASE_URL } from './db.ts';

export default async function setup(): Promise<void> {
  try {
    await ensureDatabase(TEST_DATABASE_URL);
  } catch (err) {
    throw new Error(
      `cannot reach PostgreSQL for tests (${(err as Error).message}). Start it with: npm run db:up`,
      { cause: err },
    );
  }
  await migrate(TEST_DATABASE_URL);
}
