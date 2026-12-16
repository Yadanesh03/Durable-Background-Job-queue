import { DEFAULT_DATABASE_URL } from '../../src/config.ts'; // also loads .env

/**
 * The URL of a sibling database on the same server as DATABASE_URL. The
 * crash test and the benchmark truncate their tables, so they each get a
 * database of their own and never touch your data in `jobqueue`.
 */
export function siblingDatabaseUrl(name: string, override?: string): string {
  if (override) return override;
  const url = new URL(process.env.DATABASE_URL ?? DEFAULT_DATABASE_URL);
  url.pathname = `/${name}`;
  return url.toString();
}

/** postgres://user:secret@host/db -> postgres://user:***@host/db, for printing. */
export function redactUrl(connectionString: string): string {
  const url = new URL(connectionString);
  if (url.password) url.password = '***';
  return url.toString();
}
