import pg from 'pg';

/**
 * Creates the database named in `connectionString` if it does not exist.
 * Tests, the crash test and the benchmark each use their own database so
 * that they never truncate the data you are working with in `jobqueue`.
 */
export async function ensureDatabase(connectionString: string): Promise<void> {
  const url = new URL(connectionString);
  const dbName = decodeURIComponent(url.pathname.replace(/^\//, ''));
  // The name is interpolated into CREATE DATABASE (identifiers cannot be
  // bound parameters), so only allow a conservative character set.
  if (!/^[a-z_][a-z0-9_]*$/.test(dbName)) {
    throw new Error(`refusing to create database with unusual name: ${JSON.stringify(dbName)}`);
  }
  url.pathname = '/postgres';
  const admin = new pg.Client({ connectionString: url.toString(), application_name: 'jobqueue-setup' });
  await admin.connect();
  try {
    const exists = await admin.query('SELECT 1 FROM pg_database WHERE datname = $1', [dbName]);
    if (exists.rowCount === 0) {
      try {
        await admin.query(`CREATE DATABASE "${dbName}"`);
      } catch (err) {
        // 42P04 duplicate_database: another process created it first. Fine.
        if ((err as { code?: string }).code !== '42P04') throw err;
      }
    }
  } finally {
    await admin.end();
  }
}
