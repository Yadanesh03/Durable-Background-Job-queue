import { loadApiConfig } from '../config.ts';
import { createPool } from '../db/pool.ts';
import { migrate } from '../db/migrate.ts';
import { createLogger, serializeError } from '../log.ts';
import { createApp } from './app.ts';

const config = loadApiConfig();
const logger = createLogger({ proc: 'api' });

await migrate(config.databaseUrl);
const pool = createPool({
  connectionString: config.databaseUrl,
  max: config.poolMax,
  applicationName: 'jobqueue-api',
  logger,
});
const app = createApp({ pool, logger });

const server = app.listen(config.port, config.host, () => {
  logger.info('api listening', { url: `http://${config.host}:${config.port}` });
});
server.on('error', (err) => {
  logger.error('api failed to start', { err: serializeError(err) });
  process.exit(1);
});

let closing = false;
function shutdown(reason: string): void {
  if (closing) return;
  closing = true;
  logger.info('api shutting down', { reason });
  // Stop accepting connections, let in-flight requests finish, then close the pool.
  server.close(() => {
    pool.end().finally(() => process.exit(0));
  });
  server.closeIdleConnections();
  // Safety net so a hung keep-alive connection cannot block exit forever.
  setTimeout(() => process.exit(0), 10_000).unref();
}
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
// Lets a parent process stop us on Windows, where SIGTERM cannot be caught.
process.on('message', (msg) => {
  if (msg === 'shutdown' || (typeof msg === 'object' && msg !== null && (msg as { type?: unknown }).type === 'shutdown')) {
    shutdown('ipc');
  }
});
