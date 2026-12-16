// Worker process entry point: node src/worker/main.ts
// Start as many copies as you like; they coordinate only through PostgreSQL.
import { loadWorkerConfig } from '../config.ts';
import { migrate } from '../db/migrate.ts';
import { createPool } from '../db/pool.ts';
import { createLogger } from '../log.ts';
import { demoHandlers } from './demo-handlers.ts';
import { defaultWorkerId, Worker } from './worker.ts';

const config = loadWorkerConfig();
const workerId = config.workerId ?? defaultWorkerId();
const logger = createLogger({ proc: 'worker' });

// Idempotent and advisory-locked, so any number of workers can call it at once.
await migrate(config.databaseUrl);

const pool = createPool({
  connectionString: config.databaseUrl,
  max: config.poolMax,
  applicationName: `jobqueue-worker ${workerId}`.slice(0, 63),
  logger,
});

const worker = new Worker({
  pool,
  handlers: demoHandlers,
  workerId,
  concurrency: config.concurrency,
  leaseMs: config.leaseMs,
  pollIntervalMs: config.pollIntervalMs,
  backoff: config.backoff,
  logger,
});
worker.start();
