// The life of a worker process: config, migrations, pools, the Worker, and
// graceful shutdown on signals or IPC. Shared by src/worker/main.ts (the
// demo handlers) and the crash test and benchmark workers (their own
// handlers), so those scripts exercise exactly the production lifecycle.
import { loadWorkerConfig } from '../config.ts';
import { migrate } from '../db/migrate.ts';
import { createPool } from '../db/pool.ts';
import { createLogger, serializeError } from '../log.ts';
import type { HandlerMap } from './handler.ts';
import { defaultWorkerId, Worker } from './worker.ts';

/** Runs a worker process with these handlers until it is told to stop. */
export async function runWorkerProcess(handlers: HandlerMap): Promise<void> {
  const config = loadWorkerConfig();
  const workerId = config.workerId ?? defaultWorkerId();
  const logger = createLogger({ proc: 'worker' });

  // Idempotent and advisory-locked, so any number of workers can call it at once.
  await migrate(config.databaseUrl);

  const appName = (suffix: string) => `jobqueue-worker${suffix} ${workerId}`.slice(0, 63);
  const pool = createPool({
    connectionString: config.databaseUrl,
    max: config.poolMax,
    applicationName: appName(''),
    queryTimeoutMs: config.queryTimeoutMs,
    logger,
  });
  const controlPool = createPool({
    connectionString: config.databaseUrl,
    max: 1,
    applicationName: appName('-control'),
    queryTimeoutMs: config.queryTimeoutMs,
    logger,
  });

  const worker = new Worker({
    pool,
    controlPool,
    handlers,
    workerId,
    concurrency: config.concurrency,
    batchSize: config.batchSize,
    leaseMs: config.leaseMs,
    heartbeatIntervalMs: config.heartbeatIntervalMs,
    recoveryIntervalMs: config.recoveryIntervalMs,
    pollIntervalMs: config.pollIntervalMs,
    backoff: config.backoff,
    shutdownTimeoutMs: config.shutdownTimeoutMs,
    logger,
  });
  worker.start();
  process.send?.({ type: 'ready', workerId });

  let shuttingDown = false;

  async function shutdown(reason: string): Promise<void> {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('shutdown requested', { reason });
    try {
      await worker.shutdown();
    } catch (err) {
      logger.error('error during shutdown', { err: serializeError(err) });
      process.exitCode = 1;
    }
    // pool.end() waits for checked-out clients; one stuck on a dead
    // connection must not keep the process alive forever.
    await Promise.race([
      Promise.allSettled([pool.end(), controlPool.end()]),
      new Promise((r) => setTimeout(r, 3_000).unref()),
    ]);
    logger.info('worker exiting', { reason });
    if (process.connected) process.disconnect();
    process.exitCode ??= 0;
    // Let stdout drain and the event loop empty on its own. If a handler that
    // ignored its abort signal still holds a timer or socket, exit anyway.
    setTimeout(() => process.exit(), 1_000).unref();
  }

  function onSignal(signal: NodeJS.Signals): void {
    if (shuttingDown) {
      logger.warn('second signal; exiting immediately', { signal });
      process.exit(130);
    }
    void shutdown(signal);
  }
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);
  process.on('message', (msg) => {
    if (typeof msg === 'object' && msg !== null && (msg as { type?: unknown }).type === 'shutdown') {
      void shutdown('ipc');
    }
  });
  // Started by a parent with an IPC channel and the parent went away: do not
  // linger as an orphan.
  process.on('disconnect', () => void shutdown('ipc disconnected'));
}
