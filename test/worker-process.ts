import { spawnWorkerProcess, type WorkerProcess } from '../scripts/lib/worker-process.ts';
import { TEST_DATABASE_URL } from './db.ts';

export interface TestWorkerProcess extends WorkerProcess {
  /** Parsed JSON log lines from stdout and stderr. */
  logs: Record<string, unknown>[];
}

/** The real worker (src/worker/main.ts) against the test database, logging at info. */
export function spawnWorker(env: Record<string, string> = {}): TestWorkerProcess {
  const logs: Record<string, unknown>[] = [];
  const proc = spawnWorkerProcess({
    entry: 'src/worker/main.ts',
    env: { DATABASE_URL: TEST_DATABASE_URL, LOG_LEVEL: 'info', ...env },
    onLog: (entry) => logs.push(entry),
  });
  return Object.assign(proc, { logs });
}
