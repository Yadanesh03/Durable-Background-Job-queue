import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { TEST_DATABASE_URL } from './db.ts';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const WORKER_MAIN = path.join(ROOT, 'src', 'worker', 'main.ts');

export interface WorkerProcess {
  /** Resolves with the worker id once the worker has started. */
  ready: Promise<string>;
  /** Resolves with the exit code (null if killed by a signal). */
  exited: Promise<number | null>;
  /** Parsed JSON log lines from stdout and stderr. */
  logs: Record<string, unknown>[];
  send(msg: unknown): void;
  disconnect(): void;
  /** SIGKILL. On Windows this is TerminateProcess: no handlers run. */
  kill(): void;
}

/**
 * Starts a worker with `node` directly, never through npm: npm would put a
 * shell in between, and signals and IPC would reach npm instead of the
 * worker (on Windows especially). The IPC channel is how tests ask it to
 * shut down, because SIGTERM cannot be caught on Windows.
 */
export function spawnWorker(env: Record<string, string> = {}): WorkerProcess {
  const child = spawn(process.execPath, [WORKER_MAIN], {
    cwd: ROOT,
    env: { ...process.env, DATABASE_URL: TEST_DATABASE_URL, LOG_LEVEL: 'info', ...env },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    windowsHide: true,
  });
  const logs: Record<string, unknown>[] = [];
  const collect = (stream: NodeJS.ReadableStream) => {
    let buf = '';
    stream.setEncoding('utf8');
    stream.on('data', (chunk: string) => {
      buf += chunk;
      let nl: number;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        try {
          logs.push(JSON.parse(line) as Record<string, unknown>);
        } catch {
          logs.push({ msg: line, raw: true });
        }
      }
    });
  };
  collect(child.stdout!);
  collect(child.stderr!);

  const exited = new Promise<number | null>((resolve) => child.on('exit', (code) => resolve(code)));
  const ready = new Promise<string>((resolve, reject) => {
    child.on('message', (msg) => {
      const m = msg as { type?: string; workerId?: string };
      if (m.type === 'ready' && m.workerId) resolve(m.workerId);
    });
    void exited.then((code) =>
      reject(new Error(`worker exited (code ${code}) before it was ready: ${JSON.stringify(logs.slice(-5))}`)),
    );
  });
  ready.catch(() => undefined); // surfaced to whoever awaits it

  return {
    ready,
    exited,
    logs,
    send: (msg) => child.connected && child.send(msg as object),
    disconnect: () => child.connected && child.disconnect(),
    kill: () => {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    },
  };
}
