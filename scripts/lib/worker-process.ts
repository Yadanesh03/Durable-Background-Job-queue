import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '..');

export interface WorkerProcess {
  readonly pid: number | undefined;
  /** Resolves with the worker id once the worker has started. */
  ready: Promise<string>;
  /** Resolves with the exit code (null if killed). */
  exited: Promise<number | null>;
  /** Sends an IPC message, if the channel is still open. */
  send(msg: unknown): void;
  disconnect(): void;
  /** SIGKILL. On Windows this is TerminateProcess: no handler or finally block runs. */
  kill(): void;
  /** Asks for a graceful shutdown over IPC (works on Windows, unlike SIGTERM). */
  shutdown(): void;
}

export interface SpawnOptions {
  /** Script to run, relative to the project root, e.g. 'src/worker/main.ts'. */
  entry: string;
  env?: Record<string, string>;
  /** Called with each JSON log line from stdout and stderr. */
  onLog?: (entry: Record<string, unknown>) => void;
}

/**
 * Starts a worker with `node` directly, never through npm: npm would put a
 * shell in between, and signals and IPC would reach npm instead of the
 * worker (on Windows especially). The IPC channel is how callers ask it to
 * shut down, because SIGTERM cannot be caught on Windows.
 */
export function spawnWorkerProcess({ entry, env = {}, onLog }: SpawnOptions): WorkerProcess {
  const child = spawn(process.execPath, [path.join(ROOT, entry)], {
    cwd: ROOT,
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    windowsHide: true,
  });
  const recent: Record<string, unknown>[] = [];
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
        let parsed: Record<string, unknown>;
        try {
          parsed = JSON.parse(line) as Record<string, unknown>;
        } catch {
          parsed = { msg: line, raw: true };
        }
        recent.push(parsed);
        if (recent.length > 20) recent.shift();
        onLog?.(parsed);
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
      reject(new Error(`worker exited (code ${code}) before it was ready: ${JSON.stringify(recent.slice(-5))}`)),
    );
  });
  ready.catch(() => undefined); // surfaced to whoever awaits it

  const send = (msg: unknown) => {
    if (child.connected) child.send(msg as object);
  };
  return {
    pid: child.pid,
    ready,
    exited,
    send,
    disconnect: () => {
      if (child.connected) child.disconnect();
    },
    kill: () => {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    },
    shutdown: () => send({ type: 'shutdown' }),
  };
}
