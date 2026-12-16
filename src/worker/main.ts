// Worker process entry point: node src/worker/main.ts
// Start as many copies as you like; they coordinate only through PostgreSQL.
//
// Stopping it gracefully (stop claiming, finish running jobs for up to
// SHUTDOWN_TIMEOUT_MS, hand back the rest, exit 0):
//   - Ctrl+C (SIGINT) or SIGTERM. Press Ctrl+C twice to exit at once.
//   - An IPC message {type: 'shutdown'} from a parent process. This is what
//     tests and scripts use: on Windows, SIGTERM cannot be caught (Node's
//     child.kill() terminates the process outright there).
//   - The parent closing the IPC channel, e.g. because it exited.
import { demoHandlers } from './demo-handlers.ts';
import { runWorkerProcess } from './run.ts';

await runWorkerProcess(demoHandlers);
