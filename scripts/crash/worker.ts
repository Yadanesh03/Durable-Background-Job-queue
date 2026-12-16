// A worker process for the crash test: the production lifecycle
// (src/worker/run.ts) with the real send_email handler, plus a record of
// every handler start so the test can count repeated executions.
import { setTimeout as sleep } from 'node:timers/promises';
import type { HandlerMap, JobContext } from '../../src/worker/handler.ts';
import { sendEmail } from '../../src/worker/demo-handlers.ts';
import { runWorkerProcess } from '../../src/worker/run.ts';

/**
 * Written with its own autocommit statement before the handler does any
 * work, so it survives the process being killed a moment later: that is
 * exactly the execution the queue will repeat.
 */
async function recordStart(ctx: JobContext): Promise<void> {
  await ctx.db.query('INSERT INTO crash_executions (job_id, attempt, pid) VALUES ($1, $2, $3)', [
    ctx.id,
    ctx.attempt,
    process.pid,
  ]);
}

/** Random work time, so kills land before, during and after the side effect. */
function workMs(min: number, max: number): number {
  return min + Math.floor(Math.random() * (max - min));
}

const handlers: HandlerMap = {
  async send_email(ctx) {
    await recordStart(ctx);
    await sleep(workMs(20, 150), undefined, { signal: ctx.signal });
    await sendEmail(ctx); // the real handler: INSERT ... ON CONFLICT (job_id) DO NOTHING
    await sleep(workMs(0, 30), undefined, { signal: ctx.signal }); // a window between the email and the completion
  },
  async always_fail(ctx) {
    await recordStart(ctx);
    await sleep(workMs(5, 50), undefined, { signal: ctx.signal });
    throw new Error('always fails');
  },
};

await runWorkerProcess(handlers);
