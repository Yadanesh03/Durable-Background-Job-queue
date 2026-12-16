// A worker process for the benchmark: the production lifecycle
// (src/worker/run.ts) with two synthetic handlers.
import { setTimeout as sleep } from 'node:timers/promises';
import type { HandlerMap } from '../../src/worker/handler.ts';
import { runWorkerProcess } from '../../src/worker/run.ts';

const handlers: HandlerMap = {
  /** Measures the queue's own overhead: claim, bookkeeping, complete. */
  async bench_noop() {},
  /** Stands in for real work (an HTTP call, a query) that keeps a slot busy. */
  async bench_sleep20({ signal }) {
    await sleep(20, undefined, { signal });
  },
};

await runWorkerProcess(handlers);
