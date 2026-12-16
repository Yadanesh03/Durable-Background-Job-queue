// Reasons a worker aborts a handler. Each is set as AbortSignal.reason, so a
// handler (or the worker afterwards) can tell why it was stopped.

/** A heartbeat found that another claim owns the job now. */
export class LeaseLostError extends Error {
  constructor(jobId: string) {
    super(`lease on job ${jobId} was lost: the job was recovered or claimed by another worker`);
    this.name = 'LeaseLostError';
  }
}

/**
 * The lease could not be renewed before the worker's local deadline, e.g. the
 * database is unreachable. The lease may still be valid in the database, but
 * the worker can no longer prove it, so it stops before anyone else could
 * legitimately take the job over.
 */
export class LeaseDeadlineError extends Error {
  constructor(jobId: string, msSinceRenewal: number) {
    super(`could not renew the lease on job ${jobId} before the local deadline (${msSinceRenewal} ms since the last successful renewal was sent)`);
    this.name = 'LeaseDeadlineError';
  }
}

/** The worker is shutting down and the job did not finish within the grace period. */
export class WorkerShutdownError extends Error {
  constructor() {
    super('worker is shutting down');
    this.name = 'WorkerShutdownError';
  }
}
