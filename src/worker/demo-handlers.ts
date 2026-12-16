import { setTimeout as sleep } from 'node:timers/promises';
import { z } from 'zod';
import type { HandlerMap, JobHandler } from './handler.ts';

const sendEmailPayload = z.object({
  to: z.string().min(1).default('customer@example.com'),
  subject: z.string().default('Hello'),
});

/**
 * Fake email. The "send" is a row in sent_emails keyed by job id, so running
 * the job again (at-least-once delivery) cannot send a second email: the
 * INSERT finds the existing key and does nothing. A real integration would
 * pass the job id as the provider's idempotency key instead.
 */
export const sendEmail: JobHandler = async ({ id, payload, db, signal, logger }) => {
  const p = sendEmailPayload.parse(payload ?? {});
  signal.throwIfAborted();
  const { rowCount } = await db.query(
    `INSERT INTO sent_emails (job_id, recipient, subject) VALUES ($1, $2, $3)
     ON CONFLICT (job_id) DO NOTHING`,
    [id, p.to, p.subject],
  );
  if (rowCount === 0) logger.info('email already sent; repeat suppressed', { job_id: id });
};

const flakyPayload = z.object({
  /** Probability of failure, 0-100. */
  fail_percent: z.number().min(0).max(100).default(50),
});

/** Fails fail_percent% of the time. For exercising retries. */
export const flaky: JobHandler = async ({ payload }) => {
  const p = flakyPayload.parse(payload ?? {});
  if (Math.random() * 100 < p.fail_percent) {
    throw new Error(`flaky failure (fail_percent=${p.fail_percent})`);
  }
};

const slowPayload = z.object({
  ms: z.number().int().min(0).max(3_600_000).default(5_000),
});

/**
 * Sleeps for `ms`, but stops as soon as the signal fires. timers/promises
 * rejects with an AbortError when the signal aborts, which fails the attempt.
 */
export const slow: JobHandler = async ({ payload, signal }) => {
  const p = slowPayload.parse(payload ?? {});
  await sleep(p.ms, undefined, { signal });
};

export const demoHandlers: HandlerMap = {
  send_email: sendEmail,
  flaky,
  slow,
};
