import { z } from 'zod';
import { findUnstorableText, unstorableReason } from '../queue/storable-text.ts';
import { JOB_STATUSES } from '../queue/types.ts';

const MAX_DELAY_MS = 365 * 24 * 60 * 60 * 1000;

/**
 * Restricted charset: types are routing keys for handlers and show up in
 * logs and the dashboard, so keep them boring. Shared by create and the list
 * filter, so a filter can only name a type that could exist (and NUL or a
 * lone surrogate never reaches PostgreSQL: 400, not 500).
 */
const jobType = z
  .string()
  .min(1)
  .max(100)
  .regex(/^[A-Za-z0-9_.:-]+$/, 'type may contain only letters, digits, _ . : -');

/**
 * A string check for free text that goes into a TEXT column: PostgreSQL
 * rejects \u0000, and node-postgres turns lone surrogates into U+FFFD. Both
 * must be a 400 here, or they reach the database and come back as a 500.
 */
function rejectUnstorable(value: string, ctx: z.RefinementCtx): void {
  const reason = unstorableReason(value);
  if (reason) ctx.addIssue({ code: 'custom', message: reason });
}

export const createJobBody = z
  .strictObject({
    type: jobType,
    payload: z.json().default({}),
    priority: z.number().int().min(0).max(9).default(0),
    max_attempts: z.number().int().min(1).max(100).default(5),
    run_at: z.iso.datetime({ offset: true }).optional(),
    delay_ms: z.number().int().min(0).max(MAX_DELAY_MS).optional(),
    idempotency_key: z.string().min(1).max(200).optional(),
  })
  .refine((b) => !(b.run_at !== undefined && b.delay_ms !== undefined), {
    message: 'run_at and delay_ms are mutually exclusive',
    path: ['delay_ms'],
  })
  // Valid JSON and valid JS strings, but not storable by PostgreSQL: without
  // this check they reach the database and come back as a 500.
  .superRefine((b, ctx) => {
    const badPayload = findUnstorableText(b.payload);
    if (badPayload) {
      ctx.addIssue({ code: 'custom', message: badPayload.reason, path: ['payload', ...badPayload.path] });
    }
    const badKey = b.idempotency_key === undefined ? null : unstorableReason(b.idempotency_key);
    if (badKey) ctx.addIssue({ code: 'custom', message: badKey, path: ['idempotency_key'] });
  });

export type CreateJobBody = z.infer<typeof createJobBody>;

const BIGINT_MAX = 9_223_372_036_854_775_807n;

/**
 * A job id as it appears in a URL or cursor: a positive BIGINT, kept as a
 * string. Checked here so "abc" is a 400, not a PostgreSQL cast error (500).
 */
export const jobId = z
  .string()
  .regex(/^[1-9][0-9]{0,18}$/, 'must be a positive integer')
  // zod runs this refine even when the regex already failed, so it must not
  // assume digits: BigInt('abc') would throw and turn a 400 into a 500.
  .refine((s) => !/^[0-9]+$/.test(s) || BigInt(s) <= BIGINT_MAX, 'is out of range');

export const jobIdParams = z.strictObject({ id: jobId });

export const listJobsQuery = z.strictObject({
  status: z.enum(JOB_STATUSES).optional(),
  type: jobType.optional(),
  cursor: jobId.optional(),
  limit: z.coerce.number().int().min(1).max(200).default(50),
});

export const createOrderBody = z.strictObject({
  customer_email: z.email().max(254).superRefine(rejectUnstorable),
  item: z.string().min(1).max(200).superRefine(rejectUnstorable),
  amount_cents: z.number().int().min(0).max(100_000_000),
  /** Demo only: throw after the order and job are written, to show the rollback. */
  simulate_failure: z.boolean().default(false),
});
