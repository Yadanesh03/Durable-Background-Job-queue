import { z } from 'zod';
import { findUnstorableText, unstorableReason } from '../queue/storable-text.ts';

const MAX_DELAY_MS = 365 * 24 * 60 * 60 * 1000;

export const createJobBody = z
  .strictObject({
    // Restricted charset: types are routing keys for handlers and show up in
    // logs and the dashboard, so keep them boring.
    type: z
      .string()
      .min(1)
      .max(100)
      .regex(/^[A-Za-z0-9_.:-]+$/, 'type may contain only letters, digits, _ . : -'),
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
