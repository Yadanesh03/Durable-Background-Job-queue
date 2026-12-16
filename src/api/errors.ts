import type { ErrorRequestHandler, RequestHandler } from 'express';
import { z } from 'zod';
import type { Logger } from '../log.ts';
import { serializeError } from '../log.ts';
import { IdempotencyConflictError, InvalidJobInputError } from '../queue/enqueue.ts';

/**
 * Every error response has the same shape:
 *   { "error": { "code": "snake_case", "message": "...", "details"?: ... } }
 * so clients and the dashboard handle failures in one place.
 */
export class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: unknown;
  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.name = 'HttpError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export const notFoundRoute: RequestHandler = (req, _res, next) => {
  next(new HttpError(404, 'not_found', `no route for ${req.method} ${req.path}`));
};

export function errorHandler(logger: Logger): ErrorRequestHandler {
  return (err: unknown, _req, res, _next) => {
    let status = 500;
    let body: { code: string; message: string; details?: unknown };

    if (err instanceof HttpError) {
      status = err.status;
      body = { code: err.code, message: err.message, ...(err.details !== undefined ? { details: err.details } : {}) };
    } else if (err instanceof z.ZodError) {
      status = 400;
      body = {
        code: 'validation_error',
        message: 'request is invalid',
        details: err.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
      };
    } else if (err instanceof InvalidJobInputError) {
      // The API schema catches these first; this covers any route that
      // passes input to enqueue() without that schema.
      status = 400;
      body = {
        code: 'validation_error',
        message: 'request is invalid',
        details: [{ path: err.path.join('.'), message: err.message }],
      };
    } else if (err instanceof IdempotencyConflictError) {
      status = 409;
      body = {
        code: 'idempotency_conflict',
        message: err.message,
        details: { existing_job_id: err.existing.id },
      };
    } else if (isBodyParserError(err)) {
      // express.json() errors carry a `type` and an HTTP status.
      status = err.status;
      body =
        err.type === 'entity.parse.failed'
          ? { code: 'invalid_json', message: 'request body is not valid JSON' }
          : err.type === 'entity.too.large'
            ? { code: 'payload_too_large', message: 'request body is too large' }
            : { code: 'bad_request', message: err.message };
    } else {
      // Unknown errors may contain SQL or internals: log them, never echo them.
      logger.error('unhandled request error', { err: serializeError(err) });
      body = { code: 'internal_error', message: 'internal server error' };
    }
    res.status(status).json({ error: body });
  };
}

function isBodyParserError(err: unknown): err is { type: string; status: number; message: string } {
  return (
    typeof err === 'object' &&
    err !== null &&
    typeof (err as { type?: unknown }).type === 'string' &&
    typeof (err as { status?: unknown }).status === 'number' &&
    (err as { status: number }).status >= 400 &&
    (err as { status: number }).status < 500
  );
}
