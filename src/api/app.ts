import express, { type RequestHandler } from 'express';
import type pg from 'pg';
import type { Logger } from '../log.ts';
import { enqueue } from '../queue/enqueue.ts';
import { errorHandler, HttpError, notFoundRoute } from './errors.ts';
import { createJobBody } from './schemas.ts';

export interface AppDeps {
  pool: pg.Pool;
  logger: Logger;
}

const LOOPBACK_HOSTNAMES = new Set(['localhost', '127.0.0.1', '[::1]']);

/**
 * There is no login, and binding to 127.0.0.1 keeps other machines out. That
 * alone does not stop a web page in your own browser from reaching the API
 * through DNS rebinding (evil.example resolving to 127.0.0.1). Such requests
 * carry the attacker's hostname in the Host header, so reject anything that
 * does not name a loopback host.
 */
const requireLoopbackHost: RequestHandler = (req, _res, next) => {
  const host = (req.headers.host ?? '').toLowerCase();
  const hostname = host.startsWith('[') ? host.slice(0, host.indexOf(']') + 1) : host.split(':')[0];
  if (hostname === undefined || !LOOPBACK_HOSTNAMES.has(hostname)) {
    next(new HttpError(403, 'forbidden_host', 'requests must address localhost'));
    return;
  }
  next();
};

export function createApp({ pool, logger }: AppDeps): express.Express {
  const app = express();
  app.disable('x-powered-by');
  app.use(requireLoopbackHost);
  app.use(express.json({ limit: '256kb' }));

  app.post('/jobs', async (req, res) => {
    const body = createJobBody.parse(req.body ?? {});
    const { job, created } = await enqueue(pool, {
      type: body.type,
      payload: body.payload,
      priority: body.priority,
      maxAttempts: body.max_attempts,
      ...(body.run_at !== undefined ? { runAt: new Date(body.run_at) } : {}),
      ...(body.delay_ms !== undefined ? { delayMs: body.delay_ms } : {}),
      idempotencyKey: body.idempotency_key ?? null,
    });
    // 201 for a new job, 200 when an idempotent repeat returned the original.
    res.status(created ? 201 : 200).json({ job, created });
  });

  app.use(notFoundRoute);
  app.use(errorHandler(logger));
  return app;
}
