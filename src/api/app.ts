import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express, { type RequestHandler } from 'express';
import type pg from 'pg';
import { withTransaction } from '../db/pool.ts';
import type { Logger } from '../log.ts';
import { cancelJob, findJob, getStats, listJobs, retryDeadJob, type StateChange } from '../queue/admin.ts';
import { enqueue } from '../queue/enqueue.ts';
import { errorHandler, HttpError, notFoundRoute } from './errors.ts';
import { createJobBody, createOrderBody, jobIdParams, listJobsQuery } from './schemas.ts';

export interface AppDeps {
  pool: pg.Pool;
  logger: Logger;
}

const PUBLIC_DIR = fileURLToPath(new URL('../../public/', import.meta.url));
const LOOPBACK_HOSTNAMES = new Set(['localhost', '127.0.0.1', '[::1]']);

function hostnameOf(host: string): string | undefined {
  const h = host.toLowerCase();
  return h.startsWith('[') ? h.slice(0, h.indexOf(']') + 1) : h.split(':')[0];
}

/**
 * There is no login, and binding to 127.0.0.1 keeps other machines out. That
 * alone does not stop a web page in your own browser from reaching the API
 * through DNS rebinding (evil.example resolving to 127.0.0.1). Such requests
 * carry the attacker's hostname in the Host header, so reject anything that
 * does not name a loopback host.
 */
const requireLoopbackHost: RequestHandler = (req, _res, next) => {
  const hostname = hostnameOf(req.headers.host ?? '');
  if (hostname === undefined || !LOOPBACK_HOSTNAMES.has(hostname)) {
    next(new HttpError(403, 'forbidden_host', 'requests must address localhost'));
    return;
  }
  next();
};

/**
 * Cross-site request forgery guard. Any web page you visit can make your
 * browser send a plain form POST to http://localhost:3000/jobs/1/cancel; it is
 * a "simple request", so the browser sends it without asking the server
 * first, and with no login there is nothing else to stop it. Browsers attach
 * an Origin header to such requests, so a state-changing request is refused
 * unless its Origin is this very server. Requests without Origin (curl,
 * scripts, server-to-server) are not from a browser page and are allowed.
 */
const requireSameOriginForWrites: RequestHandler = (req, _res, next) => {
  if (req.method === 'GET' || req.method === 'HEAD' || req.method === 'OPTIONS') return next();
  const origin = req.headers.origin;
  if (origin === undefined) return next();
  // Same origin means same scheme, host and port. This server speaks plain
  // HTTP only, so the dashboard's own origin is exactly http://<Host header>.
  // "null" (sandboxed frames, file://) and garbage never match.
  const ownOrigin = `http://${(req.headers.host ?? '').toLowerCase()}`;
  let normalized: string | null = null;
  try {
    normalized = new URL(origin).origin;
  } catch {
    // unparsable: not same-origin
  }
  if (normalized === null || normalized !== ownOrigin) {
    next(new HttpError(403, 'forbidden_origin', 'cross-origin requests may not change jobs'));
    return;
  }
  next();
};

const securityHeaders: RequestHandler = (_req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'no-referrer');
  // The dashboard loads its script and styles from this server only, never
  // inline, so even if job data were ever injected as markup it could not run.
  res.setHeader(
    'Content-Security-Policy',
    "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; " +
      "base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
  );
  next();
};

const noStore: RequestHandler = (_req, res, next) => {
  res.setHeader('Cache-Control', 'no-store');
  next();
};

/** Maps a guarded state change to the response: 200, 404 or 409. */
function sendStateChange(res: express.Response, result: StateChange, action: string, allowedFrom: string): void {
  if (result.ok) {
    res.json({ job: result.job });
  } else if (result.reason === 'not_found') {
    throw new HttpError(404, 'job_not_found', 'job not found');
  } else {
    throw new HttpError(409, 'invalid_state', `only ${allowedFrom} jobs can be ${action}; this job is ${result.status}`, {
      status: result.status,
    });
  }
}

export function createApp({ pool, logger }: AppDeps): express.Express {
  const app = express();
  app.disable('x-powered-by');
  app.use(securityHeaders);
  app.use(requireLoopbackHost);
  app.use(requireSameOriginForWrites);
  app.use(express.json({ limit: '256kb' }));

  // ------------------------------------------------------------------- jobs
  app.post('/jobs', noStore, async (req, res) => {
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

  app.get('/jobs', noStore, async (req, res) => {
    const q = listJobsQuery.parse(req.query);
    const { jobs, nextCursor } = await listJobs(pool, q);
    res.json({ jobs, next_cursor: nextCursor });
  });

  app.get('/jobs/:id', noStore, async (req, res) => {
    const { id } = jobIdParams.parse(req.params);
    const job = await findJob(pool, id);
    if (!job) throw new HttpError(404, 'job_not_found', 'job not found');
    res.json({ job });
  });

  app.post('/jobs/:id/cancel', noStore, async (req, res) => {
    const { id } = jobIdParams.parse(req.params);
    sendStateChange(res, await cancelJob(pool, id), 'cancelled', 'READY');
  });

  app.post('/jobs/:id/retry', noStore, async (req, res) => {
    const { id } = jobIdParams.parse(req.params);
    sendStateChange(res, await retryDeadJob(pool, id), 'retried', 'DEAD');
  });

  app.get('/stats', noStore, async (_req, res) => {
    res.json(await getStats(pool));
  });

  // ------------------------------------------------------------------- demo
  /**
   * Saves an order and its confirmation-email job in ONE transaction: either
   * both exist or neither does. This is the reason enqueue() accepts a
   * connection, and the reason the queue lives in PostgreSQL next to the
   * business data (no "order saved but email job lost" window).
   */
  app.post('/demo/orders', noStore, async (req, res) => {
    const body = createOrderBody.parse(req.body ?? {});
    const result = await withTransaction(pool, async (client) => {
      const { rows } = await client.query<{ id: string; customer_email: string; item: string; amount_cents: number; created_at: Date }>(
        `INSERT INTO orders (customer_email, item, amount_cents) VALUES ($1, $2, $3)
         RETURNING id, customer_email, item, amount_cents, created_at`,
        [body.customer_email, body.item, body.amount_cents],
      );
      const order = rows[0]!;
      const { job } = await enqueue(client, {
        type: 'send_email',
        payload: { to: order.customer_email, subject: `Order #${order.id} confirmed`, order_id: order.id },
        // Deterministic per order, so a retried request cannot create a
        // second email job for the same order.
        idempotencyKey: `order-confirmation:${order.id}`,
      });
      if (body.simulate_failure) {
        // withTransaction rolls back: the order and the job both disappear.
        throw new HttpError(500, 'simulated_failure', 'simulated failure after saving; the order and its job were rolled back');
      }
      return { order, job };
    });
    res.status(201).json(result);
  });

  // -------------------------------------------------------------- dashboard
  app.use(express.static(PUBLIC_DIR, { index: 'index.html', maxAge: 0 }));

  app.use(notFoundRoute);
  app.use(errorHandler(logger));
  return app;
}
