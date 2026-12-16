// npm run test:crash
//
// 8 worker processes work through 10,000 jobs while this script SIGKILLs a
// random worker every fraction of a second and starts a replacement. Leases
// are short (2 s) so recovery is exercised constantly, and max_attempts is
// high so jobs survive many crashes. Afterwards every job must be DONE or
// DEAD, none missing, none stuck, and no email recorded twice. Exits 1 on
// any violation.
//
// Settings (environment): CRASH_JOBS, CRASH_WORKERS, CRASH_TIMEOUT_MS,
// CRASH_DATABASE_URL (default: database "jobqueue_crash" next to DATABASE_URL).
import { mkdir, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import { ensureDatabase } from '../src/db/ensure-database.ts';
import { migrate } from '../src/db/migrate.ts';
import { verifyCrashRun, type JobKind, type JobRow, type TransitionRow } from './crash/verify.ts';
import { redactUrl, siblingDatabaseUrl } from './lib/db.ts';
import { ROOT, spawnWorkerProcess, type WorkerProcess } from './lib/worker-process.ts';

const intEnv = (name: string, fallback: number) => {
  const v = process.env[name];
  const n = v === undefined ? fallback : Number(v);
  if (!Number.isInteger(n) || n <= 0) throw new Error(`${name} must be a positive integer, got ${v}`);
  return n;
};

const DATABASE_URL = siblingDatabaseUrl('jobqueue_crash', process.env.CRASH_DATABASE_URL);
const TOTAL_JOBS = intEnv('CRASH_JOBS', 10_000);
const WORKERS = intEnv('CRASH_WORKERS', 8);
const TIMEOUT_MS = intEnv('CRASH_TIMEOUT_MS', 10 * 60_000);
const FAIL_JOBS = Math.round(TOTAL_JOBS * 0.05); // always throw: must end DEAD
const EMAIL_JOBS = TOTAL_JOBS - FAIL_JOBS;
const EMAIL_MAX_ATTEMPTS = 25; // high: a job must survive many crashes
const FAIL_MAX_ATTEMPTS = 3;
const KILL_EVERY_MS: [number, number] = [300, 1_200]; // random gap between kills
const RESTART_AFTER_MS: [number, number] = [100, 600]; // random downtime per kill

/** Short leases so crashed workers' jobs come back within seconds. */
const WORKER_ENV: Record<string, string> = {
  DATABASE_URL,
  LOG_LEVEL: 'warn',
  WORKER_CONCURRENCY: '5',
  WORKER_BATCH_SIZE: '5',
  LEASE_MS: '2000',
  HEARTBEAT_INTERVAL_MS: '500',
  RECOVERY_INTERVAL_MS: '500',
  POLL_INTERVAL_MS: '100',
  RETRY_BASE_MS: '50',
  RETRY_MAX_MS: '1000',
  SHUTDOWN_TIMEOUT_MS: '5000',
};

const between = ([lo, hi]: [number, number]) => lo + Math.random() * (hi - lo);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (msg: string) => console.log(`[crash-test ${new Date().toISOString().slice(11, 19)}] ${msg}`);

/*
 * A trigger records every status change, in the database, in the same
 * transaction as the change itself. Unlike worker logs it cannot be lost
 * when a process is killed, so recovered leases and the per-job history
 * are counted exactly. Heartbeats do not change status and are not logged.
 * These objects live only in the crash test's own database.
 */
const SETUP_SQL = `
CREATE TABLE IF NOT EXISTS crash_executions (
  id bigserial PRIMARY KEY,
  job_id bigint NOT NULL,
  attempt int NOT NULL,
  pid int NOT NULL,
  at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS crash_transitions (
  id bigserial PRIMARY KEY,
  job_id bigint NOT NULL,
  from_status text NOT NULL,
  to_status text NOT NULL,
  from_version int NOT NULL,
  to_version int NOT NULL,
  from_attempts int NOT NULL,
  to_attempts int NOT NULL,
  error text,
  at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE OR REPLACE FUNCTION crash_record_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO crash_transitions (job_id, from_status, to_status, from_version, to_version, from_attempts, to_attempts, error)
  VALUES (NEW.id, OLD.status, NEW.status, OLD.lease_version, NEW.lease_version, OLD.attempts, NEW.attempts, left(NEW.last_error, 100));
  RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS crash_record_transition ON jobs;
CREATE TRIGGER crash_record_transition AFTER UPDATE ON jobs
  FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status) EXECUTE FUNCTION crash_record_transition();
TRUNCATE jobs, orders, sent_emails, crash_executions, crash_transitions RESTART IDENTITY;
`;

interface Slot {
  index: number;
  proc: WorkerProcess | null;
  restartTimer: NodeJS.Timeout | undefined;
  starts: number;
}

async function main(): Promise<number> {
  log(`database ${redactUrl(DATABASE_URL)}`);
  await ensureDatabase(DATABASE_URL);
  await migrate(DATABASE_URL);
  const db = new pg.Pool({ connectionString: DATABASE_URL, max: 2, application_name: 'jobqueue-crash-test' });
  try {
    await db.query(SETUP_SQL);

    // ------------------------------------------------------------ the jobs
    const expected = new Map<string, JobKind>();
    const emails = await db.query<{ id: string }>(
      `INSERT INTO jobs (type, payload, priority, max_attempts, run_at, sort_at)
       SELECT 'send_email', jsonb_build_object('to', 'user' || i || '@example.com', 'subject', 'Order ' || i),
              p, $2, now(), now() - make_interval(mins => p)
       FROM (SELECT i, floor(random() * 10)::int AS p FROM generate_series(1, $1::int) AS i) AS g
       RETURNING id`,
      [EMAIL_JOBS, EMAIL_MAX_ATTEMPTS],
    );
    for (const r of emails.rows) expected.set(r.id, 'email');
    const fails = await db.query<{ id: string }>(
      `INSERT INTO jobs (type, payload, max_attempts, run_at, sort_at)
       SELECT 'always_fail', '{}', $2, now(), now() FROM generate_series(1, $1::int)
       RETURNING id`,
      [FAIL_JOBS, FAIL_MAX_ATTEMPTS],
    );
    for (const r of fails.rows) expected.set(r.id, 'fail');
    log(`enqueued ${EMAIL_JOBS} send_email (max_attempts ${EMAIL_MAX_ATTEMPTS}) + ${FAIL_JOBS} always_fail (max_attempts ${FAIL_MAX_ATTEMPTS})`);

    // --------------------------------------------------------- the workers
    const workerErrors: Record<string, unknown>[] = [];
    let leaseLostLogs = 0;
    const slots: Slot[] = Array.from({ length: WORKERS }, (_, index) => ({ index, proc: null, restartTimer: undefined, starts: 0 }));
    const start = (slot: Slot) => {
      slot.starts++;
      slot.proc = spawnWorkerProcess({
        entry: 'scripts/crash/worker.ts',
        env: { ...WORKER_ENV, WORKER_ID: `crash-w${slot.index}-${slot.starts}` },
        onLog: (e) => {
          if (e.level === 'error') workerErrors.push(e);
          if (e.msg === 'lease lost') leaseLostLogs++;
        },
      });
    };
    slots.forEach(start);
    await Promise.all(slots.map((s) => s.proc!.ready));
    log(`${WORKERS} workers started (lease ${WORKER_ENV.LEASE_MS} ms, heartbeat ${WORKER_ENV.HEARTBEAT_INTERVAL_MS} ms, recovery every ${WORKER_ENV.RECOVERY_INTERVAL_MS} ms)`);

    // ----------------------------------------------------------- the chaos
    let kills = 0;
    let nextKillAt = performance.now() + between(KILL_EVERY_MS);
    const startedAt = performance.now();
    let lastReport = 0;
    let remaining = TOTAL_JOBS;
    let timedOut = false;
    while (remaining > 0) {
      const now = performance.now();
      if (now - startedAt > TIMEOUT_MS) {
        timedOut = true;
        log(`timed out after ${TIMEOUT_MS} ms with ${remaining} jobs not finished`);
        break;
      }
      if (now >= nextKillAt) {
        const alive = slots.filter((s) => s.proc !== null);
        const victim = alive[Math.floor(Math.random() * alive.length)];
        if (victim) {
          victim.proc!.kill(); // SIGKILL: no shutdown code, no lease release, mid-whatever it was doing
          victim.proc = null;
          kills++;
          victim.restartTimer = setTimeout(() => start(victim), between(RESTART_AFTER_MS));
        }
        nextKillAt = now + between(KILL_EVERY_MS);
      }
      const { rows } = await db.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM jobs WHERE status NOT IN ('DONE', 'DEAD')`,
      );
      remaining = rows[0]!.n;
      if (now - lastReport > 5_000) {
        lastReport = now;
        log(`${TOTAL_JOBS - remaining}/${TOTAL_JOBS} finished, ${kills} kills so far`);
      }
      await sleep(100);
    }
    const elapsedS = (performance.now() - startedAt) / 1000;
    log(`all jobs finished in ${elapsedS.toFixed(1)} s; stopping workers gracefully`);

    // --------------------------------------------------- graceful shutdown
    for (const s of slots) clearTimeout(s.restartTimer);
    const live = slots.map((s) => s.proc).filter((p): p is WorkerProcess => p !== null);
    for (const p of live) p.shutdown();
    const exitCodes = await Promise.all(
      live.map((p) =>
        Promise.race([p.exited, sleep(20_000).then(() => 'timeout' as const)]).then((code) => {
          if (code === 'timeout') p.kill();
          return code;
        }),
      ),
    );

    // ------------------------------------------------------------- verify
    const jobs = await db.query<JobRow>(
      'SELECT id, type, status, attempts, max_attempts, lease_version FROM jobs ORDER BY id',
    );
    const transitions = await db.query<TransitionRow>(
      `SELECT job_id, from_status, to_status, from_version, to_version, from_attempts, to_attempts, error
       FROM crash_transitions ORDER BY id`,
    );
    const executions = await db.query<{ job_id: string; n: number }>(
      'SELECT job_id, count(*)::int AS n FROM crash_executions GROUP BY job_id',
    );
    const sent = await db.query<{ job_id: string; n: number }>(
      'SELECT job_id, count(*)::int AS n FROM sent_emails GROUP BY job_id',
    );
    const report = verifyCrashRun({
      expected,
      jobs: jobs.rows,
      transitions: transitions.rows,
      executions: new Map(executions.rows.map((r) => [r.job_id, r.n])),
      emails: new Map(sent.rows.map((r) => [r.job_id, r.n])),
    });

    const violations = [...report.violations];
    if (timedOut) violations.unshift(`run did not finish within ${TIMEOUT_MS} ms`);
    exitCodes.forEach((code, i) => {
      if (code !== 0) violations.push(`a worker stopped gracefully exited with ${String(code)} (worker ${i})`);
    });
    if (workerErrors.length > 0) {
      violations.push(`workers logged ${workerErrors.length} errors, first: ${JSON.stringify(workerErrors[0])}`);
    }

    const m = report.metrics;
    const lines: [string, string | number][] = [
      ['jobs', `${m.jobs} (${EMAIL_JOBS} send_email, ${FAIL_JOBS} always_fail)`],
      ['DONE / DEAD', `${m.done} / ${m.dead}`],
      ['send_email jobs DEAD', m.emailJobsDead],
      ['jobs lost (missing or stuck)', m.jobsLost],
      ['workers killed (SIGKILL)', kills],
      ['recovered leases', m.recoveredLeases],
      ['claims', m.claims],
      ['failed attempts (handler threw)', m.failedAttempts],
      ['released on shutdown', m.releasedOnShutdown],
      ['handler executions', m.executions],
      ['repeated executions (send_email)', `${m.repeatedEmailExecutions} (${m.emailJobsRunMoreThanOnce} jobs ran more than once)`],
      ['emails recorded', m.emailsRecorded],
      ['emails recorded twice', m.duplicateEmails],
      ['"lease lost" warnings from workers', leaseLostLogs],
      ['wall time', `${elapsedS.toFixed(1)} s`],
    ];
    console.log('\nCrash test results');
    for (const [k, v] of lines) console.log(`  ${k.padEnd(36)} ${v}`);
    console.log(violations.length === 0 ? '\nPASS: no violations' : `\nFAIL: ${violations.length} violation(s)`);
    for (const v of violations) console.log(`  - ${v}`);

    await mkdir(path.join(ROOT, 'results'), { recursive: true });
    const file = path.join(ROOT, 'results', 'crash-test.json');
    await writeFile(
      file,
      JSON.stringify(
        {
          date: new Date().toISOString(),
          passed: violations.length === 0,
          settings: { TOTAL_JOBS, WORKERS, EMAIL_MAX_ATTEMPTS, FAIL_MAX_ATTEMPTS, KILL_EVERY_MS, RESTART_AFTER_MS, WORKER_ENV: { ...WORKER_ENV, DATABASE_URL: redactUrl(DATABASE_URL) } },
          machine: { platform: `${os.type()} ${os.release()}`, cpu: os.cpus()[0]?.model, cpus: os.cpus().length, node: process.version },
          kills,
          wall_time_s: Number(elapsedS.toFixed(1)),
          metrics: report.metrics,
          lease_lost_warnings: leaseLostLogs,
          violations,
        },
        null,
        2,
      ) + '\n',
    );
    log(`results saved to ${path.relative(ROOT, file)}`);
    return violations.length === 0 ? 0 : 1;
  } finally {
    await db.end();
  }
}

main().then(
  (code) => {
    process.exitCode = code;
  },
  (err: unknown) => {
    console.error('crash test could not run:', err);
    process.exitCode = 2;
  },
);
