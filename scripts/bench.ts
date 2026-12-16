// npm run bench
//
// Measures throughput and queueing delay for 1, 4 and 16 worker processes x
// claim batch sizes 1, 10 and 50 x a no-op and a 20 ms handler. Each
// configuration runs 5 times; the reported value is the median of the 5.
//
// What one run measures: the workers are started and idle; one INSERT then
// commits BENCH_JOBS due jobs at once (a backlog), and the run ends when the
// last one is DONE. All times come from the database clock.
//   jobs/sec  = jobs / (last finished_at - run_at)          drain rate of a backlog
//   wait      = started_at - run_at per job (p50, p99)       time spent queued behind it
// With a backlog, wait grows with the backlog's size; it is not the pickup
// latency of an idle queue (that is bounded by POLL_INTERVAL_MS).
//
// Settings (environment): BENCH_JOBS, BENCH_RUNS, BENCH_WORKERS ("1,4,16"),
// BENCH_BATCHES ("1,10,50"), BENCH_HANDLERS ("noop,sleep20"),
// BENCH_CONCURRENCY, BENCH_DATABASE_URL (default: database "jobqueue_bench").
import { execFileSync } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import { ensureDatabase } from '../src/db/ensure-database.ts';
import { migrate } from '../src/db/migrate.ts';
import { redactUrl, siblingDatabaseUrl } from './lib/db.ts';
import { median, round } from './lib/stats.ts';
import { ROOT, spawnWorkerProcess, type WorkerProcess } from './lib/worker-process.ts';

const intEnv = (name: string, fallback: number) => {
  const v = process.env[name];
  const n = v === undefined ? fallback : Number(v);
  if (!Number.isInteger(n) || n <= 0) throw new Error(`${name} must be a positive integer, got ${v}`);
  return n;
};
const listEnv = (name: string, fallback: string) => (process.env[name] ?? fallback).split(',').map((s) => s.trim()).filter(Boolean);

const DATABASE_URL = siblingDatabaseUrl('jobqueue_bench', process.env.BENCH_DATABASE_URL);
const JOBS = intEnv('BENCH_JOBS', 3_000);
const RUNS = intEnv('BENCH_RUNS', 5);
const CONCURRENCY = intEnv('BENCH_CONCURRENCY', 50); // >= the largest batch, so a batch of 50 can actually be claimed
const WORKER_COUNTS = listEnv('BENCH_WORKERS', '1,4,16').map(Number);
const BATCH_SIZES = listEnv('BENCH_BATCHES', '1,10,50').map(Number);
const HANDLERS = listEnv('BENCH_HANDLERS', 'noop,sleep20');
const RUN_TIMEOUT_MS = 10 * 60_000;
for (const h of HANDLERS) if (h !== 'noop' && h !== 'sleep20') throw new Error(`unknown handler ${h}`);

/** Everything else is the production default (pool of 3 + 1 control connection, 30 s lease). */
const WORKER_ENV = {
  DATABASE_URL,
  LOG_LEVEL: 'warn',
  WORKER_CONCURRENCY: String(CONCURRENCY),
  // Idle workers poll this often. Each run starts from an idle queue, so this
  // bounds how late the first claim can be; kept low so it does not dominate.
  POLL_INTERVAL_MS: '50',
};

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const log = (msg: string) => console.log(`[bench ${new Date().toISOString().slice(11, 19)}] ${msg}`);

interface RunResult {
  jobs_per_sec: number;
  p50_wait_ms: number;
  p99_wait_ms: number;
  drain_s: number;
}

interface ConfigResult {
  workers: number;
  batch_size: number;
  handler: string;
  runs: RunResult[];
  median: RunResult;
  jobs_per_sec_min: number;
  jobs_per_sec_max: number;
}

async function oneRun(db: pg.Pool, type: string): Promise<RunResult> {
  await db.query('TRUNCATE jobs RESTART IDENTITY');
  // One statement, one commit: the whole backlog becomes visible at once.
  await db.query(
    `INSERT INTO jobs (type, payload, run_at, sort_at)
     SELECT $1, '{}', now(), now() FROM generate_series(1, $2::int)`,
    [type, JOBS],
  );
  const started = performance.now();
  for (;;) {
    const { rows } = await db.query<{ n: number }>(`SELECT count(*)::int AS n FROM jobs WHERE status <> 'DONE'`);
    if (rows[0]!.n === 0) break;
    if (performance.now() - started > RUN_TIMEOUT_MS) throw new Error(`run did not finish in ${RUN_TIMEOUT_MS} ms`);
    await sleep(25);
  }
  const { rows } = await db.query<{ n: number; retried: number; drain_s: number; p50: number; p99: number }>(
    `SELECT count(*)::int AS n,
            count(*) FILTER (WHERE attempts <> 1)::int AS retried,
            extract(epoch FROM max(finished_at) - min(run_at))::float8 AS drain_s,
            percentile_disc(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM started_at - run_at) * 1000)::float8 AS p50,
            percentile_disc(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - run_at) * 1000)::float8 AS p99
     FROM jobs`,
  );
  const r = rows[0]!;
  // Each job should run exactly once here (no failures, no crashes); a retry
  // would mean the measurement includes something other than the happy path.
  if (r.n !== JOBS || r.retried !== 0) throw new Error(`unexpected run: ${r.n} jobs, ${r.retried} retried`);
  return { jobs_per_sec: JOBS / r.drain_s, p50_wait_ms: r.p50, p99_wait_ms: r.p99, drain_s: r.drain_s };
}

async function runConfig(db: pg.Pool, workers: number, batchSize: number, handler: string): Promise<ConfigResult> {
  const procs: WorkerProcess[] = [];
  const errors: Record<string, unknown>[] = [];
  for (let i = 0; i < workers; i++) {
    procs.push(
      spawnWorkerProcess({
        entry: 'scripts/bench/worker.ts',
        env: { ...WORKER_ENV, WORKER_BATCH_SIZE: String(batchSize), WORKER_ID: `bench-w${i}` },
        onLog: (e) => {
          if (e.level === 'error' || e.level === 'warn') errors.push(e);
        },
      }),
    );
  }
  try {
    await Promise.all(procs.map((p) => p.ready));
    const runs: RunResult[] = [];
    for (let r = 0; r < RUNS; r++) runs.push(await oneRun(db, `bench_${handler}`));
    if (errors.length > 0) throw new Error(`workers logged ${errors.length} warnings/errors, first: ${JSON.stringify(errors[0])}`);
    const pick = (k: keyof RunResult) => median(runs.map((x) => x[k]));
    const jps = runs.map((x) => x.jobs_per_sec);
    return {
      workers,
      batch_size: batchSize,
      handler,
      runs: runs.map((x) => ({
        jobs_per_sec: round(x.jobs_per_sec),
        p50_wait_ms: round(x.p50_wait_ms, 1),
        p99_wait_ms: round(x.p99_wait_ms, 1),
        drain_s: round(x.drain_s, 3),
      })),
      median: {
        jobs_per_sec: round(pick('jobs_per_sec')),
        p50_wait_ms: round(pick('p50_wait_ms'), 1),
        p99_wait_ms: round(pick('p99_wait_ms'), 1),
        drain_s: round(pick('drain_s'), 3),
      },
      jobs_per_sec_min: round(Math.min(...jps)),
      jobs_per_sec_max: round(Math.max(...jps)),
    };
  } finally {
    for (const p of procs) p.shutdown();
    await Promise.all(
      procs.map((p) => Promise.race([p.exited, sleep(30_000).then(() => p.kill())])),
    );
  }
}

async function machineDetails(db: pg.Pool) {
  const pgInfo = await db.query<{ version: string; max_connections: string; shared_buffers: string }>(
    `SELECT current_setting('server_version') AS version,
            current_setting('max_connections') AS max_connections,
            current_setting('shared_buffers') AS shared_buffers`,
  );
  let docker: string | null = null;
  try {
    docker = execFileSync('docker', ['version', '--format', '{{.Server.Version}}'], { timeout: 10_000, encoding: 'utf8' }).trim();
  } catch {
    // Docker CLI not available: the database may not run in Docker at all.
  }
  const cpus = os.cpus();
  return {
    os: `${os.type()} ${os.release()} (${os.platform()} ${os.arch()})`,
    cpu: cpus[0]?.model.trim() ?? 'unknown',
    logical_cpus: cpus.length,
    memory_gb: round(os.totalmem() / 1024 ** 3, 1),
    node: process.version,
    postgres: pgInfo.rows[0]!.version,
    postgres_max_connections: Number(pgInfo.rows[0]!.max_connections),
    postgres_shared_buffers: pgInfo.rows[0]!.shared_buffers,
    docker_server: docker,
    database_host: new URL(DATABASE_URL).host,
  };
}

function markdownTable(results: ConfigResult[]): string {
  const head = '| handler | workers | batch | jobs/sec (median) | jobs/sec (min–max) | p50 wait ms | p99 wait ms |\n|---|---:|---:|---:|---:|---:|---:|';
  const rows = results.map(
    (r) =>
      `| ${r.handler} | ${r.workers} | ${r.batch_size} | ${r.median.jobs_per_sec} | ${r.jobs_per_sec_min}–${r.jobs_per_sec_max} | ${r.median.p50_wait_ms} | ${r.median.p99_wait_ms} |`,
  );
  return [head, ...rows].join('\n');
}

async function main(): Promise<void> {
  log(`database ${redactUrl(DATABASE_URL)}`);
  await ensureDatabase(DATABASE_URL);
  await migrate(DATABASE_URL);
  const db = new pg.Pool({ connectionString: DATABASE_URL, max: 2, application_name: 'jobqueue-bench' });
  try {
    const machine = await machineDetails(db);
    log(`machine: ${machine.cpu}, ${machine.logical_cpus} logical CPUs, ${machine.memory_gb} GB, ${machine.os}, PostgreSQL ${machine.postgres}`);
    const total = HANDLERS.length * WORKER_COUNTS.length * BATCH_SIZES.length;
    log(`${total} configurations x ${RUNS} runs x ${JOBS} jobs (worker concurrency ${CONCURRENCY})`);

    const started = performance.now();
    const results: ConfigResult[] = [];
    for (const handler of HANDLERS) {
      for (const workers of WORKER_COUNTS) {
        for (const batch of BATCH_SIZES) {
          const r = await runConfig(db, workers, batch, handler);
          results.push(r);
          log(
            `${handler.padEnd(7)} workers=${String(workers).padStart(2)} batch=${String(batch).padStart(2)}: ` +
              `${r.median.jobs_per_sec} jobs/s (${r.jobs_per_sec_min}–${r.jobs_per_sec_max}), ` +
              `wait p50 ${r.median.p50_wait_ms} ms, p99 ${r.median.p99_wait_ms} ms`,
          );
        }
      }
    }
    await db.query('TRUNCATE jobs RESTART IDENTITY');

    const output = {
      date: new Date().toISOString(),
      duration_s: round((performance.now() - started) / 1000),
      method: {
        jobs_per_run: JOBS,
        runs_per_config: RUNS,
        reported: 'median of the runs, per metric',
        jobs_per_sec: 'jobs / (last finished_at - run_at): drain rate of a backlog committed in one INSERT',
        wait: 'started_at - run_at per job (database clock), p50 and p99 within a run: time queued behind that backlog, not idle pickup latency',
        worker_settings: { ...WORKER_ENV, DATABASE_URL: redactUrl(DATABASE_URL), pool: '3 job connections + 1 control (default)', lease_ms: 30000 },
      },
      machine,
      results,
    };
    await mkdir(path.join(ROOT, 'results'), { recursive: true });
    const jsonFile = path.join(ROOT, 'results', 'bench.json');
    const mdFile = path.join(ROOT, 'results', 'bench.md');
    await writeFile(jsonFile, JSON.stringify(output, null, 2) + '\n');
    await writeFile(
      mdFile,
      `# Benchmark results\n\n` +
        `Measured ${output.date} by \`npm run bench\` (took ${output.duration_s} s).\n\n` +
        `## Machine\n\n` +
        Object.entries(machine).map(([k, v]) => `- ${k}: ${v ?? 'n/a'}`).join('\n') +
        `\n\n## Method\n\n` +
        `- ${JOBS} jobs per run, committed at once as a backlog; ${RUNS} runs per configuration; each value is the median of the ${RUNS} runs.\n` +
        `- jobs/sec = jobs / (last finished_at − run_at). Wait = started_at − run_at per job. Database clock throughout.\n` +
        `- Wait is time queued behind the backlog, so it scales with the backlog size; it is not the pickup latency of an idle queue.\n` +
        `- Worker concurrency ${CONCURRENCY}, poll interval ${WORKER_ENV.POLL_INTERVAL_MS} ms, otherwise production defaults (pool 3 + 1, 30 s lease).\n` +
        `- Workers and PostgreSQL share one machine, so more workers also means more CPU contention.\n\n` +
        `## Results\n\n` +
        markdownTable(results) +
        '\n',
    );
    console.log('\n' + markdownTable(results) + '\n');
    log(`saved ${path.relative(ROOT, jsonFile)} and ${path.relative(ROOT, mdFile)}`);
  } finally {
    await db.end();
  }
}

main().catch((err: unknown) => {
  console.error('benchmark failed:', err);
  process.exitCode = 1;
});
