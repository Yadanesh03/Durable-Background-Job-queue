import { existsSync } from 'node:fs';
import { z } from 'zod';

// Optional .env file, read without a dependency. Values already present in
// the real environment take precedence over the file.
if (existsSync('.env')) process.loadEnvFile('.env');

export const DEFAULT_DATABASE_URL = 'postgres://jobqueue:jobqueue@127.0.0.1:5433/jobqueue';

const intFromEnv = (def: number, min: number, max: number) =>
  z.coerce.number().int().min(min).max(max).default(def);

const apiEnvSchema = z.object({
  DATABASE_URL: z.string().min(1).default(DEFAULT_DATABASE_URL),
  // Loopback by default: there is no login, so the API must not be reachable
  // from other machines unless someone deliberately changes this.
  HOST: z.string().min(1).default('127.0.0.1'),
  PORT: intFromEnv(3000, 0, 65535),
  // Small pools are what let 16 workers plus the API fit comfortably inside
  // PostgreSQL's default max_connections of 100.
  API_POOL_MAX: intFromEnv(5, 1, 50),
});

export interface ApiConfig {
  databaseUrl: string;
  host: string;
  port: number;
  poolMax: number;
}

export function loadApiConfig(env: NodeJS.ProcessEnv = process.env): ApiConfig {
  const e = apiEnvSchema.parse(env);
  return { databaseUrl: e.DATABASE_URL, host: e.HOST, port: e.PORT, poolMax: e.API_POOL_MAX };
}

const workerEnvSchema = z.object({
  DATABASE_URL: z.string().min(1).default(DEFAULT_DATABASE_URL),
  WORKER_ID: z.string().min(1).max(200).optional(),
  WORKER_CONCURRENCY: intFromEnv(10, 1, 1000),
  // Jobs per claim query; never more than the worker's free slots.
  WORKER_BATCH_SIZE: intFromEnv(10, 1, 1000),
  // Job connections per worker (claims, completions, handlers), plus one
  // dedicated control connection for heartbeats and recovery: 3 + 1 = 4,
  // so 16 workers use 64 of PostgreSQL's 100.
  WORKER_POOL_MAX: intFromEnv(3, 1, 50),
  LEASE_MS: intFromEnv(30_000, 500, 3_600_000),
  HEARTBEAT_INTERVAL_MS: intFromEnv(10_000, 50, 3_600_000),
  RECOVERY_INTERVAL_MS: intFromEnv(5_000, 50, 3_600_000),
  POLL_INTERVAL_MS: intFromEnv(250, 10, 60_000),
  RETRY_BASE_MS: intFromEnv(1_000, 0, 3_600_000),
  RETRY_MAX_MS: intFromEnv(300_000, 0, 86_400_000),
  SHUTDOWN_TIMEOUT_MS: intFromEnv(25_000, 0, 3_600_000),
  // A query that gets no answer for this long fails, and its connection is
  // discarded, so a silently dropped network cannot hang the worker.
  WORKER_QUERY_TIMEOUT_MS: intFromEnv(10_000, 100, 600_000),
});

export interface WorkerConfig {
  databaseUrl: string;
  workerId: string | undefined;
  concurrency: number;
  batchSize: number;
  poolMax: number;
  leaseMs: number;
  heartbeatIntervalMs: number;
  recoveryIntervalMs: number;
  pollIntervalMs: number;
  backoff: { baseMs: number; maxMs: number };
  shutdownTimeoutMs: number;
  queryTimeoutMs: number;
}

export function loadWorkerConfig(env: NodeJS.ProcessEnv = process.env): WorkerConfig {
  const e = workerEnvSchema.parse(env);
  return {
    databaseUrl: e.DATABASE_URL,
    workerId: e.WORKER_ID,
    concurrency: e.WORKER_CONCURRENCY,
    batchSize: e.WORKER_BATCH_SIZE,
    poolMax: e.WORKER_POOL_MAX,
    leaseMs: e.LEASE_MS,
    heartbeatIntervalMs: e.HEARTBEAT_INTERVAL_MS,
    recoveryIntervalMs: e.RECOVERY_INTERVAL_MS,
    pollIntervalMs: e.POLL_INTERVAL_MS,
    backoff: { baseMs: e.RETRY_BASE_MS, maxMs: e.RETRY_MAX_MS },
    shutdownTimeoutMs: e.SHUTDOWN_TIMEOUT_MS,
    queryTimeoutMs: e.WORKER_QUERY_TIMEOUT_MS,
  };
}
