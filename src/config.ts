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
  // 4 connections per worker: 16 workers use 64 of PostgreSQL's 100.
  // Handlers and completions share the pool and simply queue for it.
  WORKER_POOL_MAX: intFromEnv(4, 1, 50),
  LEASE_MS: intFromEnv(30_000, 500, 3_600_000),
  POLL_INTERVAL_MS: intFromEnv(250, 10, 60_000),
  RETRY_BASE_MS: intFromEnv(1_000, 0, 3_600_000),
  RETRY_MAX_MS: intFromEnv(300_000, 0, 86_400_000),
});

export interface WorkerConfig {
  databaseUrl: string;
  workerId: string | undefined;
  concurrency: number;
  poolMax: number;
  leaseMs: number;
  pollIntervalMs: number;
  backoff: { baseMs: number; maxMs: number };
}

export function loadWorkerConfig(env: NodeJS.ProcessEnv = process.env): WorkerConfig {
  const e = workerEnvSchema.parse(env);
  return {
    databaseUrl: e.DATABASE_URL,
    workerId: e.WORKER_ID,
    concurrency: e.WORKER_CONCURRENCY,
    poolMax: e.WORKER_POOL_MAX,
    leaseMs: e.LEASE_MS,
    pollIntervalMs: e.POLL_INTERVAL_MS,
    backoff: { baseMs: e.RETRY_BASE_MS, maxMs: e.RETRY_MAX_MS },
  };
}
