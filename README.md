# jobqueue

A durable background job queue built on PostgreSQL. An HTTP API adds and
manages jobs and serves a small dashboard; any number of worker processes
claim jobs, run them, and record the result. Workers coordinate only through
the database: there is no broker, no leader and no shared memory.

> **Delivery guarantee: at-least-once.** Every job that is added will run to
> completion or be marked DEAD, even if workers crash, stall or lose their
> database connection. The price is that a job can occasionally run more than
> once (a worker can crash after the job's side effect but before it records
> DONE). Handlers must therefore be idempotent; see
> [At-least-once delivery](#at-least-once-delivery).

How the pieces work line by line, and what happens in each failure case, is in
**[INTERNALS.md](INTERNALS.md)**.

- [Architecture](#architecture)
- [At-least-once delivery](#at-least-once-delivery)
- [Running it](#running-it)
- [API](#api)
- [Design decisions](#design-decisions)
- [Failure cases](#failure-cases)
- [Measured results](#measured-results)
- [Limitations](#limitations)
- [Project layout](#project-layout)

## Architecture

```
  HTTP clients ──┐                                   ┌── worker process 1 ─┐
                 ▼                                   │   claim loop        │
   ┌──────────────────────────┐                      │   heartbeat (10 s)  │
   │ API server (Express)     │                      │   recovery  (5 s)   │
   │ 127.0.0.1:3000           │                      ├── worker process 2 ─┤
   │  POST/GET /jobs, /stats  │                      │   ...               │
   │  dashboard (static page) │                      ├── worker process N ─┘
   └────────────┬─────────────┘                      │
                │ INSERT, SELECT,                    │ claim:     one UPDATE … SKIP LOCKED
                │ guarded UPDATE                     │ heartbeat: extend own leases
                ▼                                    │ complete / fail: fenced UPDATE
   ┌─────────────────────────────────────────────────┴──┐ recovery:  expired leases → READY/DEAD
   │ PostgreSQL 17 (Docker, 127.0.0.1:5433)              │
   │ table jobs: the queue, the locks (leases) and the   │
   │ history, all in one place                           │
   └─────────────────────────────────────────────────────┘
```

A job's states:

```
   enqueue
      │
      ▼
   READY ─────────────── cancel (API, READY only) ──────────▶ CANCELLED
    ▲  │
    │  │ claim: attempts+1, lease_version+1, lease = now()+30 s
    │  ▼
    │ RUNNING ──────────── complete ─────────────────────────▶ DONE
    │  │
    │  ├─ handler failed, attempts left ──┐  (back to READY after
    │  ├─ lease expired, attempts left ───┤   backoff; recovery keeps
    │  ├─ released on shutdown ───────────┘   the job's place)
    │  │   (attempt refunded)
    │  └─ failed or expired on the last attempt ─────────────▶ DEAD
    │                                                            │
    └──────────────── retry (API, DEAD only, attempts reset) ────┘
```

Every arrow is a single `UPDATE` on one row whose `WHERE` clause names the
state it expects, so two processes can never both make the same move. CHECK
constraints in [`migrations/001_jobs.sql`](migrations/001_jobs.sql) reject
any impossible state the code might try to write.

## At-least-once delivery

A worker records a job's result in a separate step after the handler returns.
If the process dies between the side effect (an email sent, a charge made)
and that write, the job's lease expires and another worker runs it again.
That cannot be avoided without making the side effect and the result write
one atomic operation, which is only possible when the side effect is itself
a write to the same database.

So handlers must make repeats harmless. The demo `send_email` handler shows
the usual way: it records the email under a unique key (the job id), so a
second run finds the key and does nothing. A real email or payment provider
would be given the job id as its idempotency key.

The crash test measures this directly: across 74 worker kills, 203 email
handler runs were repeats, and the number of emails recorded twice was 0
([results](#crash-test)).

## Running it

Requirements: Node.js 24 or later, Docker (Docker Desktop on Windows/macOS).
The npm commands work the same in PowerShell, cmd and bash.

```sh
npm install
npm run db:up          # PostgreSQL 17 on 127.0.0.1:5433, waits until healthy
npm run api            # API + dashboard on http://127.0.0.1:3000
npm run worker         # start one or more, each in its own terminal
```

Migrations run automatically when the API or a worker starts
(`npm run migrate` runs them on their own). Open http://127.0.0.1:3000 for
the dashboard. Stop a worker with Ctrl+C: it stops claiming, lets running
jobs finish for up to 25 s, hands back what is left, and exits. Press Ctrl+C
twice to exit at once.

Add a job (bash or Git Bash):

```sh
curl -s -X POST http://127.0.0.1:3000/jobs -H 'content-type: application/json' \
  -d '{"type":"send_email","payload":{"to":"ana@example.com","subject":"Hi"},"idempotency_key":"welcome-ana"}'
```

PowerShell (`curl` there is an alias for something else):

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:3000/jobs -ContentType 'application/json' `
  -Body '{"type":"send_email","payload":{"to":"ana@example.com","subject":"Hi"}}'
```

The demo worker knows three job types: `send_email` (`to`, `subject`),
`flaky` (fails `fail_percent`% of the time, default 50) and `slow` (sleeps
`ms`, default 5000, and stops early when aborted). `POST /demo/orders` saves
an order and its confirmation-email job in one transaction.

### Checks

```sh
npm run typecheck      # tsc, strict
npm test               # 224 tests against a real PostgreSQL (database jobqueue_test)
npm run test:crash     # crash test, ~1-2 minutes (database jobqueue_crash)
npm run bench          # benchmark, ~11 minutes (database jobqueue_bench)
```

The tests, the crash test and the benchmark each use their own database,
created on first use, so they never touch the data in `jobqueue`.

### Configuration

Environment variables, or a `.env` file (see [`.env.example`](.env.example)).

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgres://jobqueue:jobqueue@127.0.0.1:5433/jobqueue` | |
| `HOST`, `PORT` | `127.0.0.1`, `3000` | API address. Keep it on loopback: there is no login. |
| `API_POOL_MAX` | 5 | API connections |
| `WORKER_CONCURRENCY` | 10 | jobs one worker runs at once |
| `WORKER_BATCH_SIZE` | 10 | most jobs claimed per query (never more than free slots) |
| `WORKER_POOL_MAX` | 3 | job connections per worker (plus 1 for heartbeats and recovery) |
| `LEASE_MS` | 30000 | lease length |
| `HEARTBEAT_INTERVAL_MS` | 10000 | lease renewal interval |
| `RECOVERY_INTERVAL_MS` | 5000 | expired-lease scan interval (±20% jitter) |
| `POLL_INTERVAL_MS` | 250 | idle poll interval (×0.5–1.5 jitter) |
| `RETRY_BASE_MS`, `RETRY_MAX_MS` | 1000, 300000 | backoff: first delay and cap |
| `SHUTDOWN_TIMEOUT_MS` | 25000 | how long shutdown waits for running jobs |
| `WORKER_QUERY_TIMEOUT_MS` | 10000 | client-side timeout per worker query |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`, `silent` (JSON lines) |

16 workers use 16 × 4 = 64 connections, plus 5 for the API: under
PostgreSQL's default `max_connections` of 100.

## API

All responses are JSON. Errors always look like
`{"error": {"code": "...", "message": "...", "details": ...}}`.

| Request | Success | Errors |
|---|---|---|
| `POST /jobs` `{type, payload?, priority? 0-9, max_attempts? 1-100, run_at? \| delay_ms?, idempotency_key?}` | 201 `{job, created: true}`; 200 `{job, created: false}` for a repeat of the same request with the same key | 400 `validation_error`, 409 `idempotency_conflict` (same key, different request) |
| `GET /jobs/:id` | 200 `{job}` | 400, 404 `job_not_found` |
| `GET /jobs?status=&type=&cursor=&limit=` | 200 `{jobs, next_cursor}`, newest first | 400 |
| `POST /jobs/:id/cancel` | 200 `{job}` (READY only) | 404, 409 `invalid_state` |
| `POST /jobs/:id/retry` | 200 `{job}` (DEAD only; attempts reset to 0) | 404, 409 `invalid_state` |
| `GET /stats` | counts by status, due/scheduled READY jobs, jobs/sec over 10 s and 60 s, oldest waiting job | |
| `POST /demo/orders` `{customer_email, item, amount_cents, simulate_failure?}` | 201 `{order, job}` | 400; `simulate_failure` returns 500 and saves nothing |

"Same request" for idempotency means the same type, payload (as JSON, so key
order does not matter), priority and max_attempts. The schedule is left out
on purpose: `delay_ms` is relative to "now", so a client retrying the same
request a second later would otherwise get a false conflict.

## Design decisions

**Why PostgreSQL, not Redis or Kafka.** The decisive reason is transactions.
`enqueue()` takes a database connection, so a job can be added in the same
transaction as the business data that needs it: `POST /demo/orders` saves an
order and its email job together, and a rollback removes both. With a
separate broker that needs an outbox table and a relay process, and the
window between "order saved" and "job sent" is where jobs get lost. Beyond
that: one system to run and back up instead of two; durability is the same as
the rest of your data; `FOR UPDATE SKIP LOCKED` makes concurrent claiming
cheap; and the queue is plain SQL, so the dashboard, stats and ad-hoc
debugging are just queries. The costs are a throughput ceiling set by commit
latency (about 1,500 jobs/s measured on a 4-CPU laptop) and dead rows that
VACUUM must clean up (see [Limitations](#limitations)). Kafka is built for
streams, not per-job retries, delays and cancellation; Redis would add a
second store whose durability settings decide whether jobs survive a crash.

**Leases instead of long transactions.** The claim is committed before the
handler starts. An open transaction would hold a connection for the whole job
(3 connections would mean 3 running jobs) and would stop VACUUM from cleaning
up anywhere in the database for as long as it stays open. A lease is a lock
stored in the row (`locked_by`, `lease_expires_at`) that costs nothing while
held and expires on its own if its owner dies.

**Fencing with `lease_version`.** Every claim increments `lease_version`, and
every later write by that worker (heartbeat, complete, fail, release)
requires both `status = 'RUNNING'` and the version it was given. Status alone
is not enough: a worker that stalls past its lease could wake up after the
job was recovered and re-claimed (RUNNING again) and overwrite the new run.

**Two clocks, each for what it is good at.** Lease expiry and scheduling use
the database's `now()`, the one clock every process agrees on. Each worker
also keeps a local deadline on the monotonic clock (`performance.now()`),
measured from just before the claim or heartbeat that set it was sent, and
ending 2 s before the lease would. If the worker cannot reach the database,
it aborts the handler at that deadline, before another worker can take over.
Measuring from the moment the request was sent means a slow reply can only
make the deadline early, never late.

**One-statement claim.** A `MATERIALIZED` CTE picks the jobs (`READY`, due,
`ORDER BY sort_at, id`, `LIMIT`, `FOR UPDATE SKIP LOCKED`) and an `UPDATE`
marks them `RUNNING`, at `READ COMMITTED`. SKIP LOCKED lets 20 concurrent
claimers each take different rows instead of queueing on the same one; the
test with 20 claimers and 2,000 jobs checks that no job is claimed twice.

**Priority by `sort_at`.** `sort_at = run_at − priority × 60 s`, stored as a
column and indexed with `id`. A priority 9 job goes ahead of up to 9 minutes
of priority 0 backlog, but a job that has waited longer than that goes first
anyway, so a stream of urgent jobs cannot starve old ones. One index serves
the claim in order; there is no per-priority queue to balance.

**Retries.** Attempts are counted by the claim, not by the failure, so a job
that crashes its worker every time still runs out of attempts. The delay
after attempt n is `min(5 min, 1 s × 2^(n−1))` minus a random 0–20%: jitter
spreads out jobs that failed together, and it only subtracts so the cap stays
a true maximum. After `max_attempts` (default 5) the job is DEAD.

**Writes that must not fail.** The result of a finished job is retried while
the lease is still held and the error is transient (for example the pool is
congested), so a busy worker does not cause a repeat execution. Error text is
always made storable (`\u0000` and lone surrogates would otherwise make
PostgreSQL reject the write and leave the job RUNNING). Heartbeats and
recovery use their own connection, so a pool full of slow jobs cannot starve
them.

**Idempotent enqueue without catching errors.** `INSERT … ON CONFLICT
(idempotency_key) DO NOTHING` followed by a `SELECT`. A unique-violation
error would abort the caller's transaction (and with it the order being
saved), so the code never relies on catching one.

**Small pools.** Each worker: 3 job connections and 1 control connection.
PostgreSQL connections are processes, so 16 workers stay at 64 connections.

**Safe by default for a tool with no login.** The API listens on 127.0.0.1
only; refuses requests whose `Host` is not a loopback name (DNS rebinding);
refuses state-changing requests from another site's page (`Origin` check);
the dashboard renders job data only as text (`textContent`) under a strict
Content-Security-Policy. Input that PostgreSQL cannot store (`\u0000`, lone
surrogates) is a 400, never a 500.

**Windows-friendly processes.** `SIGTERM` cannot be caught on Windows, so
workers also shut down gracefully on an IPC message or when their parent
closes the IPC channel. Tests and scripts start workers with `node` directly,
never through npm, so signals and IPC reach the worker itself.

## Failure cases

Each case is covered by a test against a real PostgreSQL; the details and the
code paths are in [INTERNALS.md › Failure cases](INTERNALS.md#c-failure-cases).

| What fails | What happens |
|---|---|
| Worker killed mid-job | Its leases expire; another worker's recovery returns the jobs to READY (or DEAD on the last attempt) and they run again. |
| Worker stalls past its lease, then wakes | Its job may already be re-claimed; its writes carry the old `lease_version` and change nothing ("lease lost"). |
| Worker loses its database connection | Heartbeats fail; at the local deadline the handler is aborted; another worker recovers the job after the lease expires. |
| Job reclaimed while the old handler still runs | The old worker's next heartbeat finds the lease gone and aborts its handler. |
| Two recovery loops at once | SKIP LOCKED: each expired job is recovered exactly once. |
| Cancel races a claim | Both are one UPDATE on the same row; the row lock lets exactly one win. |
| Handler throws, again and again | Backoff 1 s, 2 s, 4 s…; DEAD after `max_attempts`; `POST /jobs/:id/retry` revives it. |
| Handler throws something odd (`Object.create(null)`, `\u0000` in the message) | Recorded as readable text; the job never gets stuck in RUNNING. |
| API request retried by the client | Same idempotency key + same request returns the first job; different request is a 409. |
| Transaction that enqueued a job rolls back | The job is gone with it. |
| Worker shut down with jobs running | Waits up to 25 s, then aborts handlers and hands the jobs back with the attempt refunded. |
| Pool congested (more finished jobs than connections) | Result writes keep retrying while the lease is held, so the job is not run a second time. |

## Measured results

All numbers below were measured on one machine: Intel Core i3-10110U
(4 logical CPUs), 11.8 GB RAM, Windows 11 (NT 10.0.26300), Node.js
24.11.1, PostgreSQL 17.12 in Docker 29.8.2 on the same machine. Raw data:
[`results/`](results/).

### Crash test

`npm run test:crash` starts 8 worker processes on 10,000 jobs (9,500
`send_email` with `max_attempts` 25, and 500 that always fail with
`max_attempts` 3), and SIGKILLs a random worker every 0.3–1.2 s, restarting
it 0.1–0.6 s later. Leases are 2 s, heartbeats 0.5 s, recovery every 0.5 s.
A trigger records every status change in the same transaction as the change,
so the history cannot be lost with a killed process. The script checks that
nothing is missing or stuck, that every job's history is a legal sequence
with one new `lease_version` per claim, that every finished email job has
exactly one email, and exits 1 on any violation.

| | Run saved in [`results/crash-test.json`](results/crash-test.json) | Earlier run |
|---|---:|---:|
| Result | PASS | PASS |
| Workers killed | 74 | 95 |
| Jobs DONE / DEAD | 9,500 / 500 | 9,500 / 500 |
| Jobs lost (missing or stuck) | 0 | 0 |
| Leases recovered | 240 | 340 |
| Claims | 11,229 | 11,318 |
| Failed attempts (handler threw) | 1,489 | 1,478 |
| Handler executions | 11,200 | 11,264 |
| Repeated `send_email` executions | 203 (201 jobs) | 270 (266 jobs) |
| Emails recorded twice | 0 | 0 |
| Wall time | 62.2 s | 80.5 s |

Every claim is accounted for: completed + failed + recovered + released =
9,500 + 1,489 + 240 + 0 = 11,229. Claims exceed handler executions because a
worker can be killed after claiming jobs but before their handlers start.
The earlier run was made before the result-write retry change described in
[Design decisions](#design-decisions); both passed.

### Benchmark

`npm run bench`: 1, 4 and 16 worker processes × claim batch sizes 1, 10 and
50 × a no-op handler and a 20 ms handler. Each run commits 3,000 due jobs in
one INSERT and ends when the last is DONE; each configuration runs 5 times,
and every number below is the median of the 5. Worker concurrency 50, poll
interval 50 ms, otherwise production defaults. Full data, including each
run: [`results/bench.md`](results/bench.md), [`results/bench.json`](results/bench.json).

- **jobs/sec** = jobs / (last `finished_at` − `run_at`): how fast a backlog drains.
- **wait** = `started_at − run_at` per job. All 3,000 jobs arrive at once, so
  this is time spent queued behind that backlog and it grows with the
  backlog. It is not how fast an idle queue picks up a new job (that is
  bounded by the poll interval).

| handler | workers | batch | jobs/sec | min–max of 5 | p50 wait | p99 wait |
|---|---:|---:|---:|---:|---:|---:|
| no-op | 1 | 1 | 134 | 95–172 | 10.5 s | 22.2 s |
| no-op | 1 | 10 | 412 | 321–547 | 4.5 s | 7.2 s |
| no-op | 1 | 50 | 412 | 370–568 | 3.9 s | 7.1 s |
| no-op | 4 | 1 | 409 | 330–493 | 3.9 s | 7.3 s |
| no-op | 4 | 10 | 895 | 714–1,080 | 1.7 s | 3.2 s |
| no-op | 4 | 50 | 780 | 517–1,237 | 2.0 s | 3.7 s |
| no-op | 16 | 1 | 705 | 463–764 | 2.3 s | 4.2 s |
| no-op | 16 | 10 | 1,485 | 894–1,651 | 0.93 s | 1.9 s |
| no-op | 16 | 50 | 1,662 | 1,102–1,825 | 0.60 s | 1.5 s |
| 20 ms | 1 | 1 | 153 | 132–167 | 9.3 s | 19.4 s |
| 20 ms | 1 | 10 | 462 | 332–510 | 3.4 s | 6.3 s |
| 20 ms | 1 | 50 | 343 | 238–395 | 3.8 s | 8.6 s |
| 20 ms | 4 | 1 | 420 | 343–499 | 3.5 s | 7.0 s |
| 20 ms | 4 | 10 | 952 | 881–1,012 | 1.6 s | 2.9 s |
| 20 ms | 4 | 50 | 1,021 | 653–1,122 | 1.4 s | 2.7 s |
| 20 ms | 16 | 1 | 683 | 570–743 | 2.3 s | 4.3 s |
| 20 ms | 16 | 10 | 1,532 | 1,202–1,711 | 0.93 s | 1.8 s |
| 20 ms | 16 | 50 | 1,191 | 885–1,623 | 0.70 s | 2.0 s |

What the numbers show:

- **Batching the claim matters most at first.** Going from batch 1 to 10
  roughly tripled throughput for one worker (134 → 412 jobs/s) and doubled it
  for 4 and 16 workers. Batch 1 needs one claim query per job.
- **Batch 50 is not reliably better than batch 10.** Some medians went up,
  some down, and the min–max ranges overlap. In a separate one-off
  measurement (one worker, no-op, 2,000 jobs, not part of `npm run bench`),
  batch 10 always claimed full batches of 10 (200 claims), while batch 50
  averaged 17 jobs per claim (117 claims). After the first batch fills all
  50 slots, a worker can only claim as many jobs as slots have freed.
- **More workers help even on 4 CPUs**: 412 → 895 → 1,485 jobs/s for the
  no-op handler at batch 10, with diminishing returns.
- **The 20 ms handler is about as fast as the no-op.** With 50 jobs running
  at once per worker, 20 ms of waiting per job is hidden; the database round
  trips dominate.
- **Where the time goes.** On this setup a round trip to PostgreSQL took
  1.07 ms (median) and a durable one-row commit 2.67 ms (median, p99 8.2 ms),
  measured once with an ad-hoc script. Each job needs at least two commits
  (claim, complete), and completions are one commit per job.
- **Noise.** Single runs vary widely (for example 517–1,237 jobs/s for
  4 workers at batch 50) because 16 workers, PostgreSQL and Docker share 4
  logical CPUs. Treat differences smaller than the ranges as noise.

## Limitations

- **At-least-once, not exactly-once.** Handlers must be idempotent. A handler
  that ignores its AbortSignal can even keep running after its lease was
  lost, at the same time as the job's next run.
- **Dead rows and VACUUM.** PostgreSQL never updates a row in place: every
  claim, heartbeat, completion and recovery writes a new row version and
  leaves the old one dead. None of these updates can be HOT updates (each
  changes an indexed column or an index predicate), so the indexes grow too.
  Autovacuum is set to run on this table after 2% of rows change instead of
  the default 20%. Two things it cannot fix: (1) a long-running transaction
  anywhere in the database stops VACUUM from removing rows that died after it
  started, so the table and its indexes bloat and claims slow down; (2)
  finished jobs are never deleted, so the table grows forever. A real
  deployment needs a retention job (delete old DONE/CANCELLED rows in small
  batches, or partition by time and drop old partitions). Plain VACUUM makes
  space reusable but does not shrink the file; that takes `VACUUM FULL` or
  pg_repack.
- **Throughput is bounded by commits.** About 1,500 jobs/s at best on the
  test laptop. Each completion is its own transaction; completing in batches
  or `synchronous_commit = off` (risking the last few results on a database
  crash) would raise the ceiling.
- **Polling.** An idle worker polls every 125–375 ms (250 ms ± 50%
  jitter); there is no LISTEN/NOTIFY, so a new job on an idle queue waits up
  to about 375 ms instead of starting at once.
- **One PostgreSQL.** The database is a single point of failure. Leases use
  its clock; a failover to a server whose clock differs could expire leases
  early or late.
- **`GET /stats` scans the whole table** to count statuses. Fine for
  hundreds of thousands of rows; with millions it needs retention or
  approximate counts.
- **CPU-bound handlers block heartbeats.** Handlers run on the worker's event
  loop; a handler that computes for longer than the lease without yielding
  stops heartbeats and the job is recovered while it runs. Use worker threads
  for CPU-heavy work.
- **Batch claiming shrinks under load**, as measured above, because a worker
  never claims more jobs than it has free slots.
- **No authentication, rate limiting, per-type concurrency limits, job
  dependencies or cron schedules.** The API is for localhost only.
- **Cancel stops only READY jobs.** A running job cannot be cancelled.
- **A JSON payload nested about 10,000 levels deep (a ~20 KB body) returns 500
  instead of 400**: the validation library's recursion overflows. Known and
  left as is.
- **Measurement scope.** All results come from one Windows laptop with
  PostgreSQL in Docker on the same machine. The crash test kills workers
  only, never PostgreSQL itself; database connection loss is tested with a
  TCP proxy in `test/heartbeat.test.ts`. The dashboard's narrow-screen layout
  was not checked in a browser.

## Project layout

```
src/
  config.ts            environment variables, validated with zod
  db/                  pool (small, with query timeout), migrations, ensure-database
  queue/               the queue itself, all raw SQL
    enqueue.ts         idempotent insert (ON CONFLICT DO NOTHING + read)
    claim.ts           the claim statement
    complete.ts        complete / fail / release, fenced on lease_version
    lease.ts           heartbeat (extendLeases) and recovery
    backoff.ts         retry delays with jitter
    admin.ts           find, list, cancel, retry, stats
    storable-text.ts   text PostgreSQL can and cannot store
  worker/
    worker.ts          the Worker: claim loop, deadlines, heartbeat, recovery, shutdown
    run.ts             process lifecycle: pools, signals, IPC shutdown
    main.ts            the demo worker (npm run worker)
    demo-handlers.ts   send_email, flaky, slow
  api/                 Express app, schemas, error format, server
public/                the dashboard (plain HTML, CSS, JS)
migrations/            SQL, applied in order under an advisory lock
scripts/               crash test, benchmark and their worker entry points
test/                  224 Vitest tests against real PostgreSQL
results/               measured crash-test and benchmark results
```
