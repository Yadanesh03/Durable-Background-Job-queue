# jobqueue internals

How the queue works, from the inside. The [README](README.md) covers what it
does and why; this document follows one job through the code, explains the
four statements that make the queue correct line by line, and walks through
what happens when things fail.

- [a. Life of a job](#a-life-of-a-job)
- [b. The four statements, line by line](#b-the-four-statements-line-by-line)
  - [Claim](#claim)
  - [Complete (and fail)](#complete-and-fail)
  - [Heartbeat](#heartbeat)
  - [Recovery](#recovery)
- [c. Failure cases](#c-failure-cases)

Two ideas carry the whole design; keep them in mind while reading.

1. **A lease is a lock stored in the row.** `status = 'RUNNING'`, `locked_by`
   and `lease_expires_at` say who holds a job and until when. Nothing else
   needs to be running for the lock to exist, and nothing needs to happen for
   it to end: it just expires.
2. **`lease_version` is a fencing token.** Every claim increments it. Every
   later write by the claiming worker says "only if the version is still the
   one I was given". A worker that lost its lease can still send writes, but
   they match no row.

## a. Life of a job

Following one `send_email` job from the HTTP request to DONE. File and
function names are given so you can read along.

**1. The request arrives.** `POST /jobs` is handled in `createApp()` in
`src/api/app.ts`. Before the route runs, three middlewares check it:
`requireLoopbackHost` (the `Host` header must name localhost; stops DNS
rebinding), `requireSameOriginForWrites` (a browser page from another site
may not change jobs) and `express.json` (body at most 256 KB). The route
parses the body with `createJobBody` from `src/api/schemas.ts`. That schema
also rejects text PostgreSQL cannot store (`\u0000`, lone surrogates), so
such input is a 400 instead of a database error.

**2. The job is inserted.** `enqueue()` in `src/queue/enqueue.ts` runs one
`INSERT … SELECT … ON CONFLICT (idempotency_key) DO NOTHING RETURNING`.
`run_at` is computed by the database: `now()` plus `delay_ms`, or the given
`run_at` but never earlier than `now()` (a backdated job could otherwise jump
the priority order). `sort_at` is `run_at − priority minutes`. If the insert
returned nothing, the key already exists: a `SELECT` reads that job and
compares type, payload, priority and max_attempts. Same request: the existing
job comes back (`200`, `created: false`). Different request:
`IdempotencyConflictError`, which `errorHandler()` in `src/api/errors.ts`
turns into a 409.

`enqueue()` takes any connection, including one inside a transaction.
`POST /demo/orders` uses `withTransaction()` from `src/db/pool.ts` to insert
the order and call `enqueue(client, …)` in one transaction, so either both
exist or neither does.

The job is now `READY`, with `attempts = 0` and `lease_version = 0`.

**3. A worker process is running.** `npm run worker` runs
`src/worker/main.ts`, which calls `runWorkerProcess(demoHandlers)` in
`src/worker/run.ts`. That function loads the config (`loadWorkerConfig()` in
`src/config.ts`), runs migrations (idempotent, under an advisory lock),
creates two pools (3 connections for jobs, 1 "control" connection for
heartbeats and recovery), constructs a `Worker` (`src/worker/worker.ts`)
and calls `start()`. It also installs the shutdown triggers: SIGINT, SIGTERM,
an IPC `{type: 'shutdown'}` message, and the IPC channel closing.

`Worker.start()` launches three independent activities: `claimLoop()`,
`scheduleHeartbeat()` (every 10 s) and `scheduleRecovery(0)` (now, then every
5 s ± 20%).

**4. The job is claimed.** `claimLoop()` computes `free = concurrency −
active.size` and asks for `limit = min(batchSize, free)` jobs. It never asks
for more than it can start, because a claimed job's lease starts ticking at
once. It reads `sentAt = performance.now()` and then calls `claimJobs()` in
`src/queue/claim.ts` ([explained below](#claim)). The claim commits before it
returns. The job is now `RUNNING`, `attempts = 1`, `lease_version = 1`,
`lease_expires_at = now() + 30 s` on the database clock.

If no job came back, the loop sleeps `pollIntervalMs × (0.5–1.5)` and tries
again; a finishing job wakes it early through `wake()`.

**5. The job is started.** `startJob(job, sentAt)` creates an `ActiveJob`
entry: the job, its `LeaseRef` (`{id, leaseVersion}`), an `AbortController`,
`phase: 'running'` and `lease: 'held'`. `renewLease(entry, sentAt)` sets the
local deadline to `sentAt + leaseMs − safetyMarginMs` (30 s − 2 s) and arms
a timer for `onDeadline()`. The deadline is measured from before the claim
was sent, and the database started the lease no earlier than that, so it can
only be early, never late. The entry goes into `active` (keyed
`"id:lease_version"`) and `execute(entry)` starts.

**6. The handler runs.** `execute()` looks up the handler with
`Object.hasOwn(handlers, job.type)` (so a type like `constructor` cannot
reach `Object.prototype`) and calls it with a `JobContext`: `id`, `type`,
`payload`, `attempt`, `maxAttempts`, `signal`, `db` and a child `logger`.
`sendEmail()` in `src/worker/demo-handlers.ts` inserts into `sent_emails`
with `ON CONFLICT (job_id) DO NOTHING`, which makes a repeat run harmless.

**7. Meanwhile, heartbeats.** Every 10 s, `heartbeat()` collects every entry
with `lease === 'held'` and renews them all in one statement,
`extendLeases()` in `src/queue/lease.ts` ([explained below](#heartbeat)), on
the control pool. Each renewed entry gets `renewLease(entry, sentAt)`, which
moves its local deadline forward. A running entry that was not renewed has
lost its lease: it is marked `'lost'` and its handler is aborted with
`LeaseLostError`.

**8. The result is written.** When the handler settles, `execute()` sets
`phase = 'finalizing'` and chooses one write, each fenced on
`lease_version` and sent through `persist()`:

- success: `completeJob()` in `src/queue/complete.ts` → `DONE`;
- aborted for shutdown (`WorkerShutdownError`): `releaseJob()` → `READY`,
  with the attempt refunded;
- anything else: `failJob()` with `describeError(error)` as the message and
  `computeBackoffMs(job.attempts)` from `src/queue/backoff.ts` as the delay
  → `READY` again later, or `DEAD` if that was the last attempt.

`persist()` retries a failed write: always 3 times, and beyond that for as
long as the error is transient (`isTransientDbError()`) and the lease is
still held, because giving up means the job will run again after its lease
expires. If the write matches no row, the lease was lost: it logs
"lease lost" and does nothing else.

**9. Clean-up.** The `finally` in `startJob()` clears the deadline timer,
removes the entry from `active` and calls `wake()`, so `claimLoop()` can
claim into the freed slot at once.

**10. Elsewhere, recovery.** Every few seconds, each worker's
`recoverOnce()` calls `recoverExpiredLeases()` in `src/queue/lease.ts`
([explained below](#recovery)) in batches of 100 until a batch comes back
short. This is how jobs held by dead workers come back.

**11. Afterwards.** `GET /jobs/:id` (`findJob()` in `src/queue/admin.ts`)
shows the job as `DONE` with `started_at` and `finished_at`. Had it gone
`DEAD`, `POST /jobs/:id/retry` (`retryDeadJob()`) would put it back to
`READY` with `attempts = 0`, due now, its last error kept for reference.

## b. The four statements, line by line

### Claim

`CLAIM_SQL` in `src/queue/claim.ts`, run by `claimJobs()` on its own
(autocommit) at READ COMMITTED. Parameters: `$1` worker id, `$2` limit,
`$3` lease length in ms.

```sql
WITH picked AS MATERIALIZED (
```
A CTE that picks the jobs, forced to run once as its own step. Without
`MATERIALIZED`, PostgreSQL may inline it into the `UPDATE` as a join and
evaluate it more than once, and then `LIMIT` no longer bounds how many rows
get locked and updated.

```sql
  SELECT id
  FROM jobs
  WHERE status = 'READY'
```
Only waiting jobs. This predicate matches the partial index
`jobs_ready_sort_idx … WHERE status = 'READY'`, which holds only the READY
rows, however many finished rows the table has.

```sql
    AND sort_at <= now()
    AND run_at <= now()
```
Only due jobs, on the database clock. `run_at <= now()` is the real rule.
`sort_at <= now()` follows from it (`sort_at` is never later than `run_at`),
but stating it lets the index scan stop at the first `sort_at` in the future
instead of reading every READY row.

```sql
  ORDER BY sort_at, id
```
Queue order: earliest `sort_at` first (priority is already folded into it),
`id` to break ties. This is exactly the order of `jobs_ready_sort_idx`, so
PostgreSQL can read the rows in order from the index and stop after `LIMIT`
of them (a test checks with EXPLAIN that the plan uses that index).

```sql
  LIMIT $2
```
At most as many jobs as the worker has free slots.

```sql
  FOR UPDATE SKIP LOCKED
)
```
Lock each picked row; if another transaction already holds a row's lock (a
concurrent claim, a cancel, a recovery), skip it instead of waiting. 20
workers claiming at once each get different rows and none of them queue
behind another. Two claimers can never both hold one row's lock, so they can
never both claim it.

```sql
UPDATE jobs AS j
SET status           = 'RUNNING',
    locked_by        = $1,
```
Take the job. `locked_by` is a label for people and logs; correctness never
depends on it.

```sql
    lease_expires_at = now() + $3::double precision * interval '1 millisecond',
```
The lease ends 30 s from now on the database clock, the clock every process
shares.

```sql
    attempts         = j.attempts + 1,
```
The attempt is counted when it starts, not when it fails. A job that crashes
its worker every time therefore still runs out of attempts instead of
looping forever. The CHECK `jobs_ready_has_attempts_left` guarantees a READY
job always has an attempt left, so this can never exceed `max_attempts`.

```sql
    -- New fencing token for this claim. Anything still holding the previous
    -- value (a worker that stalled and lost its lease) is now locked out.
    lease_version    = j.lease_version + 1,
    started_at       = now()
FROM picked
WHERE j.id = picked.id
  AND j.status = 'READY'
```
The new version identifies this claim and only this claim. The
`status = 'READY'` re-check is guaranteed by the row lock already; it costs
nothing and keeps the statement correct if the CTE is ever changed.

```sql
RETURNING ${jobColumns('j')}
```
The claimed rows, with their new `lease_version`, which the worker keeps as
its `LeaseRef`. `RETURNING` has no defined order, so `claimJobs()` sorts the
rows back into `sort_at, id` order in JavaScript.

Why READ COMMITTED: if a picked row changed after the statement's snapshot
(say a cancel committed meanwhile), locking it makes PostgreSQL re-read the
newest version and re-check the `WHERE` clause, dropping the row if it no
longer qualifies. Under REPEATABLE READ the same situation is a
serialization error instead.

Why commit before the handler: the claim is a short transaction. An open
transaction for the whole job would hold a connection per running job and
stop VACUUM from removing dead rows anywhere in the database while it lasts.

### Complete (and fail)

`completeJob()` in `src/queue/complete.ts`. Parameters: `$1` job id, `$2`
the `lease_version` from the claim.

```sql
UPDATE jobs
SET status = 'DONE',
    finished_at = now(),
    locked_by = NULL,
    lease_expires_at = NULL
```
Finish the job and clear the lease. The CHECK `jobs_lease_only_while_running`
requires the lease columns to be empty in every state but RUNNING, so
forgetting to clear them would be rejected, not stored.

```sql
WHERE id = $1
  AND status = 'RUNNING'
```
Only a job that is still running. If recovery already returned it to READY,
or it was completed some other way, nothing matches.

```sql
  AND lease_version = $2
```
Only if the job is still on **this** claim. This is the line that makes a
stale worker harmless. Picture worker A claiming the job (version 1), then
freezing for a minute. Its lease expires, recovery returns the job to READY,
worker B claims it (version 2), and the job is RUNNING again. When A wakes
up and tries to complete, `status = 'RUNNING'` is true, but `lease_version
= 1` is not. A's write changes nothing and B's run is untouched.

```
return rowCount === 1;
```
`false` means the lease was lost. The worker logs "lease lost" and does
nothing else: the job belongs to someone else now, and "fixing" the row
would overwrite their work.

`failJob()` uses the same fence with a different `SET`: if `attempts >=
max_attempts` the job goes `DEAD` (with `finished_at`); otherwise it goes
`READY` with `run_at = now() + delay` and `sort_at = run_at − priority
minutes`, so the retry waits its backoff and then queues fairly. The error
text is passed through `toStorableText()` first, so the write itself can
never be rejected. `releaseJob()` (used on shutdown) goes back to `READY`
with `attempts − 1`, keeping the job's place in the queue.

### Heartbeat

`extendLeases()` in `src/queue/lease.ts`, called by `Worker.heartbeat()` on
the control pool for every lease the worker holds. Parameters: `$1` array of
job ids, `$2` array of lease versions, `$3` lease length.

```sql
UPDATE jobs AS j
SET lease_expires_at = now() + $3::double precision * interval '1 millisecond'
```
Push the lease 30 s past the database's now.

```sql
FROM unnest($1::bigint[], $2::int[]) AS h(id, lease_version)
```
All of the worker's leases in one statement: two parallel arrays become a
table of `(id, lease_version)` pairs. One round trip whether the worker holds
1 job or 50.

```sql
WHERE j.id = h.id
  AND j.lease_version = h.lease_version
```
Only claims this worker still holds; a job re-claimed by someone else has a
higher version and is not touched.

```sql
  AND j.status = 'RUNNING'
```
Not jobs that were recovered, completed or failed.

```sql
  AND j.lease_expires_at > now()
```
Not leases that have already expired, even if recovery has not run yet.
Once a lease has expired it belongs to recovery. Without this line, a worker
that stalled past its lease could wake up and revive a lease that every
other worker already treats as dead.

```sql
RETURNING j.id, j.lease_version
```
The claims that were renewed. Anything the worker asked for that is missing
from this list is lost.

In the worker (`heartbeat()` in `src/worker/worker.ts`):

- `sentAt = performance.now()` is read before sending. Each renewed entry
  gets `renewLease(entry, sentAt)`, which sets the local deadline to
  `sentAt + 30 s − 2 s`. It only ever moves a deadline forward, because two
  heartbeats can overlap and answer out of order.
- A running entry missing from the result is marked `lease: 'lost'` and its
  handler is aborted with `LeaseLostError`: the job may already be running
  elsewhere, so further work is wasted.
- If the statement fails (database unreachable), nothing changes. The
  deadlines stay where they were, and `onDeadline()` aborts each handler
  with `LeaseDeadlineError` when its own deadline passes, before the lease
  can expire on the database and be recovered by someone else.
- Heartbeats run on a fixed cadence (`scheduleHeartbeat()`), not "10 s after
  the previous one finished", so one stuck on a dead connection does not
  delay the next. At most 2 are in flight. The constructor requires
  `heartbeatIntervalMs × 2 < leaseMs − margin`, so one lost heartbeat never
  costs a lease.

### Recovery

`RECOVER_SQL` in `src/queue/lease.ts`, run by `recoverExpiredLeases()` from
`Worker.recoverOnce()` on every worker. Parameter: `$1` batch size (100).

```sql
WITH expired AS MATERIALIZED (
  SELECT id, locked_by
  FROM jobs
  WHERE status = 'RUNNING'
    AND lease_expires_at < now()
```
Running jobs whose lease ended on the database clock. The partial index
`jobs_running_lease_idx` holds only RUNNING rows, ordered by expiry.

```sql
  ORDER BY lease_expires_at
  LIMIT $1
```
Longest-expired first, at most 100 per statement, so one call never locks or
rewrites a huge number of rows at once.

```sql
  FOR UPDATE SKIP LOCKED
)
```
This is what makes recovery safe with many workers running it at once. Two
recoverers never lock the same row, so each expired job is recovered exactly
once. A recoverer also never waits on a row that its owner is completing or
heartbeating at that moment; it skips it and looks again next round.

```sql
UPDATE jobs AS j
SET status           = CASE WHEN j.attempts >= j.max_attempts THEN 'DEAD' ELSE 'READY' END,
    finished_at      = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
```
Back to the queue, or DEAD if the expired claim was the last attempt. The
claim already counted that attempt, so a job that kills its worker every
time ends up DEAD instead of looping.

```sql
    last_error       = format('lease expired: worker %s stopped renewing it (crashed, stalled or lost its database connection)', expired.locked_by),
```
A readable reason, naming the worker that held it.

```sql
    locked_by        = NULL,
    lease_expires_at = NULL
```
Clear the lease (required by the CHECK for non-RUNNING rows).
`lease_version` is not changed: the old owner's writes already fail on
`status = 'RUNNING'`, and the next claim increments the version, so they
keep failing after the job is RUNNING again. `run_at` and `sort_at` are not
changed either: the job keeps its place near the front of the queue.

```sql
FROM expired
WHERE j.id = expired.id
  AND j.status = 'RUNNING'
  AND j.lease_expires_at < now()
```
Re-check under the lock. Between the CTE's snapshot and the lock, the owner
might have completed the job or renewed the lease; then the row no longer
qualifies and is left alone.

```sql
RETURNING j.id, j.status, expired.locked_by AS previous_owner, j.lease_version
```
What was recovered, for the log line `lease recovered` (logged at `warn` by
`recoverOnce()`).

In the worker, `recoverOnce()` repeats the statement while it returns a full
batch of 100, so a large crash (many expired leases) is cleaned up in one
round, and stops early if the worker is shutting down. Recovery runs on the
control connection, so a worker whose job connections are all busy still
recovers other workers' jobs.

## c. Failure cases

Each case names what happens, where in the code, and the test that shows it.
All tests run against a real PostgreSQL.

**1. A worker process is killed in the middle of a job.** No code runs in
the dying process; its database connections close, and PostgreSQL rolls
back anything it had in flight. The job stays `RUNNING` with a lease nobody
renews. Up to 30 s later the lease expires, and the next `recoverOnce()` on
any worker returns it to `READY` (or `DEAD` on its last attempt), with
`last_error` naming the dead worker. Another worker claims it with
`lease_version + 1` and runs it again. *Tests:* "a job held by a SIGKILLed
worker is recovered and finished by another worker" (`shutdown.test.ts`);
"a job whose worker died is recovered and completed by another worker"
(`heartbeat.test.ts`); and the crash test (74 kills, nothing lost).

**2. A worker stalls past its lease and then wakes up.** A long GC pause, a
suspended laptop, a debugger. While it is frozen the job is recovered and
possibly re-claimed. When it wakes:
- its heartbeat fails `lease_expires_at > now()`, or the version check;
- its complete or fail fails `lease_version = $2`;
- it logs "lease lost" and changes nothing.

*Tests:* "an old worker cannot complete or fail a job after losing its
lease" (`complete.test.ts`); "cannot heartbeat, complete, fail or release
it" (`lease.test.ts`).

**3. The job is reclaimed while the old handler is still running.** The old
worker's next heartbeat does not get that lease back, marks it `'lost'` and
aborts the handler with `LeaseLostError`. Whatever the handler does
afterwards, `execute()` discards its result without writing. *Test:* "aborts
the handler when the job was reclaimed, and never writes to it"
(`heartbeat.test.ts`).

**4. A worker loses its database connection (the database is fine).**
Heartbeats fail, so local deadlines stop moving. At `sentAt + lease − 2 s`,
`onDeadline()` aborts each handler with `LeaseDeadlineError`, 2 s before the
lease can expire on the database. Other workers recover the jobs once the
leases expire. Query timeouts (`WORKER_QUERY_TIMEOUT_MS`) make the pool
discard the dead connection instead of reusing it. *Tests:* "losing the
database connection" with a TCP proxy that either drops packets silently or
resets the connection (`heartbeat.test.ts`): the handler is aborted while
the database still shows the lease valid.

**5. Two or more workers recover at the same moment.** `FOR UPDATE SKIP
LOCKED` in `RECOVER_SQL` gives each row to exactly one recoverer, and the
`WHERE` re-check under the lock stops a second recovery of the same expiry.
*Test:* "2 / 8 recovery loops running at once recover each expired job
exactly once" (`lease.test.ts`).

**6. Twenty workers claim at the same moment.** `FOR UPDATE SKIP LOCKED` in
`CLAIM_SQL`. *Test:* "20 workers claiming at once never get the same job"
(`claim.test.ts`).

**7. A cancel races a claim.** Both are single `UPDATE`s on the same row, so
the row lock orders them. If the claim locks first, the cancel waits, then
re-checks `status = 'READY'` against the committed row, sees `RUNNING`, and
the API answers 409. If the cancel locks first, the claim's `SKIP LOCKED`
passes over the row, and afterwards it is no longer READY. *Tests:* "claim
first…", "cancel first…" and 8 claimers against 600 cancels
(`admin.test.ts`).

**8. A handler keeps failing.** Each failure goes through `failJob()` with a
backoff of 1 s, 2 s, 4 s… (minus up to 20% jitter, capped at 5 min); after
`max_attempts` the job is `DEAD` and is never claimed again until someone
calls `POST /jobs/:id/retry`. *Tests:* "retry timing follows 1 s, 2 s, 4 s
backoff, then DEAD after max_attempts" and "jitter spreads out jobs that
fail at the same moment" (`retry.test.ts`).

**9. A handler throws something strange.** `Object.create(null)` (no
`toString`), a revoked Proxy, a message containing `\u0000`, a lone
surrogate. `describeError()` guards every property read and makes the text
storable, and `failJob()` cleans its input again, so the failure is always
recorded and the job never sits in `RUNNING` waiting for its lease.
*Tests:* `error-text.test.ts`, and "never throws, and always returns text
PostgreSQL can store" (`complete.test.ts`).

**10. A job type no worker knows.** `execute()` treats it as an ordinary
failure ("no handler registered for job type …") so it retries with backoff,
in case a newer worker version that knows the type is being deployed, and
ends `DEAD` otherwise.

**11. A client sends the same request twice.** With the same
`idempotency_key` and the same request, `enqueue()` returns the first job
(200). With a different request, a 409. Concurrent duplicates are serialized
by the unique index: the second `INSERT` waits for the first transaction and
then does nothing. *Tests:* "20 concurrent enqueues with the same key create
exactly one job", "waits for an uncommitted duplicate, then returns it once
committed" (`enqueue.test.ts`).

**12. The transaction that enqueued a job rolls back.** The job disappears
with it; nothing was ever visible to workers. *Tests:* "a rolled-back
transaction leaves no job and no business data" (`enqueue.test.ts`), and
`simulate_failure` on `POST /demo/orders` (`api-admin.test.ts`).

**13. The worker is told to stop while jobs are running.** `doShutdown()`:
stop claiming and recovering; keep heartbeating so running jobs keep their
leases; wait up to 25 s; then abort handlers with `WorkerShutdownError`,
which makes `execute()` release the job with its attempt refunded (the
interruption was not the job's fault); after 2 s more, release any job whose
handler ignored the abort. *Tests:* `shutdown.test.ts`, in-process and with
real processes stopped over IPC.

**14. The worker's connection pool is congested.** More jobs finish at once
than there are connections, and a write waits longer than the pool's 5 s
connection timeout. `persist()` keeps retrying (backoff up to 2 s) while
heartbeats, on their own connection, keep the lease alive; the write lands
once the queue drains, and the job is not run twice. If the database is
really gone, heartbeats fail too, the deadline passes and `persist()` gives
up. A permanent error (a constraint violation) is retried only 3 times.
*Tests:* `persist.test.ts`.

**15. A handler blocks the event loop.** A synchronous computation longer
than the lease stops heartbeats and timers in that process. The lease
expires and another worker runs the job, possibly while the first is still
computing. The first worker's eventual write is fenced out. This is the case
the README tells you to avoid by using worker threads for CPU-heavy work.

**16. PostgreSQL restarts.** Every connection breaks. Workers' claims fail
and back off (100 ms doubling to 5 s); heartbeats fail, and handlers are
aborted at their deadlines; once the database is back, recovery returns the
jobs whose leases expired meanwhile. Committed state survives the restart,
because every state change is a committed transaction. Not covered by an
automated test: the crash test kills workers, not the database.
