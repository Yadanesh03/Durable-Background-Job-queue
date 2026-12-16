/*
 * The crash test's checks, as a pure function over rows read from the
 * database after the run. Kept separate from the driver so a unit test can
 * feed it hand-made broken data and prove each violation is detected
 * (test/crash-verify.test.ts); a checker that cannot fail proves nothing.
 */

export type JobKind = 'email' | 'fail';
export type Status = 'READY' | 'RUNNING' | 'DONE' | 'DEAD' | 'CANCELLED';

export interface JobRow {
  id: string;
  type: string;
  status: Status;
  attempts: number;
  max_attempts: number;
  lease_version: number;
}

/** One status change of one job, recorded by a trigger, in the order it happened. */
export interface TransitionRow {
  job_id: string;
  from_status: Status;
  to_status: Status;
  from_version: number;
  to_version: number;
  from_attempts: number;
  to_attempts: number;
  /** The new last_error, first 100 characters. */
  error: string | null;
}

export interface CrashData {
  /** Every job the run created, and what it should do. */
  expected: Map<string, JobKind>;
  jobs: JobRow[];
  transitions: TransitionRow[];
  /** Handler starts per job (recorded before the handler's work, outside any transaction). */
  executions: Map<string, number>;
  /** sent_emails rows per job id. */
  emails: Map<string, number>;
}

export interface CrashMetrics {
  jobs: number;
  done: number;
  dead: number;
  emailJobsDead: number;
  jobsLost: number;
  claims: number;
  recoveredLeases: number;
  releasedOnShutdown: number;
  failedAttempts: number;
  executions: number;
  /** Email jobs succeed on the first try, so every extra run of one is a crash's doing. */
  repeatedEmailExecutions: number;
  emailJobsRunMoreThanOnce: number;
  emailsRecorded: number;
  duplicateEmails: number;
}

export interface CrashReport {
  metrics: CrashMetrics;
  /** Human-readable, each naming the job; empty means the run passed. */
  violations: string[];
}

/** Recovery writes this into last_error (src/queue/lease.ts). */
const RECOVERY_ERROR_PREFIX = 'lease expired:';
const ALLOWED: Record<string, Status[]> = {
  READY: ['RUNNING'],
  RUNNING: ['READY', 'DONE', 'DEAD'],
  DONE: [],
  DEAD: [],
};
const MAX_LISTED = 20;

export function verifyCrashRun(data: CrashData): CrashReport {
  const violations: string[] = [];
  const counts = new Map<string, number>();
  const violate = (kind: string, msg: string) => {
    const n = (counts.get(kind) ?? 0) + 1;
    counts.set(kind, n);
    if (n <= MAX_LISTED) violations.push(msg);
    else if (n === MAX_LISTED + 1) violations.push(`${kind}: more violations of this kind not listed`);
  };

  const jobsById = new Map(data.jobs.map((j) => [j.id, j]));
  const ends = { completed: 0 };
  const byJob = new Map<string, TransitionRow[]>();
  for (const t of data.transitions) {
    const list = byJob.get(t.job_id) ?? [];
    list.push(t);
    byJob.set(t.job_id, list);
  }

  const m: CrashMetrics = {
    jobs: data.jobs.length,
    done: 0,
    dead: 0,
    emailJobsDead: 0,
    jobsLost: 0,
    claims: 0,
    recoveredLeases: 0,
    releasedOnShutdown: 0,
    failedAttempts: 0,
    executions: 0,
    repeatedEmailExecutions: 0,
    emailJobsRunMoreThanOnce: 0,
    emailsRecorded: 0,
    duplicateEmails: 0,
  };

  // --- nothing missing, nothing extra -------------------------------------
  for (const id of data.expected.keys()) {
    if (!jobsById.has(id)) {
      m.jobsLost++;
      violate('missing', `job ${id}: missing from the jobs table`);
    }
  }
  for (const j of data.jobs) {
    if (!data.expected.has(j.id)) violate('unexpected', `job ${j.id}: in the table but never created by the test`);
  }

  for (const j of data.jobs) {
    const kind = data.expected.get(j.id);

    // --- nothing stuck: every job reached a final state ---------------------
    if (j.status === 'DONE') m.done++;
    else if (j.status === 'DEAD') m.dead++;
    else {
      m.jobsLost++;
      violate('stuck', `job ${j.id}: ended ${j.status}, not DONE or DEAD`);
    }
    if (kind === 'fail' && j.status === 'DONE') {
      violate('wrong-outcome', `job ${j.id}: its handler always throws, yet it is DONE`);
    }
    if (kind === 'email' && j.status === 'DEAD') m.emailJobsDead++;

    // --- the history is a valid state machine --------------------------------
    const history = byJob.get(j.id) ?? [];
    let state: Status = 'READY';
    let claims = 0;
    for (const t of history) {
      if (t.from_status !== state) {
        violate('history', `job ${j.id}: changed from ${t.from_status} while it was ${state}`);
      }
      if (!(ALLOWED[t.from_status] ?? []).includes(t.to_status)) {
        violate('history', `job ${j.id}: illegal change ${t.from_status} -> ${t.to_status}`);
      }
      if (t.from_status === 'READY' && t.to_status === 'RUNNING') {
        claims++;
        // Every claim takes a new fencing token, one higher than the last.
        if (t.to_version !== t.from_version + 1 || t.to_version !== claims) {
          violate('fencing', `job ${j.id}: claim ${claims} set lease_version ${t.from_version} -> ${t.to_version}`);
        }
        if (t.to_attempts !== t.from_attempts + 1) {
          violate('attempts', `job ${j.id}: claim changed attempts ${t.from_attempts} -> ${t.to_attempts}`);
        }
      }
      if (t.from_status === 'RUNNING') {
        if (t.to_version !== t.from_version) {
          violate('fencing', `job ${j.id}: finishing an attempt changed lease_version`);
        }
        // How did this claim end? Decide by the new status first: last_error
        // survives later claims and completions, so a job recovered once and
        // then completed still carries "lease expired" when it goes DONE.
        // Only fail and recovery write last_error, and both always write it,
        // so for READY/DEAD the text is fresh and tells the two apart.
        if (t.to_status === 'DONE') ends.completed++;
        else if (t.to_status === 'READY' && t.to_attempts === t.from_attempts - 1) m.releasedOnShutdown++;
        else if (t.error?.startsWith(RECOVERY_ERROR_PREFIX)) m.recoveredLeases++;
        else m.failedAttempts++;
      }
      state = t.to_status;
    }
    m.claims += claims;
    if (history.length > 0 && state !== j.status) {
      violate('history', `job ${j.id}: history ends ${state} but the row says ${j.status}`);
    }
    if (claims !== j.lease_version) {
      violate('fencing', `job ${j.id}: claimed ${claims} times but lease_version is ${j.lease_version}`);
    }

    // --- the handler ran, and not more often than the job was claimed ------
    const runs = data.executions.get(j.id) ?? 0;
    m.executions += runs;
    if (j.status === 'DONE' && runs === 0) violate('executions', `job ${j.id}: DONE but its handler never ran`);
    if (runs > claims) violate('executions', `job ${j.id}: handler ran ${runs} times on ${claims} claims`);
    if (kind === 'email' && runs > 1) {
      m.repeatedEmailExecutions += runs - 1;
      m.emailJobsRunMoreThanOnce++;
    }

    // --- emails: exactly one per finished email job, despite repeats -------
    const sent = data.emails.get(j.id) ?? 0;
    if (kind === 'email' && j.status === 'DONE' && sent === 0) {
      violate('email-lost', `job ${j.id}: DONE but no email was recorded`);
    }
  }

  // Every claim ended exactly one way (all jobs are final, so none is still
  // running): completed, failed, recovered or released.
  const ended = ends.completed + m.failedAttempts + m.recoveredLeases + m.releasedOnShutdown;
  if (m.jobsLost === 0 && ended !== m.claims) {
    violate('accounting', `${m.claims} claims but ${ended} ended (completed ${ends.completed}, failed ${m.failedAttempts}, recovered ${m.recoveredLeases}, released ${m.releasedOnShutdown})`);
  }

  for (const [jobId, n] of data.emails) {
    m.emailsRecorded += n;
    if (n > 1) {
      m.duplicateEmails += n - 1;
      violate('email-duplicate', `job ${jobId}: email recorded ${n} times`);
    }
    if (data.expected.get(jobId) !== 'email') violate('email-unexpected', `job ${jobId}: email recorded for a job that is not an email job`);
  }

  return { metrics: m, violations };
}
