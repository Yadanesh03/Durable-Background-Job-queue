import { describe, expect, it } from 'vitest';
import { verifyCrashRun, type CrashData, type Status, type TransitionRow } from '../scripts/crash/verify.ts';

/** Builds one job's history from a list of steps, tracking version and attempts. */
function history(jobId: string, steps: ('claim' | 'done' | 'fail' | 'dead' | 'recover' | 'recover-dead' | 'release')[]): TransitionRow[] {
  let status: Status = 'READY';
  let version = 0;
  let attempts = 0;
  let error: string | null = null;
  const rows: TransitionRow[] = [];
  for (const step of steps) {
    const from = { status, version, attempts };
    switch (step) {
      case 'claim':
        status = 'RUNNING';
        version++;
        attempts++;
        break;
      case 'done':
        status = 'DONE';
        break;
      case 'fail':
        status = 'READY';
        error = 'Error: always fails';
        break;
      case 'dead':
        status = 'DEAD';
        error = 'Error: always fails';
        break;
      case 'recover':
        status = 'READY';
        error = 'lease expired: worker w1 stopped renewing it';
        break;
      case 'recover-dead':
        status = 'DEAD';
        error = 'lease expired: worker w1 stopped renewing it';
        break;
      case 'release':
        status = 'READY';
        attempts--;
        break;
    }
    rows.push({
      job_id: jobId,
      from_status: from.status,
      to_status: status,
      from_version: from.version,
      to_version: version,
      from_attempts: from.attempts,
      to_attempts: attempts,
      error,
    });
  }
  return rows;
}

/**
 * A run that passes: job 1 ran once; job 2 was recovered after a crash, then
 * ran again (its email was already sent, so no second one); job 3 always
 * fails and went DEAD; job 4 was released at shutdown, then completed.
 */
function cleanRun(): CrashData {
  return {
    expected: new Map([
      ['1', 'email'],
      ['2', 'email'],
      ['3', 'fail'],
      ['4', 'email'],
    ]),
    jobs: [
      { id: '1', type: 'send_email', status: 'DONE', attempts: 1, max_attempts: 25, lease_version: 1 },
      { id: '2', type: 'send_email', status: 'DONE', attempts: 2, max_attempts: 25, lease_version: 2 },
      { id: '3', type: 'always_fail', status: 'DEAD', attempts: 3, max_attempts: 3, lease_version: 3 },
      { id: '4', type: 'send_email', status: 'DONE', attempts: 1, max_attempts: 25, lease_version: 2 },
    ],
    transitions: [
      ...history('1', ['claim', 'done']),
      ...history('2', ['claim', 'recover', 'claim', 'done']),
      ...history('3', ['claim', 'fail', 'claim', 'fail', 'claim', 'dead']),
      ...history('4', ['claim', 'release', 'claim', 'done']),
    ],
    executions: new Map([
      ['1', 1],
      ['2', 2],
      ['3', 3],
      ['4', 2],
    ]),
    emails: new Map([
      ['1', 1],
      ['2', 1],
      ['4', 1],
    ]),
  };
}

describe('verifyCrashRun', () => {
  it('passes a clean run and counts what happened', () => {
    const { metrics, violations } = verifyCrashRun(cleanRun());
    expect(violations).toEqual([]);
    expect(metrics).toEqual({
      jobs: 4,
      done: 3,
      dead: 1,
      emailJobsDead: 0,
      jobsLost: 0,
      claims: 8,
      recoveredLeases: 1,
      releasedOnShutdown: 1,
      failedAttempts: 3,
      executions: 8,
      repeatedEmailExecutions: 2,
      emailJobsRunMoreThanOnce: 2,
      emailsRecorded: 3,
      duplicateEmails: 0,
    });
  });

  it('a job recovered and later completed counts as one recovery, not two', () => {
    // Regression: last_error still says "lease expired" when job 2 goes DONE.
    const data = cleanRun();
    const done = data.transitions.find((t) => t.job_id === '2' && t.to_status === 'DONE')!;
    expect(done.error).toMatch(/^lease expired:/);
    expect(verifyCrashRun(data).metrics.recoveredLeases).toBe(1);
  });

  it('counts a recovery that ends the job (DEAD) as a recovery', () => {
    const data = cleanRun();
    data.jobs[2] = { ...data.jobs[2]!, attempts: 1, max_attempts: 1, lease_version: 1 };
    data.transitions = data.transitions.filter((t) => t.job_id !== '3').concat(history('3', ['claim', 'recover-dead']));
    data.executions.set('3', 1);
    const { metrics, violations } = verifyCrashRun(data);
    expect(violations).toEqual([]);
    expect(metrics.recoveredLeases).toBe(2);
    expect(metrics.failedAttempts).toBe(0);
  });

  const broken: [string, (d: CrashData) => void, RegExp][] = [
    ['a missing job', (d) => d.jobs.splice(0, 1), /job 1: missing/],
    ['an unexpected job', (d) => d.jobs.push({ id: '99', type: 'x', status: 'DONE', attempts: 0, max_attempts: 1, lease_version: 0 }), /job 99: in the table but never created/],
    ['a stuck RUNNING job', (d) => {
      d.jobs[0]!.status = 'RUNNING';
      d.transitions = d.transitions.filter((t) => !(t.job_id === '1' && t.to_status === 'DONE'));
    }, /job 1: ended RUNNING/],
    ['a job left READY that was never claimed', (d) => {
      d.jobs[0] = { ...d.jobs[0]!, status: 'READY', attempts: 0, lease_version: 0 };
      d.transitions = d.transitions.filter((t) => t.job_id !== '1');
      d.executions.delete('1');
      d.emails.delete('1');
    }, /job 1: ended READY/],
    ['an always-failing job that is DONE', (d) => (d.jobs[2]!.status = 'DONE'), /job 3: its handler always throws, yet it is DONE/],
    ['a change from a final state', (d) => d.transitions.push({ ...history('1', ['claim', 'done'])[1]!, from_status: 'DONE', to_status: 'READY' }), /job 1: illegal change DONE -> READY/],
    ['a claim that skipped a fencing token', (d) => {
      const claim = d.transitions.find((t) => t.job_id === '2' && t.from_status === 'READY' && t.to_version === 2)!;
      claim.to_version = 3;
    }, /job 2: claim 2 set lease_version/],
    ['lease_version out of step with the claims', (d) => (d.jobs[0]!.lease_version = 5), /job 1: claimed 1 times but lease_version is 5/],
    ['a DONE job whose handler never ran', (d) => d.executions.delete('1'), /job 1: DONE but its handler never ran/],
    ['more handler runs than claims', (d) => d.executions.set('1', 2), /job 1: handler ran 2 times on 1 claims/],
    ['a finished email job with no email', (d) => d.emails.delete('2'), /job 2: DONE but no email was recorded/],
    ['an email recorded twice', (d) => d.emails.set('2', 2), /job 2: email recorded 2 times/],
    ['an email for a job that sends none', (d) => d.emails.set('3', 1), /job 3: email recorded for a job that is not an email job/],
  ];

  it.each(broken)('reports %s', (_label, breakIt, message) => {
    const data = cleanRun();
    breakIt(data);
    const { violations } = verifyCrashRun(data);
    expect(violations.some((v) => message.test(v)), JSON.stringify(violations)).toBe(true);
  });

  it('lists at most 20 violations of one kind, and says more were cut', () => {
    const data = cleanRun();
    for (let i = 100; i < 150; i++) data.expected.set(String(i), 'email');
    const { violations, metrics } = verifyCrashRun(data);
    expect(metrics.jobsLost).toBe(50);
    expect(violations.filter((v) => v.includes('missing from the jobs table'))).toHaveLength(20);
    expect(violations).toContain('missing: more violations of this kind not listed');
  });
});
