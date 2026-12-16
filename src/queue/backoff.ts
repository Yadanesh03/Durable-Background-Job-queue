export interface BackoffPolicy {
  /** Delay after the first failed attempt. Default 1 s. */
  baseMs: number;
  /** Upper bound on any delay. Default 5 minutes. */
  maxMs: number;
}

export const DEFAULT_BACKOFF: BackoffPolicy = { baseMs: 1_000, maxMs: 300_000 };

/** Fraction of the nominal delay that jitter may remove. */
export const JITTER_FRACTION = 0.2;

/**
 * Delay before the next try, after `attempt` failed (attempt 1 = the first
 * execution). The nominal delay doubles each time and stops at the cap:
 *   1 s, 2 s, 4 s, ... 256 s, 300 s, 300 s, ...
 * Jitter then removes a random 0-20% of it.
 *
 * Why jitter: when a dependency is down, many jobs fail within the same
 * second. Without jitter they would all come back at the same instant, fail
 * together again, and keep arriving in synchronized waves.
 *
 * Why only downwards: the cap stays a true maximum. Adding jitter on top
 * would push delays past 5 minutes, and clamping them back would pile
 * half of all long delays onto exactly 300 s, losing the spread.
 *
 * `random` is injectable so tests can pin the jitter.
 */
export function computeBackoffMs(
  attempt: number,
  policy: BackoffPolicy = DEFAULT_BACKOFF,
  random: () => number = Math.random,
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new RangeError(`attempt must be a positive integer, got ${attempt}`);
  }
  // 2 ** n becomes Infinity for huge n; Math.min still returns the cap.
  const nominal = Math.min(policy.maxMs, policy.baseMs * 2 ** (attempt - 1));
  const r = random();
  return Math.round(nominal * (1 - JITTER_FRACTION * r));
}
