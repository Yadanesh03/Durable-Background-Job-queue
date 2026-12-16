import { describe, expect, it } from 'vitest';
import { computeBackoffMs, DEFAULT_BACKOFF, JITTER_FRACTION } from '../src/queue/backoff.ts';

const nominal = (attempt: number) => Math.min(300_000, 1_000 * 2 ** (attempt - 1));

describe('computeBackoffMs', () => {
  it('starts at 1 s and doubles up to a 5 minute cap (no jitter)', () => {
    const noJitter = () => 0;
    const delays = Array.from({ length: 12 }, (_, i) => computeBackoffMs(i + 1, DEFAULT_BACKOFF, noJitter));
    expect(delays).toEqual([
      1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 300_000, 300_000, 300_000,
    ]);
  });

  it('jitter removes at most 20%', () => {
    const maxJitter = () => 0.999_999;
    expect(computeBackoffMs(1, DEFAULT_BACKOFF, maxJitter)).toBe(800);
    expect(computeBackoffMs(3, DEFAULT_BACKOFF, maxJitter)).toBe(3_200);
    expect(computeBackoffMs(20, DEFAULT_BACKOFF, maxJitter)).toBe(240_000);
  });

  it('always stays within [80%, 100%] of the nominal delay and never exceeds the cap', () => {
    for (let attempt = 1; attempt <= 200; attempt++) {
      for (let i = 0; i < 50; i++) {
        const d = computeBackoffMs(attempt);
        expect(d).toBeGreaterThanOrEqual(Math.floor(nominal(attempt) * (1 - JITTER_FRACTION)));
        expect(d).toBeLessThanOrEqual(nominal(attempt));
      }
    }
    // 2 ** 1999 is Infinity in JavaScript; the cap still applies.
    expect(computeBackoffMs(2_000)).toBeLessThanOrEqual(300_000);
  });

  it('actually varies, averaging about 90% of nominal', () => {
    const samples = Array.from({ length: 2_000 }, () => computeBackoffMs(5));
    expect(new Set(samples).size).toBeGreaterThan(500);
    const mean = samples.reduce((a, b) => a + b, 0) / samples.length;
    // Uniform jitter: expected mean 0.9 x 16 s; the standard error is ~0.03%.
    expect(mean / 16_000).toBeGreaterThan(0.88);
    expect(mean / 16_000).toBeLessThan(0.92);
  });

  it('honours a custom policy', () => {
    const policy = { baseMs: 50, maxMs: 300 };
    expect([1, 2, 3, 4, 5].map((a) => computeBackoffMs(a, policy, () => 0))).toEqual([50, 100, 200, 300, 300]);
  });

  it.each([0, -1, 1.5, Number.NaN])('rejects attempt %s', (attempt) => {
    expect(() => computeBackoffMs(attempt)).toThrow(RangeError);
  });
});
