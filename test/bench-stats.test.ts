import { describe, expect, it } from 'vitest';
import { median, round } from '../scripts/lib/stats.ts';

describe('median', () => {
  it('takes the middle value of an odd count, whatever the order', () => {
    expect(median([5])).toBe(5);
    expect(median([9, 1, 5])).toBe(5);
    expect(median([300, 100, 500, 200, 400])).toBe(300);
  });

  it('averages the middle two of an even count', () => {
    expect(median([1, 2, 3, 4])).toBe(2.5);
  });

  it('sorts numerically, not as strings', () => {
    expect(median([10, 9, 100])).toBe(10); // a string sort would put "100" before "9"
  });

  it('does not reorder the caller’s array', () => {
    const runs = [3, 1, 2];
    median(runs);
    expect(runs).toEqual([3, 1, 2]);
  });

  it('refuses an empty list rather than inventing a number', () => {
    expect(() => median([])).toThrow(RangeError);
  });
});

describe('round', () => {
  it('rounds to the given number of decimals', () => {
    expect(round(1234.5678)).toBe(1235);
    expect(round(1234.5678, 1)).toBe(1234.6);
    expect(round(0.125, 2)).toBe(0.13);
  });
});
