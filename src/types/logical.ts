import type { Unit } from './numeric.js';

const digits = { s: 0, ms: 3, us: 6, ns: 9 } as const;

export function places(unit: Unit): number {
  if (typeof unit !== 'string' || !Object.hasOwn(digits, unit)) {
    throw new TypeError('Unknown time unit');
  }
  return digits[unit];
}

// Only standalone decimal conversions supply a default precision.
export function checkScale(scale: number, precision: number) {
  if (
    !Number.isInteger(scale) ||
    !Number.isInteger(precision) ||
    precision < 1 ||
    scale < 0 ||
    scale > precision ||
    precision > 76
  ) {
    throw new RangeError('Expected 0 <= scale <= precision <= 76 with positive precision');
  }
}
