// Match an original JSON number, before the runtime rounds it to a double.
const numeric = /^(-?)(0|[1-9]\d*)(?:\.(\d+))?(?:[Ee]([+-]?\d+))?$/;

export function coefficient(text: string, scale = 0, precision = 20): bigint {
  const match = numeric.exec(text);
  if (!match) {
    throw new TypeError('Expected a numeric token');
  }
  const fraction = match[3] ?? '';
  const digits = (match[2]! + fraction).replace(/^0+/, '');
  if (!digits) {
    return 0n;
  }
  const shift = Number(match[4] ?? '0') - fraction.length + scale;
  const length = digits.length + shift;
  if (length > precision) {
    throw new RangeError('Number exceeds declared precision');
  }
  if (length < 1 || (shift < 0 && /[1-9]/.test(digits.slice(length)))) {
    throw new RangeError('Number would lose precision');
  }
  const unscaled = shift < 0 ? digits.slice(0, length) : digits + '0'.repeat(shift);
  return BigInt(match[1]! + unscaled);
}

export function protoFloat(text: string): number {
  if (!numeric.test(text)) {
    throw new TypeError('Expected a numeric token');
  }
  return Number(text);
}
