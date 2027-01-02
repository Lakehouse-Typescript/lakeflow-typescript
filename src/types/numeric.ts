import { coefficient } from './token.js';
import { checkScale, places } from './logical.js';
export type Unit = 's' | 'ms' | 'us' | 'ns';
export type IntegerInput = bigint | number | string;
const integerText = /^-?(?:0|[1-9]\d*)$/;

export function int64(value: IntegerInput, unsigned = false): bigint {
  let n: bigint;
  if (typeof value === 'bigint') {
    n = value;
  } else if (typeof value === 'number' && Number.isSafeInteger(value)) {
    n = BigInt(value);
  } else if (typeof value === 'string' && value.length <= 20 && integerText.test(value)) {
    n = BigInt(value);
  } else {
    throw new TypeError('Expected a bigint, safe integer or base-10 integer string');
  }
  if ((unsigned ? BigInt.asUintN(64, n) : BigInt.asIntN(64, n)) !== n) {
    throw new RangeError('Outside ' + (unsigned ? 'uint64' : 'int64') + ' range');
  }
  return n;
}

/** Convert an exact decimal string to its signed unscaled coefficient. */
export function parseDecimal(text: string, scale: number, precision = 76): bigint {
  checkScale(scale, precision);
  const match = typeof text === 'string' && /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(text);
  if (!match) {
    throw new TypeError('Expected a base-10 decimal string');
  }
  const fraction = match[3] ?? '';
  if (/[1-9]/.test(fraction.slice(scale))) {
    throw new RangeError('Decimal would lose precision');
  }
  const coefficient = (match[2]! + fraction.slice(0, scale).padEnd(scale, '0')).replace(/^0+/, '') || '0';
  if (coefficient.length > precision) {
    throw new RangeError('Decimal exceeds declared precision');
  }
  return BigInt((match[1] === '-' ? '-' : '') + coefficient);
}

export function formatDecimal(value: bigint, scale: number, precision = 76): string {
  checkScale(scale, precision);
  if (typeof value !== 'bigint') {
    throw new TypeError('Expected a bigint coefficient');
  }
  const sign = value < 0n ? '-' : '';
  const magnitude = (value < 0n ? -value : value).toString();
  if (magnitude.length > precision) {
    throw new RangeError('Decimal exceeds declared precision');
  }
  if (!scale) {
    return sign + magnitude;
  }
  const text = magnitude.padStart(scale + 1, '0');
  return sign + text.slice(0, -scale) + '.' + text.slice(-scale);
}

/** Minimal signed two's-complement big-endian bytes for Avro decimal. */
export function signedBytes(value: bigint): Uint8Array {
  if (typeof value !== 'bigint') {
    throw new TypeError('Expected a bigint');
  }
  const bytes: number[] = [];
  while (value < -128n || value > 127n) {
    bytes.push(Number(value & 255n));
    value >>= 8n;
  }
  bytes.push(Number(value & 255n));
  return Uint8Array.from(bytes.reverse());
}

export function fromSignedBytes(bytes: Uint8Array): bigint {
  if (!(bytes instanceof Uint8Array) || !bytes.length) {
    throw new TypeError('Expected signed bytes');
  }
  let value = bytes[0]! >= 128 ? -1n : 0n;
  for (const byte of bytes) {
    value = (value << 8n) | BigInt(byte);
  }
  return value;
}

export function convertTime(value: bigint, from: Unit, to: Unit): bigint {
  if (typeof value !== 'bigint') {
    throw new TypeError('Expected bigint ticks');
  }
  const delta = places(to) - places(from);
  if (!delta) {
    return value;
  }
  const ratio = 10n ** BigInt(Math.abs(delta));
  if (delta > 0) {
    return value * ratio;
  }
  if (value % ratio) {
    throw new RangeError('Timestamp would lose precision');
  }
  return value / ratio;
}

/** RFC 3339 with a mandatory offset, a four-digit year and up to nine fractional digits. */
export function parseTimestamp(text: string, unit: Unit = 'us'): bigint {
  const parts =
    typeof text === 'string' &&
    /^(\d{4}-\d\d-\d\d)[Tt](\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?([zZ]|[+-]\d\d:\d\d)$/.exec(text);
  if (!parts) {
    throw new TypeError('Expected an RFC 3339 timestamp with offset');
  }
  const civil = parts[1] + 'T' + parts[2];
  const base = Date.parse(civil + 'Z');
  const epoch = Date.parse(civil + parts[4]);
  if (
    !Number.isFinite(base) ||
    !Number.isFinite(epoch) ||
    new Date(base).toISOString().slice(0, 19) !== civil
  ) {
    throw new RangeError('Invalid date, clock time or offset');
  }
  const nanos = BigInt((parts[3] ?? '').padEnd(9, '0'));
  return int64(convertTime(BigInt(epoch) * 1000000n + nanos, 'ns', unit));
}

export function formatTimestamp(value: bigint, unit: Unit = 'us'): string {
  const nanos = convertTime(int64(value), unit, 'ns');
  // Split at the floor so one tick before epoch still belongs to 1969.
  const fraction = ((nanos % 1000000000n) + 1000000000n) % 1000000000n;
  const iso = new Date(Number((nanos - fraction) / 1000000n)).toISOString();
  if (iso.length !== 24) {
    throw new RangeError('Expected a four-digit year');
  }
  const width = places(unit);
  return iso.slice(0, 19) + (width ? '.' + String(fraction).padStart(9, '0').slice(0, width) : '') + 'Z';
}

export function parseExactJson(text: string): unknown {
  return JSON.parse(text, (_key, value: unknown, context?: { source?: string }) => {
    if (typeof value !== 'number') {
      return value;
    }
    const token = context?.source;
    if (Number.isSafeInteger(value)) {
      if (token && !integerText.test(token) && coefficient(token) !== BigInt(value)) {
        throw new RangeError('Number would lose precision');
      }
      return value;
    }
    if (token && integerText.test(token)) {
      return BigInt(token);
    }
    if (!Number.isFinite(value) || Number.isInteger(value)) {
      throw new RangeError('Use an integer token or a quoted exact value for wide numbers');
    }
    return value;
  });
}

export function stringifyExactJson(value: unknown): string {
  const json = JSON as typeof JSON & { rawJSON(source: string): unknown };
  const result = JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === 'bigint') {
      return json.rawJSON(String(item));
    }
    if (
      typeof item === 'number' &&
      (!Number.isFinite(item) || (Number.isInteger(item) && !Number.isSafeInteger(item)))
    ) {
      throw new RangeError('Use bigint for wide integer values and finite numbers for floats');
    }
    return item;
  });
  if (result === undefined) {
    throw new TypeError('Expected a JSON value');
  }
  return result;
}
