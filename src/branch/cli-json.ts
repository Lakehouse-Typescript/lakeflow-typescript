import { isScalar, isVariantNull, variantValue } from './variant.js';

const tags = new Set(['$variant', '$bigint', '$bytes', '$date', '$map', '$number', '$record']);

// Inspect values before Date and Buffer can replace themselves via toJSON.
function encode(value: unknown): unknown {
  if (isVariantNull(value)) {
    return { $variant: null };
  }
  if (isScalar(value)) {
    return { $variant: encode({ ...value }) };
  }
  if (typeof value === 'bigint') {
    return { $bigint: String(value) };
  }
  if (typeof value === 'number') {
    if (Object.is(value, -0)) {
      return { $number: '-0' };
    }
    if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
      return { $number: String(value) };
    }
  }
  if (value instanceof Date) {
    return { $date: value.toISOString() };
  }
  if (value instanceof Uint8Array) {
    return { $bytes: Buffer.from(value).toString('base64') };
  }
  if (value instanceof Map) {
    return { $map: [...value].map(([key, item]) => [encode(key), encode(item)]) };
  }
  if (Array.isArray(value)) {
    return value.map(encode);
  }
  if (value && typeof value === 'object') {
    const entries = Object.entries(value).map(([name, item]) => [name, encode(item)] as const);
    if (entries.length === 1 && tags.has(entries[0]![0])) {
      return { $record: entries[0] };
    }
    return Object.fromEntries(entries);
  }
  return value;
}

export function encodeJson(value: unknown) {
  return JSON.stringify(encode(value), null, 2);
}

export function decodeJson(text: string) {
  return JSON.parse(text, (_key, value) => {
    if (
      typeof value === 'number' &&
      (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value)))
    ) {
      throw new Error('Encode large integers with $bigint or floating-point values with $number');
    }
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      return value;
    }
    const names = Object.keys(value);
    if (names.length !== 1 || !tags.has(names[0]!)) {
      return value;
    }
    const tag = names[0]!;
    const data = value[tag];
    if (tag === '$variant') {
      return variantValue(data);
    }
    if (tag === '$record' && Array.isArray(data) && data.length === 2 && typeof data[0] === 'string') {
      return { [data[0]]: data[1] };
    }
    if (
      tag === '$map' &&
      Array.isArray(data) &&
      data.every((pair) => Array.isArray(pair) && pair.length === 2)
    ) {
      const result = new Map(data);
      if (result.size === data.length) {
        return result;
      }
    }
    if (typeof data === 'string') {
      if (tag === '$bigint' && /^-?\d+$/.test(data)) {
        return BigInt(data);
      }
      if (tag === '$number' && (data === '-0' || String(Number(data)) === data)) {
        return Number(data);
      }
      if (tag === '$date' && Number.isFinite(Date.parse(data))) {
        return new Date(data);
      }
      if (tag === '$bytes') {
        const bytes = Buffer.from(data, 'base64');
        if (bytes.toString('base64') === data) {
          return new Uint8Array(bytes);
        }
      }
    }
    throw new Error('Invalid ' + tag + ' value');
  });
}
