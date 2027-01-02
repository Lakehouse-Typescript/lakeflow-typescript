// Every container carries a tag, so user objects and arrays need no reserved property names.
type Encoded =
  | null
  | boolean
  | string
  | number
  | ['bigint' | 'date' | 'bytes', string]
  | ['negative-zero']
  | ['array', Encoded[]]
  | ['object', [string, Encoded][]];

export function encode(value: unknown, active = new Set<object>()): Encoded {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError('Expected a finite number');
    }
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new RangeError('Use bigint for integers outside the safe range');
    }
    return Object.is(value, -0) ? ['negative-zero'] : value;
  }
  if (typeof value === 'bigint') {
    return ['bigint', value.toString()];
  }
  if (typeof value !== 'object') {
    throw new TypeError('Expected a portable replay value');
  }
  if (value instanceof Date) {
    return ['date', value.toISOString()];
  }
  if (value instanceof Uint8Array) {
    return ['bytes', Buffer.from(value).toString('base64')];
  }
  if (active.has(value)) {
    throw new TypeError('Cyclic replay value');
  }
  active.add(value);
  try {
    if (Array.isArray(value)) {
      return ['array', Array.from(value, (item) => encode(item, active))];
    }
    const proto = Object.getPrototypeOf(value);
    if ((proto !== null && proto !== Object.prototype) || Object.getOwnPropertySymbols(value).length) {
      throw new TypeError('Expected a plain object with string fields');
    }
    const row = value as Record<string, unknown>;
    return [
      'object',
      Object.keys(row)
        .sort()
        .map((key) => [key, encode(row[key], active)]),
    ];
  } finally {
    active.delete(value);
  }
}

export function decode(input: unknown): unknown {
  if (!Array.isArray(input)) {
    if (input === null || typeof input === 'boolean' || typeof input === 'string') {
      return input;
    }
    if (
      typeof input === 'number' &&
      Number.isFinite(input) &&
      (!Number.isInteger(input) || Number.isSafeInteger(input))
    ) {
      return input;
    }
    throw new TypeError('Invalid replay scalar');
  }
  if (input.length === 1 && input[0] === 'negative-zero') {
    return -0;
  }
  if (input.length !== 2) {
    throw new TypeError('Invalid tagged replay value');
  }
  const [tag, contents] = input;
  if (tag === 'array' && Array.isArray(contents)) {
    return contents.map(decode);
  }
  if (tag === 'object' && Array.isArray(contents)) {
    const values = new Map<string, unknown>();
    for (const pair of contents) {
      if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== 'string' || values.has(pair[0])) {
        throw new TypeError('Invalid replay field');
      }
      values.set(pair[0], decode(pair[1]));
    }
    return Object.fromEntries(values);
  }
  if (typeof contents === 'string') {
    if (tag === 'bigint' && /^(0|-?[1-9]\d*)$/.test(contents)) {
      return BigInt(contents);
    }
    if (tag === 'date') {
      const date = new Date(contents);
      if (date.toISOString() === contents) {
        return date;
      }
    }
    if (tag === 'bytes') {
      const data = Buffer.from(contents, 'base64');
      if (data.toString('base64') === contents) {
        return new Uint8Array(data);
      }
    }
  }
  throw new TypeError('Invalid tagged replay value');
}

export function canonical(value: unknown): string {
  return JSON.stringify(encode(value));
}

// A cursor may expose a tiny IPC slice or a shared page. Native structuredClone
// copies the whole ArrayBuffer and keeps SharedArrayBuffer storage shared.
function copyValue(value: unknown, seen: Map<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') {
    if (typeof value === 'function' || typeof value === 'symbol') {
      return structuredClone(value);
    }
    return value;
  }
  if (seen.has(value)) {
    return seen.get(value);
  }
  if (value instanceof Uint8Array) {
    const bytes = new Uint8Array(value);
    seen.set(value, bytes);
    return bytes;
  }
  if (Array.isArray(value)) {
    const list: unknown[] = value.slice();
    seen.set(value, list);
    for (let i = 0; i < list.length; i++) {
      if (Object.hasOwn(list, i)) {
        list[i] = copyValue(list[i], seen);
      }
    }
    return list;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && proto !== Object.prototype) {
    const copy = value instanceof Date ? new Date(value.getTime()) : structuredClone(value);
    seen.set(value, copy);
    return copy;
  }
  const row: Record<string, unknown> = { ...value };
  seen.set(value, row);
  for (const key of Object.keys(row)) {
    row[key] = copyValue(row[key], seen);
  }
  return row;
}

/** Capture a replay row before a driver or an adapter can reuse its storage. */
export function capture<T>(row: T): T {
  return copyValue(row, new Map()) as T;
}
