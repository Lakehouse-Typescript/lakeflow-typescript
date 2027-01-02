import type { DecimalRule, DiffOptions, FieldRule, Row } from './types.js';

function names(input: readonly string[], label: string) {
  if (
    !Array.isArray(input) ||
    !input.length ||
    new Set(input).size !== input.length ||
    Array.from(input).some((value) => typeof value !== 'string' || !value)
  ) {
    throw new TypeError('Expected distinct nonempty ' + label + ' names');
  }
  return [...input];
}

export function settings(options: DiffOptions) {
  const keys = names(options.keys, 'key');
  const columns = options.columns === undefined ? undefined : names(options.columns, 'column').sort();
  const { maxSamples = 20, maxGroupRows = 65536, nulls = 'first', signal } = options;
  if (!Number.isSafeInteger(maxSamples) || maxSamples < 0) {
    throw new RangeError('Expected a nonnegative maxSamples');
  }
  if (!Number.isSafeInteger(maxGroupRows) || maxGroupRows < 1) {
    throw new RangeError('Expected a positive maxGroupRows');
  }
  if (nulls !== 'first' && nulls !== 'last') {
    throw new TypeError('Expected nulls first or last');
  }
  const numericMode = options.numericMode ?? 'exact';
  if (numericMode !== 'exact' && numericMode !== 'float64') {
    throw new TypeError('Expected exact or float64 numericMode');
  }
  const rules = new Map<string, FieldRule>();
  for (const [field, rule] of Object.entries(options.schema ?? {})) {
    if (rule === 'integer') {
      rules.set(field, rule);
      continue;
    }
    if (!rule || rule.kind !== 'decimal') {
      throw new TypeError('Unknown schema rule for ' + field);
    }
    const { scale, precision = 76 } = rule;
    if (
      !Number.isSafeInteger(scale) ||
      !Number.isSafeInteger(precision) ||
      scale < 0 ||
      scale > precision ||
      precision < 1 ||
      precision > 76
    ) {
      throw new RangeError('Decimal requires 0 <= scale <= precision <= 76 and positive precision');
    }
    rules.set(field, { kind: 'decimal', scale, precision });
  }
  signal?.throwIfAborted();
  return {
    keys,
    columns,
    maxSamples,
    maxGroupRows,
    nulls,
    rules,
    signal,
    float64: numericMode === 'float64',
  };
}
export type Settings = ReturnType<typeof settings>;

function decimal(value: unknown, rule: DecimalRule): bigint {
  const { scale, precision = 76 } = rule;
  if (typeof value === 'bigint') {
    if ((value < 0n ? -value : value).toString().length > precision) {
      throw new RangeError('Decimal exceeds precision');
    }
    return value;
  }
  if (typeof value !== 'string') {
    throw new TypeError('Use decimal text or a bigint coefficient');
  }
  const match = /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(value);
  if (!match) {
    throw new TypeError('Expected base-10 decimal text');
  }
  const fraction = match[3] ?? '';
  if (/[1-9]/.test(fraction.slice(scale))) {
    throw new RangeError('Decimal would require rounding');
  }
  const digits = (match[2]! + fraction.slice(0, scale).padEnd(scale, '0')).replace(/^0+/, '') || '0';
  if (digits.length > precision) {
    throw new RangeError('Decimal exceeds precision');
  }
  return BigInt(match[1] === '-' ? '-' + digits : digits);
}

function normalize(value: unknown, rule: FieldRule | undefined): unknown {
  if (!rule || value == null) {
    return value;
  }
  if (rule === 'integer') {
    if (typeof value === 'bigint') {
      return value;
    }
    if (
      (typeof value === 'number' && Number.isSafeInteger(value)) ||
      (typeof value === 'string' && /^[+-]?\d+$/.test(value))
    ) {
      return BigInt(value);
    }
    throw new TypeError('Expected an exact integer');
  }
  return decimal(value, rule);
}

function checkNumber(value: number) {
  if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
    throw new RangeError('Expected a finite number or bigint for large integers');
  }
  return value;
}

// Container tags keep values such as ["bigint", "1"] distinct from 1n.
// Stringify once at the top to keep escape work linear in the tree size.
function tree(value: unknown, active: Set<object>, float64: boolean): unknown {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'number') {
    if (!float64) {
      return checkNumber(value);
    }
    if (Object.is(value, -0)) {
      return ['float', '-0'];
    }
    return Number.isFinite(value) ? value : ['float', String(value)];
  }
  if (typeof value === 'bigint') {
    return ['bigint', String(value)];
  }
  if (value === undefined) {
    return ['undefined'];
  }
  if (typeof value !== 'object') {
    throw new TypeError('Unsupported data value');
  }
  if (value instanceof Date) {
    return ['date', value.toISOString()];
  }
  if (value instanceof Uint8Array) {
    return ['bytes', Buffer.from(value).toString('base64')];
  }
  if (active.has(value)) {
    throw new TypeError('Circular data value');
  }
  active.add(value);
  try {
    if (Array.isArray(value)) {
      const children: unknown[] = [];
      for (let i = 0; i < value.length; ++i) {
        children.push(Object.hasOwn(value, i) ? tree(value[i], active, float64) : ['hole']);
      }
      return ['array', children];
    }
    if (value instanceof Map) {
      const pairs = Array.from(value, ([k, v]) => [tree(k, active, float64), tree(v, active, float64)]);
      const ordered = pairs.map((pair) => ({ pair, order: JSON.stringify(pair) }));
      ordered.sort((a, b) => compare(a.order, b.order));
      return ['map', ordered.map((item) => item.pair)];
    }
    plain(value);
    return [
      'object',
      Object.keys(value)
        .sort()
        .map((k) => [k, tree(value[k], active, float64)]),
    ];
  } finally {
    active.delete(value);
  }
}

function plain(value: unknown): asserts value is Row {
  if (value === null || typeof value !== 'object') {
    throw new TypeError('Expected a record');
  }
  const proto = Object.getPrototypeOf(value);
  if ((proto !== Object.prototype && proto !== null) || Object.getOwnPropertySymbols(value).length) {
    throw new TypeError('Expected a record with string fields');
  }
}

interface Part {
  type: number;
  order: string | number | bigint;
  value: unknown;
  hasSurrogate?: boolean;
  hasUpperBmp?: boolean;
}

function part(value: unknown, config: Settings): Part {
  if (value === undefined) {
    throw new TypeError('Expected a defined key value');
  }
  if (value === null) {
    return { type: config.nulls === 'first' ? -1 : 10, order: 0, value };
  }
  if (typeof value === 'boolean') {
    return { type: 0, order: Number(value), value };
  }
  if (typeof value === 'number') {
    return { type: 1, order: config.float64 ? value : checkNumber(value) || 0, value };
  }
  if (typeof value === 'bigint') {
    return { type: 2, order: value, value };
  }
  if (typeof value === 'string') {
    const text: Part = { type: 3, order: value, value };
    // The first pattern reads code units. The second reads code points,
    // so a valid pair matches only the first and a lone surrogate matches both.
    if (/[\uD800-\uDFFF]/.test(value)) {
      text.hasSurrogate = true;
    }
    if (/[\uD800-\uFFFF]/u.test(value)) {
      text.hasUpperBmp = true;
    }
    return text;
  }
  if (value instanceof Date) {
    return { type: 4, order: checkNumber(value.getTime()), value };
  }
  if (value instanceof Uint8Array) {
    return { type: 5, order: Buffer.from(value).toString('hex'), value };
  }
  return { type: 6, order: JSON.stringify(tree(value, new Set(), config.float64)), value };
}

export function compare(a: number | bigint | string, b: number | bigint | string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function utf8Scalar(code: number): number {
  // Like Buffer.from, encode a lone surrogate as the replacement character.
  return code >= 0xd800 && code <= 0xdfff ? 0xfffd : code;
}

function compareText(a: string, b: string, utf16Order: number): number {
  // Skip shared code units. A difference in the second half of a pair
  // requires decoding from the preceding high surrogate.
  const end = Math.min(a.length, b.length);
  let i = 0;
  while (i < end && a.charCodeAt(i) === b.charCodeAt(i)) {
    i++;
  }
  if (i > 0 && a.charCodeAt(i - 1) >= 0xd800 && a.charCodeAt(i - 1) <= 0xdbff) {
    i--;
  }

  // UTF-8 byte order follows Unicode scalar order.
  for (; i < end; i++) {
    const x = utf8Scalar(a.codePointAt(i)!);
    const y = utf8Scalar(b.codePointAt(i)!);
    if (x !== y) {
      return x - y;
    }
    if (x > 0xffff) {
      i++;
    }
  }
  // Equal scalars consume the same number of code units. Break byte ties
  // using the original strings so different malformed keys stay distinct.
  return a.length - b.length || utf16Order;
}

export function keyOrder(a: readonly Part[], b: readonly Part[]): number {
  for (let i = 0; i < a.length; i++) {
    const left = a[i]!,
      right = b[i]!;
    let result = left.type - right.type;
    if (result === 0) {
      result = compare(left.order, right.order);
      // UTF-16 differs from UTF-8 only for pairs versus U+E000..FFFF,
      // or when a lone surrogate encodes as the replacement character.
      if (
        result &&
        left.type === 3 &&
        (left.hasUpperBmp || right.hasUpperBmp) &&
        (left.hasSurrogate || right.hasSurrogate)
      ) {
        return compareText(left.order as string, right.order as string, result);
      }
      if (left.type === 1 && !result && !Object.is(left.order, right.order)) {
        // IEEE values sort as -Infinity, finite values (-0 before +0), Infinity, NaN.
        if (Number.isNaN(left.order) || Number.isNaN(right.order)) {
          return Number.isNaN(left.order) ? 1 : -1;
        }
        return Object.is(left.order, -0) ? -1 : 1;
      }
    }
    if (result) {
      return result;
    }
  }
  return 0;
}

export interface Prepared<T extends object> {
  /** Only retained while the row can still appear in a sample. */
  readonly row?: T;
  readonly parts: readonly Part[];
  readonly payload: string;
}

// A binary cell can be a tiny view into an entire IPC file or a shared driver page.
// Copy its visible bytes before the next read, including views inside containers.
function snapshotValue(value: unknown, seen: Map<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') {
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
    const list: unknown[] = [];
    seen.set(value, list);
    list.length = value.length;
    for (let i = 0; i < value.length; i++) {
      if (Object.hasOwn(value, i)) {
        list[i] = snapshotValue(value[i], seen);
      }
    }
    return list;
  }
  if (value instanceof Map) {
    const map = new Map<unknown, unknown>();
    seen.set(value, map);
    for (const [key, item] of value) {
      map.set(snapshotValue(key, seen), snapshotValue(item, seen));
    }
    return map;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && proto !== Object.prototype) {
    const copy = structuredClone(value);
    seen.set(value, copy);
    return copy;
  }
  const record: Record<string, unknown> = { ...value };
  seen.set(value, record);
  for (const key of Object.keys(record)) {
    record[key] = snapshotValue(record[key], seen);
  }
  return record;
}

export function snapshot<T extends object>(input: T): T {
  return snapshotValue(input, new Map()) as T;
}

export function prepare<T extends object>(
  input: T,
  config: Settings,
  copy: boolean,
  retain = config.maxSamples > 0,
): Prepared<T> {
  plain(input);
  const row = input as Row;
  const parts = config.keys.map((k) => {
    if (!Object.hasOwn(row, k)) {
      throw new TypeError('Missing key column ' + JSON.stringify(k));
    }
    const key = part(normalize(row[k], config.rules.get(k)), config);
    // Ordering is self-contained. Even a one-byte display key can pin a whole driver page.
    if (!retain) {
      key.value = undefined;
    }
    return key;
  });
  const active = new Set<object>();
  const pairs: unknown[] = [];
  for (const field of config.columns ?? Object.keys(row).sort()) {
    if (Object.hasOwn(row, field)) {
      const value = normalize(row[field], config.rules.get(field));
      pairs.push([field, tree(value, active, config.float64)]);
    }
  }
  const payload = JSON.stringify(pairs);
  if (!retain) {
    return { parts, payload };
  }

  // Database cursors may reuse the same row and buffers on their next read. Most
  // SQL rows are flat, so only nested records and binary columns need a deep copy.
  let saved: T = input;
  if (copy) {
    const nested = Object.values(row).some((value) => value !== null && typeof value === 'object');
    saved = nested ? snapshot(input) : { ...input };
    if (nested) {
      for (let i = 0; i < parts.length; i++) {
        const key = parts[i]!;
        if (key.value !== null && typeof key.value === 'object') {
          key.value = (saved as Row)[config.keys[i]!];
        }
      }
    }
  }
  return { row: saved, parts, payload };
}

export function keyRow(entry: Prepared<object>, config: Settings): Row {
  return Object.fromEntries(config.keys.map((name, i) => [name, entry.parts[i]!.value]));
}

export function differing(left: string, right: string): string[] {
  const fields = (payload: string) =>
    new Map(
      (JSON.parse(payload) as [string, unknown][]).map(([name, value]) => [name, JSON.stringify(value)]),
    );
  const a = fields(left),
    b = fields(right);
  const keys = new Set([...a.keys(), ...b.keys()]);
  return [...keys].sort().filter((name) => a.get(name) !== b.get(name));
}
