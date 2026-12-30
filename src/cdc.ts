import { isDeepStrictEqual } from 'node:util';

type Scalar = number | bigint | string;
export type Sequence = Scalar | readonly [Scalar, ...Scalar[]];
type Field<T> = Extract<keyof T, string>;
export type Versioned<T, S> = T & { __START_AT: S; __END_AT: S | null };

export interface ChangeOptions<T, S extends Sequence, E extends Field<T> = never> {
  keys: readonly Field<T>[];
  sequenceBy: (row: Readonly<T>) => S;
  applyAsDeletes?: (row: Readonly<T>) => boolean;
  except?: readonly E[];
  /** Keep existing values for null or omitted fields, including inside plain nested records. */
  ignoreNullUpdates?: boolean;
  storedAs?: 1 | 2;
}

export interface SnapshotOptions<T, S extends Sequence> {
  keys: readonly Field<T>[];
  version: () => S;
  storedAs?: 1 | 2;
}

function scalar(value: unknown): value is Scalar {
  return typeof value === 'string' || typeof value === 'bigint' || Number.isFinite(value);
}

function checkInteger(value: unknown, key?: string) {
  if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
    const field = key === undefined ? 'CDC sequence or snapshot version' : `key "${key}"`;
    throw new RangeError(`Unsafe integer for ${field}. Supply the original value as bigint or string.`);
  }
}

export function keyOf(row: object, keys: readonly string[], mode: 'cdc' | 'group' = 'cdc') {
  return JSON.stringify(
    keys.map((key) => {
      const value = Object.hasOwn(row, key) ? Reflect.get(row, key) : undefined;
      if (mode === 'group' && value instanceof Date) {
        const timestamp = value.getTime();
        if (!Number.isFinite(timestamp)) throw new Error(`Invalid grouping date: ${key}`);
        return ['date', String(timestamp)];
      }
      checkInteger(value, key);
      if (!scalar(value) && typeof value !== 'boolean') throw new Error(`Invalid CDC key: ${key}`);
      return [typeof value, String(value)];
    }),
  );
}

export function validateCdc(keys: readonly string[], type: number, except: readonly string[] = []) {
  if (
    ![1, 2].includes(type) ||
    !keys.length ||
    new Set(keys).size !== keys.length ||
    keys.some((k) => except.includes(k))
  ) {
    throw new Error('CDC requires distinct retained keys and storage type 1 or 2');
  }
}

function checkedPart(value: unknown, first?: Sequence): Scalar {
  checkInteger(value);
  checkInteger(first);
  if (!scalar(value) || (first !== undefined && typeof value !== typeof first))
    throw new Error('Expected a consistent CDC sequence type');
  return value;
}

function sequence(value: Sequence, first?: Sequence): Sequence {
  if (!Array.isArray(value)) return checkedPart(value, first);
  const size = value.length;
  if (!size || (first !== undefined && (typeof first !== 'object' || first.length !== size)))
    throw new Error('Expected a consistent CDC sequence type and a nonempty tuple of fixed length');

  // Callbacks may reuse their array. Own each position and validate even the
  // trailing components that a lexicographic comparison might skip.
  const part = (i: number) =>
    checkedPart(
      Object.hasOwn(value, i) ? value[i] : undefined,
      typeof first === 'object' ? first[i] : undefined,
    );
  const copy: [Scalar, ...Scalar[]] = [part(0)];
  for (let i = 1; i < size; i++) copy.push(part(i));
  return copy;
}

function compare(a: Sequence, b: Sequence) {
  if (typeof a === 'object' && typeof b === 'object') {
    for (let i = 0; i < a.length; i++) {
      if (a[i] !== b[i]) return a[i]! < b[i]! ? -1 : 1;
    }
    return 0;
  }
  return a < b ? -1 : a > b ? 1 : 0;
}

function versioned(row: object, start: Sequence, end: Sequence | null) {
  if (Object.hasOwn(row, '__START_AT') || Object.hasOwn(row, '__END_AT'))
    throw new Error('Reserved CDC history column');
  return { ...row, __START_AT: start, __END_AT: end };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object') return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function upsert(
  current: Record<string, unknown> | undefined,
  row: object,
  ignoreNulls: boolean,
  excluded?: ReadonlySet<string>,
  merged?: Map<object, Map<object, Record<string, unknown>>>,
): Record<string, unknown> {
  // A shared patch can apply to different prior values. Remember each pair
  // before descending so repeated and cyclic references keep their identity.
  const result = { ...current };
  if (merged && current) {
    const patches = merged.get(current) ?? new Map();
    const cached = patches.get(row);
    if (cached) return cached;
    patches.set(row, result);
    merged.set(current, patches);
  }
  for (const [key, input] of Object.entries(row)) {
    if (excluded?.has(key)) continue;
    let value = input;
    if (ignoreNulls && current) {
      if (value == null) continue;
      if (isRecord(value) && Object.hasOwn(current, key) && isRecord(current[key])) {
        merged ??= new Map();
        value = upsert(current[key], value, true, undefined, merged);
      }
    }
    if (key === '__proto__') {
      Object.defineProperty(result, key, { value, writable: true, enumerable: true, configurable: true });
    } else result[key] = value;
  }
  return result;
}

interface ChangeEvent {
  row: object;
  at: Sequence;
  deleted: boolean;
}

export interface ChangeCursor {
  offset: number;
  first?: Sequence;
  // Older checkpoints held every source index in the pipeline metadata.
  groups?: Map<string, { events: { index: number; at: Sequence; deleted: boolean }[]; count: number }>;
}

export interface KeyHistory {
  ordinal: number;
  events: ChangeEvent[];
  count: number;
}
export interface KeyGroup extends KeyHistory {
  rows: object[];
}
export interface ChangeBatch {
  groups: Map<string, KeyGroup>;
  start: number;
  total: number;
  written: number;
}

export function changes<T extends object, S extends Sequence, E extends Field<T>>(
  rows: readonly T[],
  options: ChangeOptions<T, S, E>,
  previous: ChangeCursor | undefined,
  total: number,
  read: (keys: Iterable<string>) => Map<string, KeyHistory>,
) {
  const start = previous?.groups ? 0 : (previous?.offset ?? 0);
  const cursor: ChangeCursor = { offset: start + rows.length };
  if (previous?.first !== undefined) cursor.first = previous.first;
  const batch: ChangeBatch = { groups: new Map(), start, total: start ? total : 0, written: 0 };
  if (previous?.groups) {
    // Upgrade from the original index cursor without evaluating callbacks twice.
    for (const [key, group] of previous.groups) {
      const events = group.events.map(({ index, at, deleted }) => ({ row: rows[index]!, at, deleted }));
      const ordinal = group.events.reduce((min, event) => Math.min(min, event.index), Infinity);
      batch.groups.set(key, { ordinal, events, count: 0, rows: [] });
    }
  }
  for (let index = previous?.groups ? previous.offset : 0; index < rows.length; index++) {
    const row = rows[index]!;
    const input = structuredClone(row);
    const key = keyOf(input, options.keys);
    const at = sequence(options.sequenceBy(input), cursor.first);
    cursor.first ??= at;
    const deleted = options.applyAsDeletes ? options.applyAsDeletes(input) : false;
    if (typeof deleted !== 'boolean') throw new Error('Expected a boolean CDC delete predicate');
    const group = batch.groups.get(key) ?? { ordinal: start + index, events: [], count: 0, rows: [] };
    group.events.push({ row, at, deleted });
    batch.groups.set(key, group);
  }

  const history = start && batch.groups.size ? read(batch.groups.keys()) : undefined;
  const excluded = new Set<string>(options.except);
  for (const [key, group] of batch.groups) {
    const old = history?.get(key);
    if (old) {
      group.ordinal = old.ordinal;
      group.events = old.events.concat(group.events);
      batch.total -= old.count;
    }
    group.events.sort((a, b) => compare(a.at, b.at));
    let current: Record<string, unknown> | undefined;
    let prior: ChangeEvent | undefined;
    let unique = 0;
    for (const event of group.events) {
      const row = event.row;
      if (prior && compare(prior.at, event.at) === 0) {
        if (isDeepStrictEqual(prior.row, row)) continue;
        throw new Error(`Conflicting CDC events at sequence ${event.at}`);
      }
      group.events[unique++] = event;
      if (options.storedAs === 2 && current && prior) group.rows.push(versioned(current, prior.at, event.at));
      prior = event;
      if (event.deleted) {
        current = undefined;
        continue;
      }
      current = upsert(current, row, options.ignoreNullUpdates ?? false, excluded);
    }
    group.events.length = unique;
    if (current && prior)
      group.rows.push(options.storedAs === 2 ? versioned(current, prior.at, null) : current);
    group.count = group.rows.length;
    batch.total += group.count;
    batch.written += group.count;
  }
  return { batch, cursor };
}

export interface Snapshot {
  at: Sequence;
  active: Map<string, { row: object; start: Sequence }>;
  history: object[];
}

export function snapshot(
  rows: readonly object[],
  keys: readonly string[],
  version: Sequence,
  type: number,
  last?: Snapshot,
) {
  const at = sequence(version, last?.at);
  const order = last ? compare(at, last.at) : 0;
  if (order < 0) throw new Error('Snapshot version moved backwards');
  const active: Snapshot['active'] = new Map();
  const history = last?.history ?? [];
  for (const row of rows) {
    const key = keyOf(row, keys);
    if (active.has(key)) throw new Error('Duplicate key in snapshot');
    const prior = last?.active.get(key);
    active.set(key, prior && isDeepStrictEqual(prior.row, row) ? prior : { row, start: at });
  }
  if (last && order === 0 && !isDeepStrictEqual(last.active, active))
    throw new Error('Snapshot changed at the same version');
  if (type === 2 && last) {
    for (const [key, entry] of last.active) {
      if (active.get(key) !== entry) history.push(versioned(entry.row, entry.start, at));
    }
  }
  const output =
    type === 1
      ? rows
      : [...history, ...Array.from(active.values(), (entry) => versioned(entry.row, entry.start, null))];
  return { output, cursor: { active, history, at } };
}
