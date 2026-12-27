import { isDeepStrictEqual } from 'node:util';

export type Sequence = number | bigint | string;
type Field<T> = Extract<keyof T, string>;
export type Versioned<T, S> = T & { __START_AT: S; __END_AT: S | null };

export interface ChangeOptions<T, S extends Sequence, E extends Field<T> = never> {
  keys: readonly Field<T>[];
  sequenceBy: (row: Readonly<T>) => S;
  applyAsDeletes?: (row: Readonly<T>) => boolean;
  except?: readonly E[];
  ignoreNullUpdates?: boolean;
  storedAs?: 1 | 2;
}

export interface SnapshotOptions<T, S extends Sequence> {
  keys: readonly Field<T>[];
  version: () => S;
  storedAs?: 1 | 2;
}

function scalar(value: unknown): value is Sequence {
  return typeof value === 'string' || typeof value === 'bigint' || Number.isFinite(value);
}

export function keyOf(row: object, keys: readonly string[]) {
  return JSON.stringify(
    keys.map((key) => {
      const value = Object.hasOwn(row, key) ? Reflect.get(row, key) : undefined;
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

function compare(a: Sequence, b: Sequence) {
  if (!scalar(a) || !scalar(b) || typeof a !== typeof b)
    throw new Error('Expected a consistent CDC sequence type');
  return a < b ? -1 : a > b ? 1 : 0;
}

function versioned(row: object, start: Sequence, end: Sequence | null) {
  if (Object.hasOwn(row, '__START_AT') || Object.hasOwn(row, '__END_AT'))
    throw new Error('Reserved CDC history column');
  return { ...row, __START_AT: start, __END_AT: end };
}

interface ChangeEvent {
  index: number;
  at: Sequence;
  deleted: boolean;
}

export interface ChangeCursor {
  offset: number;
  first?: Sequence;
  groups: Map<string, { events: ChangeEvent[]; count: number }>;
}

// Each group owns a contiguous slice of the previous output. Keep indexes into
// the append-only source so late events only replay the affected keys.
export function changes<T extends object, S extends Sequence, E extends Field<T>>(
  rows: readonly T[],
  options: ChangeOptions<T, S, E>,
  previous: object[],
  cursor: ChangeCursor = { offset: 0, groups: new Map() },
) {
  const dirty = new Set<string>();
  for (let index = cursor.offset; index < rows.length; index++) {
    const row = structuredClone(rows[index]!);
    const key = keyOf(row, options.keys);
    const at = options.sequenceBy(row);
    cursor.first ??= at;
    compare(cursor.first, at);
    const deleted = options.applyAsDeletes ? options.applyAsDeletes(row) : false;
    if (typeof deleted !== 'boolean') throw new Error('Expected a boolean CDC delete predicate');
    const group = cursor.groups.get(key) ?? { events: [], count: 0 };
    group.events.push({ index, at, deleted });
    cursor.groups.set(key, group);
    dirty.add(key);
  }
  cursor.offset = rows.length;
  if (!dirty.size) return { output: previous, cursor };

  const output: object[] = [];
  const excluded = new Set<string>(options.except);
  let start = 0;
  for (const [key, group] of cursor.groups) {
    const end = start + group.count;
    if (dirty.has(key)) {
      const baseline = output.length;
      group.events.sort((a, b) => compare(a.at, b.at));
      let current: Record<string, unknown> | undefined;
      let prior: ChangeEvent | undefined;
      for (const event of group.events) {
        const row = rows[event.index]!;
        if (prior && prior.at === event.at) {
          if (isDeepStrictEqual(rows[prior.index], row)) continue;
          throw new Error(`Conflicting CDC events at sequence ${event.at}`);
        }
        if (options.storedAs === 2 && current && prior) output.push(versioned(current, prior.at, event.at));
        prior = event;
        if (event.deleted) {
          current = undefined;
          continue;
        }
        const values = Object.entries(row).filter(
          ([key, value]) => !excluded.has(key) && !(options.ignoreNullUpdates && current && value == null),
        );
        current = { ...current, ...Object.fromEntries(values) };
      }
      if (current && prior)
        output.push(options.storedAs === 2 ? versioned(current, prior.at, null) : current);
      group.count = output.length - baseline;
    } else {
      for (let i = start; i < end; i++) output.push(previous[i]!);
    }
    start = end;
  }
  return { output, cursor };
}

export interface Snapshot {
  at: Sequence;
  active: Map<string, { row: object; start: Sequence }>;
  history: object[];
}

export function snapshot(
  rows: readonly object[],
  keys: readonly string[],
  at: Sequence,
  type: number,
  last?: Snapshot,
) {
  const order = compare(at, last ? last.at : at);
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
