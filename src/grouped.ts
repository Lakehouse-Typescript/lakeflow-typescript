import { keyOf, type KeyGroup } from './cdc.js';
import type { State } from './checkpoint.js';
import type { PendingChanges } from './keyed.js';
import type { Metrics } from './quality.js';

export function checkAccumulator(value: object, keys: readonly string[], name: string) {
  if (!value || typeof value !== 'object' || ![Object.prototype, null].includes(Object.getPrototypeOf(value)))
    throw new Error(`Expected a synchronous accumulator record for ${name}`);
  if (keys.some((key) => Object.hasOwn(value, key)))
    throw new Error(`Accumulator fields must be distinct from grouping keys for ${name}`);
}

export function groupedAggregate<I extends object, A extends object>(
  state: State,
  metrics: Metrics,
  source: string,
  keys: readonly string[],
  seed: A,
  reduce: (accumulator: A, row: Readonly<I>) => A,
  size: number,
): PendingChanges {
  const name = metrics.dataset;
  const start = (state.cursors.get(name) as number | undefined) ?? 0;
  const length = state.tables.size(source);
  const groups = state.stage?.groups(name) ?? new Map<string, KeyGroup>();
  let total = state.tables.lengths.get(name) ?? 0;
  let written = 0;
  if (length < start) throw new Error(`Source shrank for ${name}. Use a full refresh.`);

  for (let offset = start; offset < length; offset += size) {
    const rows = state.tables.slice(source, offset, Math.min(length, offset + size)) as I[];
    const ids = rows.map((row) => keyOf(row, keys));
    const unique = new Set(ids);
    const pending = new Map<string, KeyGroup>();
    for (const key of unique) {
      const group = groups.get(key);
      if (group) pending.set(key, group);
    }
    // Fetch only the untouched keys in this page, in one checkpoint read transaction.
    const missing = [...unique].filter((key) => !pending.has(key));
    const stored = start && missing.length ? state.tables.keyed.outputs(name, missing) : undefined;
    written += missing.length;
    for (const [index, row] of rows.entries()) {
      const id = ids[index]!;
      const previous = pending.get(id) ?? stored?.get(id);
      const fields = Object.fromEntries(keys.map((key) => [key, Reflect.get(row, key)]));
      const accumulator = previous ? { ...previous.rows[0] } : structuredClone(seed);
      if (previous) {
        for (const key of keys) Reflect.deleteProperty(accumulator, key);
      } else total++;
      const result = reduce(accumulator as A, row);
      checkAccumulator(result, keys, name);
      pending.set(id, {
        ordinal: previous?.ordinal ?? offset + index,
        count: 1,
        events: [],
        rows: [{ ...fields, ...result }],
      });
    }
    for (const [id, group] of pending) groups.set(id, group);
  }
  state.cursors.set(name, length);
  metrics.evaluated = length - start;
  return { groups, total, start, written };
}
