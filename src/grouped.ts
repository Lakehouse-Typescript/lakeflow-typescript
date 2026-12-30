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

  // Bound the working set to one page of distinct keys. Hot keys can stay in
  // memory across input pages, so their state only needs one staged write.
  const active = new Map<string, { ordinal: number; fields: Record<string, unknown>; value: A }>();
  function flush() {
    for (const [id, { ordinal, fields, value }] of active) {
      groups.set(id, { ordinal, count: 1, events: [], rows: [{ ...fields, ...value }] });
    }
    active.clear();
  }

  for (let offset = start; offset < length; offset += size) {
    const rows = state.tables.slice(source, offset, Math.min(length, offset + size)) as I[];
    const ids = rows.map((row) => keyOf(row, keys, 'group'));
    const unique = new Set(ids);
    let needed = active.size;
    for (const id of unique) if (!active.has(id)) needed++;
    if (needed > size) flush();

    const pending = new Map<string, KeyGroup>();
    const missing: string[] = [];
    for (const id of unique) {
      if (active.has(id)) continue;
      const group = groups.get(id);
      if (group) pending.set(id, group);
      else missing.push(id);
    }
    // Fetch only the untouched keys in this page, in one checkpoint read transaction.
    const stored = start && missing.length ? state.tables.keyed.outputs(name, missing) : undefined;
    written += missing.length;
    for (const [index, row] of rows.entries()) {
      const id = ids[index]!;
      let entry = active.get(id);
      if (!entry) {
        const previous = pending.get(id) ?? stored?.get(id);
        const accumulator = previous ? { ...previous.rows[0] } : structuredClone(seed);
        if (previous) {
          for (const key of keys) Reflect.deleteProperty(accumulator, key);
        } else total++;
        entry = {
          ordinal: previous?.ordinal ?? offset + index,
          fields: Object.create(null),
          value: accumulator as A,
        };
        active.set(id, entry);
      }
      // Capture each key before the callback. Equal keys such as 0 and -0
      // share a group while its output keeps the most recent representation.
      for (const key of keys) {
        const value = Reflect.get(row, key);
        entry.fields[key] = value instanceof Date ? new Date(value.getTime()) : value;
      }
      const result = reduce(entry.value, row);
      checkAccumulator(result, keys, name);
      // Preserve the returned fields even if the reducer reuses its result object.
      entry.value = { ...result };
    }
  }
  flush();
  state.cursors.set(name, length);
  metrics.evaluated = length - start;
  return { groups, total, start, written };
}
