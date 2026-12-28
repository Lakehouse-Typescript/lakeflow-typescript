import type { State } from './checkpoint.js';
import type { KeyGroup } from './cdc.js';
import type { Awaitable } from './connect.js';
import type { PendingChanges } from './keyed.js';
import { validateRows, type Expectation, type Metrics } from './quality.js';

/** A replayable result stream. Each key replaces its whole group, including an empty group on deletion. */
export interface IncrementalView<T extends object, C> {
  readonly id: string;
  poll(cursor?: C): Awaitable<{
    cursor: C;
    updates: readonly { key: string; rows: readonly T[] }[];
  }>;
}

interface Position<C> {
  cursor: C;
  next: number;
}

export async function pollView<T extends object, C>(
  view: IncrementalView<T, C>,
  state: State,
  metrics: Metrics,
  checks: readonly Expectation<object>[],
): Promise<PendingChanges> {
  const name = metrics.dataset;
  const position = state.cursors.get(name) as Position<C> | undefined;
  const { cursor, updates } = await view.poll(position?.cursor);
  if (cursor === undefined || !Array.isArray(updates)) throw new Error('Invalid view batch for ' + name);
  const keys = updates.map((update) => update.key);
  if (new Set(keys).size !== keys.length || keys.some((key) => typeof key !== 'string' || !key.length))
    throw new Error('Expected distinct view keys for ' + name);
  const prior = position ? state.tables.keyed.outputs(name, keys) : new Map<string, KeyGroup>();
  const start = position?.next ?? 0;
  let next = start;
  let total = state.tables.lengths.get(name) ?? 0;
  const groups = new Map<string, KeyGroup>();
  for (const update of updates) {
    const previous = prior.get(update.key);
    const rows = validateRows(structuredClone(update.rows), checks, metrics);
    total += rows.length - (previous?.count ?? 0);
    groups.set(update.key, {
      rows,
      events: [],
      ordinal: previous?.ordinal ?? next++,
      count: rows.length,
    });
  }
  state.cursors.set(name, { cursor: structuredClone(cursor), next });
  return { start, groups, total, written: groups.size };
}
