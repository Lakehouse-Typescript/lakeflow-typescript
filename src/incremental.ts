import type { State } from './checkpoint.js';
import type { KeyGroup } from './cdc.js';
import type { Awaitable } from './connect.js';
import { checkUnicode } from './graph.js';
import type { PendingChanges } from './keyed.js';
import { validateRows, type Expectation, type Metrics } from './quality.js';

/** A replayable result stream. Each key replaces its whole group, including an empty group on deletion. */
export interface IncrementalView<T extends object, C> {
  readonly id: string;
  poll(cursor?: C): Awaitable<{
    cursor: C;
    updates: readonly { key: string; rows: readonly T[] }[];
    /** More result groups are available in a subsequent poll. */
    hasMore?: boolean;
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
  const { cursor, updates, hasMore } = await view.poll(position?.cursor);
  if (cursor === undefined || !Array.isArray(updates)) throw new Error('Invalid view batch for ' + name);
  const batch = new Map<string, readonly T[]>();
  for (const { key, rows } of updates) {
    if (typeof key !== 'string' || !key.length || batch.has(key))
      throw new Error('Expected distinct view keys for ' + name);
    checkUnicode(key, 'view key');
    batch.set(key, structuredClone(rows));
  }
  const nextCursor = structuredClone(cursor);
  const prior = position ? state.tables.keyed.outputs(name, batch.keys()) : new Map<string, KeyGroup>();
  const start = position?.next ?? 0;
  let next = start;
  let total = state.tables.lengths.get(name) ?? 0;
  const groups = new Map<string, KeyGroup>();
  for (const [key, input] of batch) {
    const previous = prior.get(key);
    const rows = validateRows(input, checks, metrics);
    total += rows.length - (previous?.count ?? 0);
    groups.set(key, {
      rows,
      events: [],
      ordinal: previous?.ordinal ?? next++,
      count: rows.length,
    });
  }
  state.cursors.set(name, { cursor: nextCursor, next });
  if (hasMore) state.hasMore = true;
  return { start, groups, total, written: groups.size };
}
