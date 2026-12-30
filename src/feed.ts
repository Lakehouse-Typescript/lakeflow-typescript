import { isDeepStrictEqual } from 'node:util';
import { keyOf } from './cdc.js';
import type { VersionedConnector } from './connect.js';

export interface ChangeRow extends Record<string, unknown> {
  readonly _change_type: 'insert' | 'delete' | 'update_preimage' | 'update_postimage';
  readonly _commit_version: bigint;
  readonly _commit_timestamp: Date;
}

export interface Feed<C> {
  format: 'Iceberg' | 'Delta' | 'Hudi';
  keys?: readonly string[] | undefined;
  batchSize: number;
  cursor: C;
  hasMore: boolean;
  rows: AsyncIterable<ChangeRow>;
  signal?: AbortSignal | undefined;
}

export function sideOf(row: ChangeRow): 0 | 1 {
  switch (row._change_type) {
    case 'delete':
    case 'update_preimage':
      return 0;
    case 'insert':
    case 'update_postimage':
      return 1;
    default:
      throw new Error('Unknown Delta change type');
  }
}

function fields({ _change_type, _commit_version, _commit_timestamp, ...data }: ChangeRow) {
  return data;
}

// Rewrites can carry unchanged rows across files. A key can have at most
// one image on each side of the same commit, even across page boundaries.
export function combine(before?: ChangeRow, after?: ChangeRow): ChangeRow | undefined {
  if (before && after) {
    if (isDeepStrictEqual(fields(before), fields(after))) return;
    return { ...after, _change_type: 'update_postimage' };
  }
  if (before) return { ...before, _change_type: 'delete' };
  if (after) return { ...after, _change_type: 'insert' };
}

async function* logical(feed: Feed<unknown>) {
  const groups = new Map<string, [ChangeRow?, ChangeRow?]>();
  let version: bigint | undefined;
  function* flush() {
    for (const pair of groups.values()) {
      const change = combine(...pair);
      if (change) yield change;
    }
    groups.clear();
  }
  for await (const row of feed.rows) {
    feed.signal?.throwIfAborted();
    if (!feed.keys) {
      if (row._change_type !== 'update_preimage') yield row;
      continue;
    }
    if (version !== row._commit_version) {
      yield* flush();
      version = row._commit_version;
    }
    const key = keyOf(row, feed.keys);
    const pair = groups.get(key) ?? [];
    const side = sideOf(row);
    if (pair[side]) throw new Error(`Duplicate ${feed.format} key at version ${version}`);
    pair[side] = row;
    groups.set(key, pair);
  }
  yield* flush();
}

export function changeFeed<T extends ChangeRow, C>(
  id: string,
  snapshot: (cursor: C) => string,
  openChanges: (cursor: C | undefined, pendingEnd?: C) => Promise<Feed<C>>,
): VersionedConnector<T, C> {
  return {
    id,
    snapshot,
    openChanges,
    async read(cursor) {
      const feed = await openChanges(cursor);
      const rows: T[] = [];
      for await (const row of logical(feed)) rows.push(row as T);
      return { rows, cursor: feed.cursor, hasMore: feed.hasMore };
    },
  };
}
