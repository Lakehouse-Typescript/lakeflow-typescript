import { pageSize, positiveSize } from './tables.js';
import { validateCdc } from './cdc.js';
import type { Connector } from './connect.js';
import { changeFeed, type ChangeRow } from './feed.js';
export type { ChangeRow } from './feed.js';

interface DeltaSource {
  id: string;
  version: bigint;
  snapshot?(version: bigint): AsyncIterable<ChangeRow>;
  changes(first: bigint, last: bigint): AsyncIterable<ChangeRow>;
}

export interface DeltaCursor {
  tableId: string;
  version: bigint;
}

export interface DeltaChangeOptions {
  keys: readonly string[];
  maxCommits?: number;
  batchSize?: number;
  initial?: 'history' | 'snapshot';
  start?: bigint;
}

export function deltaFeed(
  sourceId: string,
  open: () => Promise<DeltaSource>,
  options: bigint | DeltaChangeOptions,
  signal?: AbortSignal,
): Connector<ChangeRow, DeltaCursor> {
  const start = typeof options === 'bigint' ? options : (options.start ?? 0n);
  const keys = typeof options === 'bigint' ? undefined : [...options.keys];
  if (typeof start !== 'bigint' || start < 0n) throw new Error('Expected a nonnegative Delta start version');
  if (keys) validateCdc(keys, 1, ['_change_type', '_commit_version', '_commit_timestamp']);
  const limit =
    typeof options !== 'bigint' && options.maxCommits !== undefined
      ? BigInt(positiveSize(options.maxCommits))
      : undefined;
  const batchSize = positiveSize(typeof options === 'bigint' ? pageSize : (options.batchSize ?? pageSize));
  const initial = typeof options === 'bigint' ? 'history' : (options.initial ?? 'history');
  if (initial !== 'snapshot' && initial !== 'history') throw new Error('Invalid Delta bootstrap mode');
  if (initial === 'snapshot' && typeof options !== 'bigint' && options.start !== undefined)
    throw new Error('Choose a Delta snapshot bootstrap or a start version');
  const id =
    `${sourceId}:${start}` +
    (keys ? ':' + JSON.stringify(keys) : '') +
    (initial === 'snapshot' ? ':snapshot' : '');
  return changeFeed<ChangeRow, DeltaCursor>(id, async (cursor, pending) => {
    const table = await open();
    const tableId = table.id;
    if (cursor && (tableId !== cursor.tableId || table.version < cursor.version))
      throw new Error('Delta source replaced or rewound');
    const first = cursor && cursor.version >= start ? cursor.version + 1n : start;
    const bootstrap = !cursor && initial === 'snapshot';
    let last = !bootstrap && limit && first + limit - 1n < table.version ? first + limit - 1n : table.version;
    if (pending?.tableId === tableId && pending.version >= first && pending.version < last)
      last = pending.version;
    async function* rows() {
      if (bootstrap) {
        if (!table.snapshot) throw new Error('This source requires Delta history mode');
        yield* table.snapshot(last);
      } else if (first <= table.version) yield* table.changes(first, last);
    }
    return {
      format: 'Delta',
      keys,
      rows: rows(),
      batchSize,
      signal,
      cursor: { tableId, version: last },
      hasMore: last < table.version,
    };
  });
}
