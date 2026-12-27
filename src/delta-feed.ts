import { isDeepStrictEqual } from 'node:util';
import { positiveSize } from './tables.js';
import { keyOf, validateCdc } from './cdc.js';
import type { Connector } from './connect.js';

export interface ChangeRow extends Record<string, unknown> {
  readonly _change_type: 'insert' | 'delete' | 'update_preimage' | 'update_postimage';
  readonly _commit_version: bigint;
  readonly _commit_timestamp: Date;
}

interface DeltaSource {
  id: string;
  version: bigint;
  changes(first: bigint, last: bigint): AsyncIterable<ChangeRow>;
}

export interface DeltaCursor {
  tableId: string;
  version: bigint;
}

export interface DeltaChangeOptions {
  keys: readonly string[];
  maxCommits?: number;
  start?: bigint;
}

function values({ _change_type, _commit_version, _commit_timestamp, ...fields }: ChangeRow) {
  return fields;
}

// A full overwrite may emit a delete and insert for the same key in one version.
// Pair within that commit only, keeping key changes as a delete plus an insert.
function* normalize(commit: Map<string, { before?: ChangeRow; after?: ChangeRow }>): Generator<ChangeRow> {
  for (const { before, after } of commit.values()) {
    if (before && after) {
      if (!isDeepStrictEqual(values(before), values(after)))
        yield { ...after, _change_type: 'update_postimage' };
    } else if (before) yield { ...before, _change_type: 'delete' };
    else if (after) yield { ...after, _change_type: 'insert' };
  }
}

async function* keyedChanges(changes: AsyncIterable<ChangeRow>, keys: readonly string[]) {
  let version: bigint | undefined;
  const commit = new Map<string, { before?: ChangeRow; after?: ChangeRow }>();
  for await (const row of changes) {
    if (!['insert', 'delete', 'update_preimage', 'update_postimage'].includes(row._change_type))
      throw new Error('Unknown Delta change type');
    if (version !== row._commit_version) {
      yield* normalize(commit);
      commit.clear();
      version = row._commit_version;
    }
    const key = keyOf(row, keys);
    const pair = commit.get(key) ?? {};
    const side = row._change_type === 'delete' || row._change_type === 'update_preimage' ? 'before' : 'after';
    if (pair[side]) throw new Error(`Duplicate Delta key at version ${version}`);
    pair[side] = row;
    commit.set(key, pair);
  }
  yield* normalize(commit);
}

export function deltaFeed(
  sourceId: string,
  open: () => Promise<DeltaSource>,
  options: bigint | DeltaChangeOptions,
): Connector<ChangeRow, DeltaCursor> {
  const start = typeof options === 'bigint' ? options : (options.start ?? 0n);
  const keys = typeof options === 'bigint' ? undefined : [...options.keys];
  if (typeof start !== 'bigint' || start < 0n) throw new Error('Expected a nonnegative Delta start version');
  if (keys) validateCdc(keys, 1, ['_change_type', '_commit_version', '_commit_timestamp']);
  const limit =
    typeof options !== 'bigint' && options.maxCommits !== undefined
      ? BigInt(positiveSize(options.maxCommits))
      : undefined;
  return {
    id: `${sourceId}:${start}` + (keys ? ':' + JSON.stringify(keys) : ''),
    async read(cursor) {
      const table = await open();
      const tableId = table.id;
      if (cursor && (tableId !== cursor.tableId || table.version < cursor.version))
        throw new Error('Delta source replaced or rewound');
      const first = cursor && cursor.version >= start ? cursor.version + 1n : start;
      const last = limit && first + limit - 1n < table.version ? first + limit - 1n : table.version;
      const rows: ChangeRow[] = [];
      if (first <= table.version) {
        const changes = table.changes(first, last);
        for await (const row of keys ? keyedChanges(changes, keys) : changes) {
          if (row._change_type !== 'update_preimage') rows.push(row);
        }
      }
      return { rows, cursor: { tableId, version: last }, hasMore: last < table.version };
    },
  };
}
