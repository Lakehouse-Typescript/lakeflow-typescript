import { positiveSize } from './tables.js';
import { mergeRows, type TableChange } from './merge.js';
import { isDeepStrictEqual } from 'node:util';
import { resolve } from 'node:path';
import { LocalTable, type Rows } from 'iceberg-typescript/table';
import { keyOf, validateCdc } from './cdc.js';
import type { Connector } from './connect.js';

export interface IcebergChange extends Record<string, unknown> {
  _change_type: 'insert' | 'update_postimage' | 'delete';
  _commit_version: bigint;
  _commit_timestamp: Date;
  _snapshot_id: bigint;
}

interface IcebergCursor {
  tableId: string;
  snapshotId: bigint | null;
}

export interface IcebergChangeOptions {
  keys: readonly string[];
  maxCommits?: number;
  /** Read the complete retained history or bootstrap from the current live rows. */
  initial?: 'history' | 'snapshot';
}

const reserved = new Set(['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id']);

/** Read keyed changes from the main branch of a local Iceberg v2 or v3 table. */
export function icebergChanges(
  directory: string,
  options: IcebergChangeOptions,
): Connector<IcebergChange, IcebergCursor> {
  const location = resolve(directory);
  const keys = [...options.keys];
  const initial = options.initial ?? 'history';
  const limit = options.maxCommits === undefined ? undefined : positiveSize(options.maxCommits);
  validateCdc(keys, 1);
  if (initial !== 'history' && initial !== 'snapshot') throw new Error('Invalid Iceberg bootstrap mode');
  return {
    id: JSON.stringify(['icebergChanges', location, keys, initial]),
    async read(cursor) {
      const table = await LocalTable.open(location);
      const tableId = table.uuid();
      if (!tableId || table.metadata['format-version'] < 2)
        throw new Error('Iceberg CDC requires a table UUID and snapshot sequence numbers');
      if (cursor && cursor.tableId !== tableId)
        throw new Error('Iceberg source replaced. Use a full refresh.');
      const names = table.schema.fields.map((field) => field.name);
      for (const name of names)
        if (reserved.has(name)) throw new Error(`Reserved Iceberg change column: ${name}`);
      for (const key of keys) if (!names.includes(key)) throw new Error(`Unknown Iceberg key: ${key}`);
      const head = table.currentSnapshot();
      const snapshotId = head?.['snapshot-id'] ?? null;
      const rows: IcebergChange[] = [];
      const batch = { rows, cursor: { tableId, snapshotId } };
      if (cursor?.snapshotId === snapshotId) return batch;
      if (!head) {
        if (cursor?.snapshotId != null) throw new Error('Iceberg source rewound. Use a full refresh.');
        return batch;
      }

      const snapshots = new Map(table.metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
      let previous: bigint | undefined;
      const seen = new Set<string>();
      function emit(row: Record<string, unknown>, type: IcebergChange['_change_type'], id: bigint) {
        const snapshot = snapshots.get(id);
        const version = snapshot?.['sequence-number'];
        if (version === undefined || !snapshot) throw new Error(`Missing sequence number for snapshot ${id}`);
        if (id !== previous) seen.clear();
        previous = id;
        const key = keyOf(row, keys);
        if (seen.has(key)) throw new Error(`Duplicate Iceberg key in snapshot ${id}`);
        seen.add(key);
        rows.push({
          ...row,
          _change_type: type,
          _commit_version: version,
          _commit_timestamp: new Date(Number(snapshot['timestamp-ms'])),
          _snapshot_id: id,
        });
      }

      if (!cursor && initial === 'snapshot') {
        for await (const row of table.scan()) emit(row, 'insert', head['snapshot-id']);
      } else {
        let end = head['snapshot-id'];
        if (limit !== undefined) {
          // Walk the main lineage so branch commits and gaps in sequence numbers consume no slots.
          const lineage: bigint[] = [];
          let id: bigint | undefined = end;
          while (id !== undefined && id !== cursor?.snapshotId && snapshots.has(id)) {
            lineage.push(id);
            id = snapshots.get(id)!['parent-snapshot-id'];
          }
          if (lineage.length > limit) end = lineage[lineage.length - limit]!;
        }
        batch.cursor.snapshotId = end;
        // Snapshot IDs identify the ancestry range. Sequence numbers order events for AUTO CDC.
        for await (const change of table.scanChanges({
          identifierColumns: keys,
          computeUpdates: true,
          ...(cursor?.snapshotId != null && { fromSnapshotExclusive: cursor.snapshotId }),
          toSnapshot: end,
        })) {
          if (change.type === 'UPDATE_BEFORE') continue;
          const type =
            change.type === 'DELETE' ? 'delete' : change.type === 'INSERT' ? 'insert' : 'update_postimage';
          emit(change.row, type, change.snapshotId);
        }
      }
      return { ...batch, hasMore: batch.cursor.snapshotId !== snapshotId };
    },
  };
}

/** Replace every partition in one snapshot, including partitions absent from the new result. */
export function publishIceberg(target: LocalTable, rows: Rows) {
  return target.replacePartitions(rows, {
    overwriteByRowFilter: true,
    expectedSnapshotId: target.currentSnapshot()?.['snapshot-id'] ?? null,
    expectedSchema: target.schema,
  });
}

/** Apply a keyed change batch in one Iceberg merge, preserving unrelated rows. */
export async function mergeIceberg(
  target: LocalTable,
  changes: readonly TableChange[],
  keys: readonly string[],
) {
  const columns = target.schema.fields.map((field) => field.name);
  const rows = mergeRows(changes, keys, columns);
  if (!rows.length) return target;
  return target.mergeInto(rows, {
    keys,
    expectedSnapshotId: target.currentSnapshot()?.['snapshot-id'] ?? null,
    expectedSchema: target.schema,
    whenMatched(current, { _change_type, ...values }) {
      if (_change_type === 'delete') return { action: 'delete' };
      if (columns.every((name) => isDeepStrictEqual(current[name], values[name]))) return;
      return { action: 'update', values };
    },
    whenNotMatched({ _change_type, ...values }) {
      return _change_type === 'delete' ? undefined : values;
    },
  });
}
