import { checkFence } from './checkpoints/fence.js';
import { createHash } from 'node:crypto';
import { pageSize, positiveSize } from './tables.js';
import { mergeRows, type TableChange } from './merge.js';
import { isDeepStrictEqual } from 'node:util';
import { resolve } from 'node:path';
import { LocalTable, type ColumnScanOptions, type IcebergTable, type Rows } from 'iceberg-typescript/table';
import type { RestTable, TableIdentifier } from 'iceberg-typescript/rest';
import { changeFeed, type ChangeRow } from './feed.js';
import { validateCdc } from './cdc.js';
import type { VersionedConnector } from './connect.js';

export interface IcebergChange extends Record<string, unknown> {
  _change_type: 'insert' | 'update_postimage' | 'delete';
  _commit_version: bigint;
  _commit_timestamp: Date;
  _snapshot_id: bigint;
}

interface IcebergCursor {
  tableId: string;
  snapshotId: bigint | null;
  // Older checkpoints omit both fields. Null records an absent name mapping.
  schemaId?: number | null;
  nameMapping?: string | null;
}

/** Read a pinned table through catalogs that carry their own copy of the Iceberg SDK. */
export interface IcebergChangeReader extends Pick<IcebergTable, 'uuid' | 'currentSnapshot' | 'scanChanges'> {
  readonly metadata: Pick<IcebergTable['metadata'], 'format-version' | 'properties' | 'snapshots'>;
  readonly schema: Pick<IcebergTable['schema'], 'schema-id' | 'fields'>;
  scan(options: ColumnScanOptions): AsyncIterable<Record<string, unknown>>;
}

export interface IcebergCatalogSource {
  /** Stable, non-secret identifier for the catalog and warehouse in this checkpoint. */
  catalogId: string;
  catalog: {
    openTable(
      table: TableIdentifier,
      options?: { signal?: AbortSignal | undefined },
    ): Promise<IcebergChangeReader>;
  };
  table: TableIdentifier;
}

export interface IcebergChangeOptions {
  signal?: AbortSignal;
  keys: readonly string[];
  maxCommits?: number;
  /** Number of raw images persisted per SQLite staging transaction. */
  batchSize?: number;
  /** Read the complete retained history or bootstrap from the current live rows. */
  initial?: 'history' | 'snapshot';
}

const reserved = new Set(['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id']);

function icebergSource(source: string | IcebergCatalogSource, signal?: AbortSignal) {
  if (typeof source === 'string') {
    const location = resolve(source);
    return { location, open: () => LocalTable.open(location) };
  }
  const { catalogId, catalog, table } = source;
  if (typeof catalogId !== 'string' || !catalogId.trim())
    throw new Error('Provide a stable Iceberg catalogId');
  const identifier = { namespace: [...table.namespace], name: table.name };
  return {
    location: ['catalog', catalogId, identifier.namespace, identifier.name],
    // An opened reader keeps metadata, data files and the changelog on the same table version.
    open: () => catalog.openTable(identifier, { signal }),
  };
}

/** Read keyed changes from the main branch of a local or catalog Iceberg v2 or v3 table. */
export function icebergChanges(
  source: string | IcebergCatalogSource,
  options: IcebergChangeOptions,
): VersionedConnector<IcebergChange, IcebergCursor> {
  const { signal } = options;
  const { location, open } = icebergSource(source, signal);
  const keys = [...options.keys];
  const initial = options.initial ?? 'history';
  const limit = options.maxCommits === undefined ? undefined : positiveSize(options.maxCommits);
  validateCdc(keys, 1);
  if (initial !== 'history' && initial !== 'snapshot') throw new Error('Invalid Iceberg bootstrap mode');
  const batchSize = positiveSize(options.batchSize ?? pageSize);
  return changeFeed<IcebergChange, IcebergCursor>(
    JSON.stringify(['icebergChanges', location, keys, initial]),
    ({ tableId, snapshotId, schemaId, nameMapping }) => {
      if (schemaId === undefined || nameMapping === undefined)
        throw new Error('Run the feed to initialize snapshot identity');
      const projection = createHash('sha256')
        .update(JSON.stringify([schemaId, nameMapping]))
        .digest('hex');
      return JSON.stringify(['iceberg', tableId, snapshotId?.toString() ?? null, projection]);
    },
    async (cursor, pending) => {
      signal?.throwIfAborted();
      const table = await open();
      signal?.throwIfAborted();
      const tableId = table.uuid();
      if (!tableId || table.metadata['format-version'] < 2)
        throw new Error('Iceberg CDC requires a table UUID and snapshot sequence numbers');
      if (cursor && cursor.tableId !== tableId)
        throw new Error('Iceberg source replaced. Use a full refresh.');
      // The same snapshot can read differently after a column rename or
      // a change to the name mapping for files without field IDs.
      const schemaId = table.schema['schema-id'] ?? null;
      const nameMapping = table.metadata.properties?.['schema.name-mapping.default'] ?? null;
      const sameProjection = (saved: IcebergCursor) =>
        saved.schemaId === schemaId && saved.nameMapping === nameMapping;
      if (cursor?.snapshotId != null && !sameProjection(cursor)) {
        if (cursor.schemaId === undefined || cursor.nameMapping === undefined)
          throw new Error('Use a full refresh to initialize the Iceberg schema and name mapping.');
        throw new Error('Iceberg schema or name mapping changed. Use a full refresh.');
      }
      const staged = pending?.tableId === tableId && sameProjection(pending) ? pending.snapshotId : null;
      const names = table.schema.fields.map((field) => field.name);
      for (const name of names)
        if (reserved.has(name)) throw new Error(`Reserved Iceberg change column: ${name}`);
      for (const key of keys) if (!names.includes(key)) throw new Error(`Unknown Iceberg key: ${key}`);
      const head = table.currentSnapshot();
      const snapshotId = head?.['snapshot-id'] ?? null;
      if (!head && cursor?.snapshotId != null) throw new Error('Iceberg source rewound. Use a full refresh.');
      const bootstrap = !cursor && initial === 'snapshot';
      const snapshots = new Map(table.metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
      let end = snapshotId;
      if (head && (staged != null || cursor?.snapshotId != null || (limit !== undefined && !bootstrap))) {
        const lineage: bigint[] = [];
        let id: bigint | undefined = head['snapshot-id'];
        const seen = new Set<bigint>();
        while (id !== undefined && id !== cursor?.snapshotId && snapshots.has(id)) {
          if (seen.has(id)) throw new Error('Invalid Iceberg snapshot lineage');
          seen.add(id);
          lineage.push(id);
          id = snapshots.get(id)!['parent-snapshot-id'];
        }
        if (cursor?.snapshotId != null && (id !== cursor.snapshotId || !snapshots.has(id)))
          throw new Error('The Iceberg checkpoint snapshot must be a retained ancestor. Use a full refresh.');
        if (!bootstrap && limit !== undefined && lineage.length > limit)
          end = lineage[lineage.length - limit]!;
        if (staged != null && seen.has(staged)) {
          const commits = lineage.length - lineage.indexOf(staged);
          if (bootstrap || limit === undefined || commits <= limit) end = staged;
        }
      }
      function image(row: Record<string, unknown>, type: 'insert' | 'delete', id: bigint): ChangeRow {
        const snapshot = snapshots.get(id);
        const version = snapshot?.['sequence-number'];
        if (version === undefined || !snapshot) throw new Error(`Missing sequence number for snapshot ${id}`);
        return {
          ...row,
          _change_type: type,
          _commit_version: version,
          _commit_timestamp: new Date(Number(snapshot['timestamp-ms'])),
          _snapshot_id: id,
        };
      }
      async function* rows() {
        if (end === null || cursor?.snapshotId === end) return;
        if (bootstrap) {
          for await (const row of table.scan({
            snapshotId: end,
            // Pin the data files while projecting the same schema as the change feed.
            useSnapshotSchema: false,
            signal,
            fileConcurrency: 1,
            rowGroupConcurrency: 1,
          }))
            yield image(row, 'insert', end);
        } else {
          // File images stream directly. Pairing by business key belongs in the
          // checkpoint so a rewrite can be larger than the JavaScript heap.
          for await (const change of table.scanChanges({
            signal,
            mode: 'file',
            fileConcurrency: 1,
            rowGroupConcurrency: 1,
            ...(cursor?.snapshotId != null && { fromSnapshotExclusive: cursor.snapshotId }),
            toSnapshot: end,
          })) {
            yield image(change.row, change.type === 'DELETE' ? 'delete' : 'insert', change.snapshotId);
          }
        }
        signal?.throwIfAborted();
      }
      return {
        rows: rows(),
        keys,
        format: 'Iceberg',
        batchSize,
        signal,
        cursor: { tableId, snapshotId: end, schemaId, nameMapping },
        hasMore: end !== snapshotId,
      };
    },
  );
}

/** Replace every partition in one snapshot, including partitions absent from the new result. */
export async function publishIceberg(target: LocalTable, rows: Rows) {
  await checkFence();
  return target.replacePartitions(rows, {
    overwriteByRowFilter: true,
    expectedSnapshotId: target.currentSnapshot()?.['snapshot-id'] ?? null,
    expectedSchema: target.schema,
  });
}

/** Apply a keyed change batch in one Iceberg merge, preserving unrelated rows. */
export function mergeIceberg(
  target: LocalTable,
  changes: readonly TableChange[],
  keys: readonly string[],
): Promise<LocalTable>;
export function mergeIceberg(
  target: RestTable,
  changes: readonly TableChange[],
  keys: readonly string[],
): Promise<RestTable>;
export async function mergeIceberg(
  target: LocalTable | RestTable,
  changes: readonly TableChange[],
  keys: readonly string[],
) {
  const columns = target.schema.fields.map((field) => field.name);
  const rows = mergeRows(changes, keys, columns);
  await checkFence();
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

/** Bind publication to the physical table UUID so replacements require a fresh ledger. */
export async function icebergDestination(path: string, keys: readonly string[]) {
  const location = resolve(path);
  const id = (await LocalTable.open(location)).uuid();
  const columns = [...keys];
  async function open() {
    const table = await LocalTable.open(location);
    if (table.uuid() !== id) throw new Error('Iceberg destination was replaced');
    return table;
  }
  return {
    name: JSON.stringify(['iceberg', id, columns]),
    async write(rows: readonly TableChange[]) {
      const table = await mergeIceberg(await open(), rows, columns);
      return String(table.currentSnapshot()?.['snapshot-id'] ?? 'empty');
    },
    async read() {
      const table = await open();
      return { snapshot: String(table.currentSnapshot()?.['snapshot-id'] ?? 'empty'), rows: table.scan() };
    },
  };
}
