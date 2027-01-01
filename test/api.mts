import {
  Pipeline,
  fromRows,
  fromPartitions,
  expect,
  jsonFiles,
  hudiChanges,
  type HudiCursor,
  type HudiPosition,
  type HudiCommit,
  type HudiSource,
  type Feed,
} from 'lakeflow';
import { sql } from 'lakeflow/sql';
import { deltaChanges, mergeDelta, publishDelta } from 'lakeflow/delta';
import { createTable, openTable, s } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import type { RestCatalog, RestTable } from 'iceberg-typescript/rest';
import { defineSchema, required } from 'iceberg-typescript';
import { icebergChanges, mergeIceberg, publishIceberg, type IcebergCatalogSource } from 'lakeflow/iceberg';

const p = new Pipeline('types');
const input = p.connect('events', fromRows([{ id: 1, op: 'upsert', seq: 5 }]));
const projected = p.streamingTable('map', input, (rows) => rows.map((row) => ({ value: row.id })));
const total = p.materializedView('sum', [input, projected], (events, values) => [
  { value: values[0]!.value + events[0]!.seq },
]);
const sum: number = p.read(total)[0]!.value;
const versions = p.autoCdc('changes', input, {
  keys: ['id'],
  sequenceBy: (row) => row.seq,
  storedAs: 2,
  except: ['op', 'seq'],
  applyAsDeletes: (row) => row.op === 'delete',
});
const start: number = p.read(versions)[0]!.__START_AT;
const id: number = p.read(versions)[0]!.id;
const ordered = p.autoCdc('ordered', input, {
  keys: ['id'],
  sequenceBy: (row) => [row.seq, BigInt(row.id), row.op],
  storedAs: 2,
});
const order: readonly [number, bigint, string] = p.read(ordered)[0]!.__START_AT;
const until: readonly [number, bigint, string] | null = p.read(ordered)[0]!.__END_AT;
const snapshots = p.autoCdcFromSnapshot('snapshots', input, {
  keys: ['id'],
  version: () => [Date.now(), BigInt(id)],
  storedAs: 2,
});
const snapshotStart: readonly [number, bigint] = p.read(snapshots)[0]!.__START_AT;
// @ts-expect-error A compound sequence must contain at least one component.
p.autoCdc('empty', input, { keys: ['id'], sequenceBy: () => [] });
// @ts-expect-error Components must be scalar positions.
p.autoCdc('nested', input, { keys: ['id'], sequenceBy: (row) => [row.seq, [row.op]] });
// @ts-expect-error Removed columns stay out of the result.
p.read(versions)[0]!.op;
// @ts-expect-error Materialized results support replacement and require a batch read.
p.streamingTable('bad', total, (rows) => rows);
// @ts-expect-error CDC keys must exist in the feed.
p.autoCdc('bad_key', input, { keys: ['missing'], sequenceBy: (row) => row.seq });
const target = p.createStreamingTable<{ value: number }>('numbers');
// @ts-expect-error Append flow output must match the target.
p.appendFlow('invalid', target, input, (rows) => rows);
const good = p.streamingTable('valid', projected, (rows) => rows, {
  expectations: [expect<{ value: number }>('ok', (row) => row.value > 0)],
});
p.materializedView('counts', [good], (rows) =>
  sql('SELECT count(*) AS n FROM vals', {
    vals: { columns: [{ name: 'value', type: 'integer' }], rows },
  }),
);
const table = await createTable('target', s.struct({ value: s.integer() }));
await publishDelta(table, p.read(good));

const ice = await LocalTable.create('ice', defineSchema([required('value', 'int')]));
const published: LocalTable = await publishIceberg(ice, p.read(good));
const icebergFeed = p.connect('iceberg', icebergChanges('ice', { keys: ['value'] }));
const snapshotId: bigint = p.read(icebergFeed)[0]!._snapshot_id;
declare const hudiSource: HudiSource<{ id: number }>;
const hudi = hudiChanges(hudiSource, { keys: ['id'] });
const hudiCursor: HudiCursor = (await hudi.read(undefined)).cursor;
const position: HudiPosition = hudiCursor.position;
const _hudiCommit: HudiCommit | null = position.commit;
const _hudiFeed: Feed<HudiCursor> = await hudi.openChanges!(hudiCursor);
// @ts-expect-error The change key must be a field of the source.
hudiChanges(hudiSource, { keys: ['missing'] });
const deltaFeed = p.connect('delta', deltaChanges('target', { keys: ['value'] }));
const commit: bigint = p.read(deltaFeed)[0]!._commit_version;
const current = p.autoCdc('latest', icebergFeed, {
  keys: ['value'],
  sequenceBy: (r) => r._commit_version,
  applyAsDeletes: (r) => r._change_type === 'delete',
  except: ['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id'],
});
await publishIceberg(published, p.read(current));

const deltaTarget = await openTable('dynamic');
await publishDelta(deltaTarget, p.read(current));

await p.deliver('copy_ice', icebergFeed, (rows) => mergeDelta(table, rows, ['value']));
await p.deliver('copy_delta', deltaFeed, (rows) => mergeIceberg(ice, rows, ['value']));
// @ts-expect-error A delivery offset needs an append-only source.
await p.deliver('bad', total, () => {});

const summary = p.aggregate('summary', good, { sum: 0 }, (acc, row) => ({ sum: acc.sum + row.value }));
for (const batch of p.scan(summary, { batchSize: 10 })) {
  const value: number = batch[0]!.sum;
}
const bounded = p.connect(
  'bounded',
  jsonFiles('inbox', { batchSize: 100, decode: (value) => ({ name: String(value) }) }),
);
await p.deliver('bounded', bounded, (rows) => rows.map((row) => row.name.toLowerCase()), { batchSize: 10 });

const archive = p.connect(
  'archive',
  fromPartitions({
    id: 'sales',
    async *list() {
      yield '2026-12.parquet';
    },
    async read(key) {
      return [{ key, cents: 1n }] as const;
    },
  }),
);
const archivedCents: bigint = p.read(archive)[0]!.cents;
// @ts-expect-error A partition reader returns a collection of records.
fromPartitions({ id: 'bad', list: () => ['file'], read: () => 1 });
void archivedCents;

async function followCatalog(catalog: RestCatalog) {
  const table = { namespace: ['sales'], name: 'items' };
  const source = icebergChanges({ catalogId: 'warehouse', catalog, table }, { keys: ['id'] });
  const batch = await source.read(undefined);
  const target = await catalog.loadTable({ ...table, name: 'mirror' });
  const updated: RestTable = await mergeIceberg(target, batch.rows, ['id']);
  return updated;
}

function followReadOnlyCatalog(rest: RestCatalog) {
  const catalog: IcebergCatalogSource['catalog'] = {
    async openTable(id, options) {
      const reader = await rest.openTable(id, options);
      return {
        schema: reader.schema,
        metadata: reader.metadata,
        uuid: () => reader.uuid(),
        currentSnapshot: () => reader.currentSnapshot(),
        scan: (settings) => reader.scan(settings),
        scanChanges: (settings) => reader.scanChanges(settings),
      };
    },
  };
  const table = { namespace: ['sales'], name: 'items' };
  return icebergChanges({ catalogId: 'shared', catalog, table }, { keys: ['id'] });
}
