# Pipeline guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

## Sources and progress

`fromRows(array)` treats the array as an append-only log. The connector compares its previous prefix with the new input. For a mutable source that replaces rows, use a snapshot view as shown below.

`jsonFiles(directory)` reads complete, immutable `.jsonl` and `.ndjson` files in filename order per batch. Progress tracks individual filenames, so a file arriving later with an earlier name still gets picked up. Use a temporary extension while writing and rename the file into place once complete. A decoder passed as the second argument can validate each parsed object.

Each record is checked for valid UTF-8 before decoding. Encoding errors include the filename and line number and leave the last successful checkpoint intact. After correcting a partially consumed file, run a full refresh to replay it from the beginning.

Both whole-file and bounded reads preserve plain integers outside JavaScript’s safe range as `bigint` before calling `decode`, including values in nested records and arrays. For example, `9007199254740993` arrives as `9007199254740993n`. Safe integers, decimals and exponent notation use `number`. Quoted IDs stay strings. The CLI prints `bigint` values as decimal strings.

For large integer keys, CDC sequences and snapshot versions, supply the original digits as a plain JSON integer or a quoted string. For example, write `9007199254740993` or `"9007199254740993"`. Use `sequenceBy: row => BigInt(row.seq)` on these inputs to keep numeric ordering across the safe-integer boundary. Use one type per key throughout the feed.

Lakeflow checks integer precision when grouping, comparing changes and merging keyed rows. An unsafe integer `number` in a key, sequence or snapshot version stops the update and preserves the last successful checkpoint. Correct the value at the source and retry. Run a full refresh from the original files to rebuild a checkpoint that contains previously rounded IDs.

`fileArrivals(directory, { pollMs, signal })` yields the existing filenames on startup, then newly discovered names once per watcher lifetime. The [watch example](../examples/watch.mjs) awaits the current job before polling again. The pipeline checkpoint controls which files contribute new rows across restarts.

A custom connector returns a batch and the cursor for the next read. Give each source a stable identity that captures its configuration. Use plain records and structured-cloneable cursor values.

```ts
const events = pipeline.connect('events', {
  id: 'sales/eu',
  async read(cursor: number = 0) {
    const page = await readSalesPage(cursor);
    return { rows: page.records, cursor: page.nextOffset };
  },
});
```

A first read and a full refresh pass `undefined`. Design reads to be repeatable at a given cursor. A successful update commits the cursor and rows together.

### Immutable partitions

Use [`fromPartitions`](../GUIDE.md#checkpoint-immutable-partitions) for complete objects such as Parquet files. Give the source an `id` that identifies the location and decoding rules. When either changes, choose a new identity and run a full refresh to rebuild the tables.

- `list()` returns a finite array or async iterable of keys in processing order. The connector lists again on each update. A key can arrive at any position, including before earlier keys.
- `read(key)` returns all rows in one partition. Return fresh records from each read and use a fresh key for each version of an object. A successful update records each key once, including keys for empty partitions. Repeated listings skip those reads.
- `maxPartitions` defaults to one. The connector looks ahead for another unseen key to set `hasMore`. It opens that partition on a later update. Keep calling `run()` while `hasMore` is true.

The cursor retains one string per completed partition. The pipeline stores row history separately. Size the batch for the decoded rows in all selected partitions. A failed update leaves the previous cursor in place, so reads should be repeatable.

Use a regular streaming flow to process successive batches. A one-time backfill captures the rows available on its first update. To replay a bounded source, request `fullRefresh` on the first update and drain the remaining partitions with ordinary runs.

For an external destination, use a stable record key as well. In the [replay example](../examples/partition-replay.mjs), the source checkpoint tracks filenames and the Iceberg merge matches order IDs. A restart between the merge and the delivery acknowledgement can send the same rows again. The merge inserts only new IDs, and a SQL query checks the result.

## Bounded streaming

Use a SQLite checkpoint for retained stream history. Choose a compact cursor for a custom source and return `hasMore: true` while another batch is available. Each `run()` is an independent transaction. Continue while the returned update has `hasMore` set. This signal describes pending input at the time of the read. A later arrival can trigger a fresh update.

```ts
import { Pipeline, jsonFiles } from 'lakeflow';

const pipeline = new Pipeline('counts', { checkpoint: '.lakeflow/counts.sqlite' });
const source = pipeline.connect('events', jsonFiles('inbox', { batchSize: 5000 }));
const clean = pipeline.streamingTable('clean', source, rows => rows, { batchSize: 5000 });
const total = pipeline.aggregate('total', clean, { count: 0 }, acc => ({ count: acc.count + 1 }));

for (;;) {
  const update = await pipeline.run();
  if (!update.hasMore) break;
}
console.log(pipeline.read(total));
for (const batch of pipeline.scan(clean, { offset: 100, limit: 5000, batchSize: 500 })) {
  console.log(batch.length);
}
```

| Operation | Unit of work |
| --- | --- |
| `fromPartitions({ id, list, read, maxPartitions })` | Open up to `maxPartitions` new partitions per update. The default is one. |
| `jsonFiles(dir, { batchSize, decode })` | Up to this many records per update across complete files. A partial file resumes at its byte offset, with size and modification time checked on restart. |
| `hudiChanges(table, { keys, maxCommits, batchSize })` | Complete Hudi commits in requested instant order, up to 100 by default. |
| `deltaChanges(dir, { keys, maxCommits, batchSize })` | Up to this many complete Delta versions per update. |
| `icebergChanges(dir, { keys, maxCommits, batchSize })` | Up to this many main-branch snapshots per update. SQLite stages the starting snapshot in pages. |
| `streamingTable` and `appendFlow` with `{ batchSize }` | Maximum input rows per flow per update. A one-time backfill records its end on its first update, then drains that prefix across runs. |
| `aggregate(name, stream, initial, reduce)` | Fold each new row into one accumulator record. A new aggregate backfills existing rows in pages. A full refresh starts with the initial value. |
| `aggregateByKey(name, stream, keys, initial, reduce)` | Reduce new rows into one record per distinct key. The output combines the key columns with your accumulator fields in first-seen group order. |
| `scan(table, { offset, limit, batchSize })` | Yield detached arrays from a zero-based offset. The default batch size is 1,024. A concurrent commit invalidates a scan so callers can restart on a consistent version. |
| `deliver(name, stream, write, { batchSize })` | Write and acknowledge each batch separately. The next attempt resumes at the first unacknowledged row. The default passes all pending rows together. |

Before writing, `deliver()` checks the selected stream and its inputs against the saved pipeline revision, source identities, expectations and committed flows. A dedicated delivery worker can declare just that part of the graph. Keep the same revision and upstream definitions across workers. You can tune the batch size between attempts.

Pick sizes based on row width, flow fan-out, and sink capacity. Commit limits preserve every change within a single source commit. Output expansion is controlled by your transform. With bounded inputs, ordinary streaming transforms and compact accumulators work on a batch at a time. Budget memory for a page, the largest record, the source reader’s working set and cursor metadata. File cursors retain one name per consumed file. `fromRows` keeps the input prefix for validation. AUTO CDC with a SQLite change feed works on a page of changes and the matching key histories at a time. Full views, `autoCdcFromSnapshot`, direct connector `read()` calls and the in-memory backend can use memory proportional to retained data. Choose `scan()` for large results.

When rebuilding with a bounded source, pass `fullRefresh: true` on the first call and use regular updates to finish the backlog. Each batch becomes visible on commit. Use a separate checkpoint during a rebuild if readers need the previous complete result throughout.

### Stage large commits and snapshot bootstraps

Use a file-backed checkpoint to stage Iceberg, Delta and Hudi change feeds. Set
`batchSize` to choose how many raw images to persist per transaction (default
1,024). Use `maxCommits` independently to choose how many source versions
become visible in a single update. The same staging path supports shared
Delta change feeds and local or REST Iceberg tables.

```ts
import { Pipeline } from 'lakeflow';
import { deltaChanges } from 'lakeflow/delta';

const pipeline = new Pipeline('mirror', { checkpoint: '.lakeflow/mirror.sqlite' });
const input = pipeline.connect('feed', deltaChanges('warehouse/orders', {
  keys: ['id'], initial: 'snapshot', maxCommits: 1, batchSize: 512,
}));
const orders = pipeline.autoCdc('orders', input, {
  keys: ['id'], sequenceBy: row => row._commit_version,
  applyAsDeletes: row => row._change_type === 'delete',
  except: ['_change_type', '_commit_version', '_commit_timestamp'],
});
await pipeline.run();
for (const page of pipeline.scan(orders, { batchSize: 512 })) console.log(page.length);
```

For Iceberg, use `icebergChanges` with the same options. Snapshot mode
loads current rows from one table version. The next update follows the
change feed after that version. For local Delta, retain the commit timestamp
and enable Change Data Feed for subsequent versions. For historical Delta
loads, set `start` to the first version and omit `initial: 'snapshot'`.

Local Delta readers check the active files, deletion vectors and schema at
the saved version and verify the JSON commits in the last processed batch.
Keep that version and those commits available. Use `maxCommits` to bound
the verification work per update. A snapshot bootstrap checks one commit.
To initialize an older local Delta cursor or adopt a restored table with
different files, run `await pipeline.run({ fullRefresh: true })` and reconcile
the destination with the refreshed results. Shared Delta uses the registration
ID and version supplied by the provider.

SQLite stores each completed input page privately. A restart reopens the
same range, verifies the saved prefix as the reader streams past it, and
continues staging at the first missing image. A fully staged range can retry
downstream work directly from disk. When new commits arrive during a retry,
the connector finishes its retained range first and reports `hasMore` for
the next update. A new source identity or pipeline revision starts a fresh
stage. Keep source versions available until
the update commits. Reserve disk for staged images, new pages and keyed
histories alongside the previous committed data.

Pairing by key and commit reconciles updates and unchanged rows across
pages. The final transaction publishes data, histories and cursors together.
Readers see the previous complete update throughout a retry. For a streamed
transform or external delivery, set its own `batchSize` to bound the rows
passed to your callback. Individual key histories and one source read batch
still need to fit in memory.

### Read individual rows

`pipeline.rows(dataset, options)` yields one detached record at a time from a paged scan.
It accepts the same `offset`, `limit` and `batchSize` as `scan()`. Use a fresh iterator for each pass.
For example, the following source reads up to 500 records per page each time a Beam pipeline runs.

```ts
import { Pipeline as Beam } from 'beam-typescript';

const payments = new Beam().from(() => pipeline.rows(clean, { batchSize: 500 }));
for await (const payment of payments) console.log(payment);
```

For incremental delivery with an acknowledged position, use `pipeline.deliver()`.

### Checkpoint layout

SQLite stores rows in pages of up to 1,024 records per dataset. A final transaction publishes new pages and progress together. Updates that replace a view also replace its pages. The first successful update with a legacy single-blob checkpoint upgrades it in place, preserving stream offsets, delivery progress, and event history. Budget memory for that one-time read and keep a backup when switching versions. Use the new build for all writers after migration. A full refresh can rebuild directly from available inputs.

### Incremental grouped totals

Use the [orders example](../examples/orders.mts) to keep one total per region.
Each input row updates its own group. With SQLite, the pipeline saves the changed groups
and input position together. Restart with the same pipeline name and checkpoint to resume.

```ts
const totals = pipeline.aggregateByKey(
  'sales_by_region',
  clean,
  ['region'],
  { cents: 0 },
  (total, order) => ({ cents: total.cents + order.cents }),
  { batchSize: 1024 },
);
```

Choose one or more distinct key columns and a separate set of accumulator fields.
Keys can hold strings, booleans, finite numbers with safe integer values, bigints
or valid `Date` objects. Date keys group by their exact millisecond instant. A
date, its ISO text and an epoch number each form a separate group.
Each group starts with its own copy of the initial record. Use a synchronous reducer
and return a plain record. `batchSize` controls the number of rows read per page
and the number of active groups retained between pages. With a SQLite checkpoint,
larger sets of changed groups spill to a temporary table during the update.
The update metrics report new input rows in `evaluated`, changed groups in `written`
and all groups in `total`. Increment the pipeline revision and run a full refresh
when changing the reducer or initial values.

## Flows and backfills

Each named flow tracks its own position. New flows start at the beginning of their source. An ordinary flow reads every new batch. A one-time flow runs on its first update and again on full refresh, following the [Lakeflow flow model](https://docs.databricks.com/aws/en/ldp/concepts/flows).

```ts
const all = pipeline.createStreamingTable<Order>('orders');
pipeline.appendFlow('current', all, liveOrders, rows => rows);
pipeline.appendFlow('backfill', all, historicalOrders, rows => rows, { once: true });
```

Use disjoint inputs for a union. A materialized view receives complete tables in the same order as its dependency list. A temporary view lasts for one update, so it works well for joins, filtered inputs and snapshot reads.

## Data quality and recovery

A rule with action `warn` keeps the row, `drop` filters the row, and `fail` rolls back the update. Each rule counts its own passes and failures. A row matching multiple drop rules counts once toward the dataset's dropped total. Review the [expectation semantics](https://docs.databricks.com/aws/en/ldp/expectations) and the [orders example](../examples/orders.mts).

```ts
const pipeline = new Pipeline('billing', {
  checkpoint: '.lakeflow/billing.sqlite',
  revision: '1',
});
```

A checkpoint file can hold several independently named pipelines. Each update reads its starting version, evaluates the graph, and compares versions under a SQLite write lock. If another update wins, retry from the latest committed state. `pipeline.history(10)` returns the ten most recent attempts, newest first. Metrics for rolled-back attempts describe the work attempted. `pipeline.read(table)` always returns a detached copy of the latest committed rows.

Adding a dataset or a new flow preserves existing progress. When changing an existing callback's meaning, increment `revision` and use `await pipeline.run({ fullRefresh: true })`. A full refresh rebuilds from available sources and atomically replaces the prior state on success. Keep historical input available for a complete replay. Use trusted local checkpoint files and plan disk space for retained rows, cursor data, and update history.

## Change feeds

Choose `storedAs: 1` for current state or `storedAs: 2` for history. Use a nonempty key list. A key and sequence identify a unique change. Identical duplicate events collapse and conflicting events raise an error.

Use a finite number, bigint, string or a nonempty tuple of these values for `sequenceBy`.
When several changes share a millisecond, use `sequenceBy: row => [row.timestamp, row.position]`
with a numeric timestamp and a bigint source position. Lakeflow compares components from left
to right, so `[42, 2n]` comes before `[42, 10n]`. Strings sort lexicographically. Keep the tuple
length and each component’s type consistent across keys and restarts. History records the complete
tuple in `__START_AT` and `__END_AT`. To switch an existing feed from a scalar to a tuple,
replay it with `await pipeline.run({ fullRefresh: true })`.

```ts
const feed = pipeline.connect('changes', fromRows([
  { id: 1, sequence: 1, city: 'Lima', op: 'insert' },
  { id: 1, sequence: 6, city: null, op: 'delete' },
  { id: 1, sequence: 5, city: 'Quito', op: 'update' },
]));
const history = pipeline.autoCdc('customers', feed, {
  keys: ['id'],
  sequenceBy: row => row.sequence,
  applyAsDeletes: row => row.op === 'delete',
  except: ['sequence', 'op'],
  storedAs: 2,
});
await pipeline.run();
console.log(pipeline.read(history));
```

The two versions are Lima on `[1, 5)` and Quito on `[5, 6)`. An active row has `__END_AT: null`. The engine indexes events by key and replays changed keys in sequence order. A delete closes the current version. A later insert starts a fresh row.

`autoCdc` and `autoCdcFromSnapshot` capture their keys, rules and callbacks when you declare the table.
You can reuse the options object for another table. The original callbacks run on each update, so a
snapshot version callback can read the latest version from your source.

By default, an upsert preserves omitted top-level fields and replaces each supplied field in full.
Set `ignoreNullUpdates: true` to merge plain nested records field by field and keep existing values
where the update omits a field or supplies `null` or `undefined`. For example, applying
`{ address: { city: null, zip: '75001' } }` to `{ address: { city: 'Paris', zip: '75000' } }`
keeps Paris and updates the ZIP code to 75001. Arrays, dates and binary values are replaced in full.
To apply this behavior to every key in an existing checkpoint, replay the complete feed with
`await pipeline.run({ fullRefresh: true })`.

With a SQLite checkpoint, `autoCdc` stores each key’s ordered events and output together. A late event
reads and rebuilds that key’s history, preserving the first-seen order of keys. The update commits changed
groups, source pages and offsets together. In the update metrics, `written` counts materialized rows for
changed keys and `total` counts all visible rows. A delete can produce zero rows for a key in current-state mode.
Views that query the complete result still read all their inputs.

The first successful update of an older CDC checkpoint converts its source indexes into per-key history.
Allow memory for reading the source once and disk space for retained events and materialized rows. A backup
preserves the previous checkpoint for use with older builds. Use the upgraded build for every writer.

Run `node benchmarks/cdc.mjs 1000000 5000` after building to ingest a million keys in 5,000-row batches.
The benchmark reopens the checkpoint, inserts one late event, counts the SQLite group writes and verifies
the resulting history and an idle restart.

## Snapshots

For complete extracts, stage the rows and version from the same consistent snapshot. Supply increasing versions. A repeated version with identical rows is safe to replay. Versions follow the same ordering rules as CDC sequences, including tuples such as `version: () => [batch.timestamp, batch.position]`.

```ts
const snapshot = pipeline.temporaryView('extract', [], () => batch.rows);
const customers = pipeline.autoCdcFromSnapshot('customers', snapshot, {
  keys: ['id'],
  version: () => batch.version,
  storedAs: 2,
});
```

Each extract contains one row per key. Missing keys become deletes. Unchanged keys keep their original start version. A full refresh starts history with the supplied extract.

## Consume a Flink changelog

Use `fromFlinkChangelog` with the values emitted by a Flink table’s
`toChangelogStream()`. Choose columns that identify one live row, or use
`keys: []` for a global aggregate. The [runnable example](../examples/flink.mjs)
publishes a bounded Flink result to RocksDB and reopens both stores for each
page. With `flink-typescript`, `rocksdb-typescript` and Lakeflow installed,
run `node examples/flink.mjs` on Linux.

```ts
import { Pipeline, fromFlinkChangelog } from 'lakeflow';

const job = new Pipeline('daily', { checkpoint: './daily.sqlite' });
const totals = job.incrementalView('totals', fromFlinkChangelog({
  id: 'regional-totals',
  keys: ['region'],
  read: (offset) => log.readPage(offset),
}));
while ((await job.run()).hasMore) {
  // Each successful run commits one page and its downstream results.
}
console.table(job.read(totals));
```

The log supplies `{ offset, changes, hasMore }`. Start at `0n` and return the
stored offset of the first change, followed by a contiguous page of
`{ kind, row }` values in arrival order. Set `hasMore` for another available
page. At the end, return the requested offset and an empty array. Lakeflow
advances by the number of changes, including every retraction. A retry
requests the last committed position, and a full refresh starts at `0n`.
Keep each change at a stable position under the same source ID. For continuous
jobs, publish each Flink checkpoint once and retain the log for replay.

An insert or update-after replaces the whole row. A delete or update-before
removes its own key, so a key change works even across page boundaries.
Expectations see the final live image for each key in the page. Keys can
contain strings, booleans, finite numbers, bigints, dates and SQL nulls.
Integral numbers and equivalent bigints identify the same group. Use
`bigint` for integers beyond JavaScript’s safe range.

## Maintain an Enzyme view

Install the local `enzyme-typescript` archive alongside Lakeflow. Use a Delta
table with change data feed enabled and a durable checkpoint for each engine.

```ts
import { Enzyme } from 'enzyme-typescript';
import { Pipeline } from 'lakeflow';

const engine = new Enzyme({ checkpoint: './views.sqlite' }).registerDelta('orders', './orders');
try {
  const sales = engine.view('sales', 'SELECT city, SUM(cents) AS total FROM orders GROUP BY city');
  const job = new Pipeline('daily', { checkpoint: './jobs.sqlite' });
  const totals = job.incrementalView('totals', sales);
  await job.run();
  console.table(job.read(totals));
} finally {
  engine.close();
}
```

Use well-formed Unicode for pipeline names, dataset names and view keys. Each
poll supplies a distinct, nonempty string for each changed group. Lakeflow
validates these keys before publishing the rows and advancing the cursor.

Each update replaces the rows belonging to changed keys. An empty group removes
its previous rows. Lakeflow preserves first-seen key order and runs expectations
on the incoming rows. The result and cursor commit together with the pipeline.
A failed update can replay the same changes from Enzyme. Use
`job.run({ fullRefresh: true })` to initialize Lakeflow from the current view
after its cursor expires.

For a dedicated merge destination, use `job.connect('changes', sales.changes(['city']))`
and send that stream through `deliver` with `mergeIceberg` or `mergeDelta`. Use
all the projected grouping columns as non-null keys.

## Spark SQL

Install `spark-sql` for embedded queries.

```ts
import { sql } from 'lakeflow/sql';

const summary = pipeline.materializedView('summary', [orders], rows =>
  sql('SELECT count(*) AS n FROM orders WHERE cents >= $1', {
    orders: { columns: [{ name: 'cents', type: 'integer' }], rows },
  }, [100]),
);
```

Column definitions let SQL process empty batches. The query returns named records and preserves exact bigint values.

## Follow a Hudi table

Use an open `hudi-typescript` table with `changePage` support. Lakeflow
refreshes the handle at the start of each update. The [orders example](../examples/hudi.mjs)
follows a move and a delete through separate Iceberg and Delta deliveries.

```ts
import { openTable } from 'hudi-typescript';
import { Pipeline, hudiChanges } from 'lakeflow';

const orders = await openTable('./orders');
const pipeline = new Pipeline('shop', { checkpoint: './shop.sqlite' });
const feed = pipeline.connect('events', hudiChanges(orders, {
  keys: ['id'], initial: 'snapshot', maxCommits: 10,
}));
pipeline.autoCdc('current', feed, {
  keys: ['id'],
  sequenceBy: row => row._commit_version,
  applyAsDeletes: row => row._change_type === 'delete',
  except: ['_change_type', '_commit_version', '_commit_timestamp'],
});
await pipeline.run();
```

Choose a unique key for each live row. Include the partition columns for
keys that repeat across partitions. A move emits an update for a stable
key, or a delete and an insert when the key itself changes.

The default `initial: 'history'` follows retained commits from the start.
Snapshot mode starts with the current rows. Each page advances by whole
commits, including maintenance with zero changes. The cursor distinguishes
commits with the same completion time. Lakeflow uses the requested instant
as a bigint sequence and the completion time as a Date. Reserve the three
metadata names above and use calendar instants on the source.

Keep the source history available through the last acknowledged page.
After a schema change or restore, start with a full refresh and rebuild
the destination from the refreshed rows.

## Follow a shared Delta table

Use `sharedDeltaChanges` from `lakeflow/sharing` with an OpenSharing recipient.
The provider enables Change Data Feed on the source and shares its history.
The client holds the recipient profile. The connector reads through its public methods,
so Lakeflow can load this adapter with its built-in dependencies alone.

```ts
import { readFile } from 'node:fs/promises';
import { SharingClient } from 'opensharing-typescript/client';
import { Pipeline } from 'lakeflow';
import { sharedDeltaChanges } from 'lakeflow/sharing';

const client = new SharingClient(await readFile('retailer.share', 'utf8'));
const table = { share: 'store', schema: 'sales', name: 'orders' };
const job = new Pipeline('orders', { checkpoint: '.lakeflow/shared.sqlite' });
const feed = job.connect('changes', sharedDeltaChanges(client, table, {
  keys: ['id'], start: 0n, maxCommits: 10, maxFiles: 100,
}));
const current = job.autoCdc('current', feed, {
  keys: ['id'],
  sequenceBy: row => row._commit_version,
  applyAsDeletes: row => row._change_type === 'delete',
  except: ['_change_type', '_commit_version', '_commit_timestamp'],
});

for (;;) {
  const update = await job.run();
  if (!update.hasMore) break;
}
for (const order of job.rows(current)) console.log(order);
```

`start` is inclusive and defaults to `0n`. Choose a retained version with Change Data Feed
enabled. Shared version bounds fit safe JavaScript integers. The cursor and each row retain
the version as a `bigint`. Set `maxCommits` to limit each update to whole versions, including
empty commits. Set `maxFiles` to ask OpenSharing for smaller pages within a large commit.
Each page carries up to that many file actions. The provider chooses the page size by
default. Use `batchSize` to control how many rows Lakeflow stages in SQLite at a time.
You can change these limits while keeping the same checkpoint. Pass `signal` alongside
`keys` to cancel requests.

Choose unique business columns as keys for local and shared Delta changes. Lakeflow reserves
`_change_type`, `_commit_version` and `_commit_timestamp` for feed metadata. Each committed
cursor records the registration ID and last complete version. Reopen the same checkpoint
after an interrupted request. A replacement registration or a lower version calls for a
full refresh and reconciliation of downstream tables.

## Iceberg and Delta Lake

Install `iceberg-typescript` and `delta-typescript` for the [runnable round trip](../examples/lakehouse.mjs). The adapters load through separate package exports so each can also be used alone. The integration suite exercises Iceberg TypeScript 0.13.0 and Delta TypeScript 0.8.0.

### Incremental reads and writes

Use existing tables with compatible columns and a unique, stable key. For a mirror, start with an empty destination and a fresh checkpoint. This example applies inserts, updates and deletes to Iceberg in a single merge per delivered batch.

```ts
import { Pipeline } from 'lakeflow';
import { deltaChanges, mergeDelta } from 'lakeflow/delta';
import { icebergChanges, mergeIceberg } from 'lakeflow/iceberg';
import { LocalTable } from 'iceberg-typescript/table';
import { openTable } from 'delta-typescript';

const keys = ['id'];
const pipeline = new Pipeline('orders', { checkpoint: '.lakeflow/orders.sqlite' });
const feed = pipeline.connect('delta', deltaChanges('./input', { keys }));
await pipeline.run();
await pipeline.deliver('iceberg_mirror', feed, async rows =>
  mergeIceberg(await LocalTable.open('./mirror'), rows, keys),
);
```

To read the Iceberg mirror and apply its changes to another Delta table, use a separate pipeline and destination.

```ts
const back = new Pipeline('verification', { checkpoint: '.lakeflow/orders.sqlite' });
const changes = back.connect('iceberg', icebergChanges('./mirror', { keys }));
await back.run();
await back.deliver('delta_copy', changes, async rows =>
  mergeDelta(await openTable('./output'), rows, keys),
);
```

Use matching key lists on the connector and merge. Each change carries a complete row and metadata. Both adapters use `_change_type` (insert, update_postimage, or delete), `_commit_version` (bigint), and `_commit_timestamp` (Date). Iceberg also supplies `_snapshot_id`. Reserve these names for feed metadata. Merge helpers project the destination columns, use the latest event per key, preserve unrelated rows and skip identical updates. They expect compatible field names and values. Use a streaming transform for column conversions and preserve the change metadata.

For AUTO CDC, sequence by `row._commit_version`, apply deletes with `row._change_type === 'delete'`, and exclude the feed metadata through `except`. This keeps every intermediate version available for SCD Type 2 history.

### Follow an Iceberg REST catalog

Use a connected `RestCatalog` with client-side scan planning and file access.
Choose a stable, public `catalogId` for this warehouse. The checkpoint records
that label, the namespace and table name, and the source table UUID and snapshot.
Credentials stay on the client.

```ts
import { Pipeline } from 'lakeflow';
import { icebergChanges, mergeIceberg } from 'lakeflow/iceberg';
import { RestCatalog } from 'iceberg-typescript/rest';

const catalog = await RestCatalog.connect(process.env.ICEBERG_URL!, {
  token: process.env.ICEBERG_TOKEN!,
});
const table = { namespace: ['sales'], name: 'orders' };
const mirror = { ...table, name: 'orders_copy' };
const keys = ['id'];
const pipeline = new Pipeline('copy', { checkpoint: '.lakeflow/copy.sqlite' });
const feed = pipeline.connect('orders', icebergChanges(
  { catalogId: 'sales_warehouse', catalog, table },
  { keys, initial: 'snapshot', maxCommits: 5 },
));
for (;;) {
  const progress = await pipeline.run();
  await pipeline.deliver('replica', feed, async rows =>
    mergeIceberg(await catalog.loadTable(mirror), rows, keys),
  );
  if (!progress.hasMore) break;
}
```

Create an empty destination with matching columns first. Each read opens one
table version and keeps that view for the entire batch. Each delivery loads a
fresh destination handle and guards its schema and snapshot during the merge.
Use the same checkpoint and delivery name to recover after a restart. An optional
`signal` on `icebergChanges` supports cancellation during catalog reads and scans.

### Source boundaries

- **Delta.** Enable change data feed for the requested range. `deltaChanges(path, { keys, start: 0n })` starts at the given [inclusive Delta version](https://docs.delta.io/delta-change-data-feed/). Keyed mode reconciles deletes and inserts in one commit, including overwrite carryovers and primary key changes. Each key can have one before-image and one after-image per commit. The original `deltaChanges(path, 0n)` form returns the feed with update preimages filtered out.
- **Iceberg.** The local and catalog v2 and v3 adapter follows the main branch. It resumes after the stored snapshot, checks table identity, and uses the [snapshot sequence number](https://iceberg.apache.org/spec/) for ordering. Default history mode reads the retained changelog. For an initial load after older snapshots expire, use `icebergChanges(path, { keys, initial: 'snapshot' })` to start from live rows and follow subsequent changes. Retain the previous checkpoint snapshot for incremental reads.
- **Iceberg schema changes.** The cursor records the current schema ID and the `schema.name-mapping.default` property. A rename or a new mapping can change the rows read from the same snapshot. Run `await pipeline.run({ fullRefresh: true })` after either changes and once for older checkpoints with a saved snapshot. The previous output stays available until the replay commits. An interrupted first load restarts its staging automatically when these settings change. Both bootstrap modes apply the current schema.
- **Recovery.** Keep a single writer per destination. The source commits before delivery. Each stream and delivery name has an independent position. `deliver` advances it after the callback succeeds and returns the number of delivered events. A process exit after a target commit can replay that batch. The merge helpers are designed for this at-least-once behavior. Keep the same delivery name for retries and open the latest target handle inside each callback. A full refresh resets delivery positions. After a source replacement or history reset, reconcile the full destination with a complete publication.

### Complete table publication

Use `publishIceberg(table, rows)` or `publishDelta(table, rows)` for a dedicated output table. Each replaces the whole target in a separate native transaction. Empty results clear the target, and partitioned writes remove stale partitions. Open a fresh target handle when retrying a publication.

A standard Delta table can supply a complete snapshot with the default table settings.

```ts
import { publishIceberg } from 'lakeflow/iceberg';

const batch = new Pipeline('daily');
const orders = batch.materializedView('orders', [], async () => (await openTable('./input')).read());
await batch.run();
await publishIceberg(await LocalTable.open('./daily'), batch.read(orders));
```

For Iceberg input, use `Array.fromAsync((await LocalTable.open('./input')).scan())` in the view and publish its rows with `publishDelta`.

## Job execution

`runJob(tasks, { concurrency: 4 })` runs independent tasks concurrently. Each callback receives `attempt` and an `upstream` map of direct dependency results. `retries` counts extra attempts, and `retryDelayMs` controls the wait between attempts. The default `allSucceeded` condition requires all dependencies to succeed. Use `anyFailed` for recovery tasks and `allDone` for cleanup. Inspect the returned job status and task results for outcomes, errors and attempt counts.

## Share a source snapshot with search

Use the connector's snapshot token to keep a search page aligned with a completed pipeline update. The same token follows a Delta version or Iceberg snapshot through a direct read, a bounded replay and a SQLite restart. Delta includes the table ID, active file metadata and endpoint log digest. Iceberg includes the table UUID, snapshot ID, schema ID and name mapping. Delta Sharing uses the registration ID and version.

```ts
import { Pipeline } from 'lakeflow'
import { icebergChanges } from 'lakeflow/iceberg'
import { sync } from 'lakeflow/search'

const input = icebergChanges('./stations', { keys: ['id'], initial: 'snapshot' })
const pipeline = new Pipeline('map', { checkpoint: 'map.db' })
const changes = pipeline.connect('changes', input)
await pipeline.run()
const index = await sync({
  source: input,
  checkpoint: 'search.db',
  text: row => String(row.name),
  vector: row => embed(String(row.name)),
})
const page = index.search({ text: 'Berlin' }, { snapshot: pipeline.snapshot(changes) })
```

Supply your embedding function as `embed`. If the table advances between reads, bring the older consumer forward and query again with matching versions. Keep the same source and projection for both readers. The token identifies the source data. Application filters, transforms and models have their own revisions.

## Publish with destination receipts

Use a [managed publication](recovery.md) to track execution, delivery and readback together. The following example shows the underlying writer API.

Use `publish` with a dedicated `lakeflow/checkpoints` writer to deliver a committed stream to several destinations. The writer owns the offsets and stores a pending range before delivery. A retry finishes that range using its original boundaries, even when new rows arrive or the batch size changes.

```ts
import { Pipeline, fromRows } from 'lakeflow'
import { openWriter, publishFile, publishSqlite } from 'lakeflow/checkpoints'
import { SqliteStore } from 'lakeflow/checkpoints/sqlite'
import { DatabaseSync } from 'node:sqlite'

const pipeline = new Pipeline('orders', { checkpoint: 'stream.db' })
const orders = pipeline.connect('incoming', fromRows([{ id: 1n }, { id: 2n }]))
await pipeline.run()
const store = new SqliteStore('progress.db')
const db = new DatabaseSync('orders.db')
try {
  db.exec('CREATE TABLE IF NOT EXISTS orders(id INTEGER)')
  const writer = await openWriter(store, {
    pipeline: 'orders-export',
    source: pipeline.publicationSource(orders),
    sinks: ['database', 'archive'],
  })
  await pipeline.publish(orders, writer, async (rows, delivery) => {
    const result = delivery.sink === 'archive'
      ? await publishFile('orders-' + delivery.token + '.txt', delivery, rows.map(r => r.id).join('\n'))
      : await publishSqlite(db, delivery, tx => {
          const insert = tx.prepare('INSERT INTO orders VALUES (?)')
          for (const row of rows) insert.run(row.id)
        })
    return result.receipt
  }, { batchSize: 1000 })
} finally {
  store.close()
  db.close()
}
```

Publication uses partition zero and stream row offsets. Each sink receives its own copy of the rows. SQLite commits data and token together. The file adapter verifies identical bytes at the destination. Each destination becomes visible on its own commit. The writer advances only after all receipts arrive.

Run an existing pipeline once to initialize its publication identity. A full refresh creates a new generation. Choose a fresh writer pipeline name and destinations for that generation. Keep rows as ordinary records with exact integers, timestamps, bytes, nested arrays, maps or sets. The default delivery size is 1,024 rows.
