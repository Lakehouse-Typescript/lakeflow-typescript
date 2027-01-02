# LakeFlow pipelines, checkpoints and connectors

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Choose a module](README.md#modules)
- [Resume and verify delivery](docs/recovery.md)
- [Simulate and verify failures](docs/testing.md)
- [Order tasks in a job](#order-tasks-in-a-job)
- [Move changes between Iceberg and Delta Lake](#move-changes-between-iceberg-and-delta-lake)
- [Declare a pipeline](#declare-a-pipeline)
- [Run from the command line](#run-from-the-command-line)
- [Checkpoint immutable partitions](#checkpoint-immutable-partitions)
- [Share a source snapshot with search](docs/pipelines.md#share-a-source-snapshot-with-search)
- [Publish with destination receipts](docs/pipelines.md#publish-with-destination-receipts)
- [Process larger streams](#process-larger-streams)
- [Execution model](#execution-model)
- [Guides](#guides)
- [Development](#development)

## Order tasks in a job

The [orders example](README.md#quick-start) uses `dependsOn: ['refresh']` to start the report after the update succeeds. Use `dependsOn` wherever execution order matters. Independent tasks can run together, up to the job’s `concurrency` setting.

To use the package in another project, run `npm pack` here and install the resulting archive with `npm install /path/to/lakeflow-0.1.0.tgz`.

## Move changes between Iceberg and Delta Lake

Run `npm run example:lakehouse` to try the [round trip](examples/lakehouse.mjs) in a temporary directory. It reads a Delta change feed, merges changes into Iceberg, and reads Iceberg changes back into a second Delta table. Both connectors emit two initial rows, three changes after a replacement, and zero changes on the final pass.

The [integration guide](docs/pipelines.md#iceberg-and-delta-lake) covers keyed merges, complete table publication, and restart recovery. Use `npm run test:local` to compile and test against local Iceberg and Delta sources.

For a remote table, [follow a shared Delta table](docs/pipelines.md#follow-a-shared-delta-table)
with an OpenSharing recipient. The connector resumes at the next complete version
and uses the same keyed change records as the local Delta reader.

## Declare a pipeline

Save this as `sales.mts` in a project with the package installed. Run it with `node --experimental-strip-types sales.mts`.

```ts
import { Pipeline, expect, fromRows } from 'lakeflow';

type Order = { cents: number };
const orders: Order[] = [{ cents: 300 }, { cents: -50 }];
const pipeline = new Pipeline('sales');
const bronze = pipeline.connect('bronze', fromRows(orders));
const silver = pipeline.streamingTable('silver', bronze, rows => rows, {
  expectations: [expect<Order>('positive_amount', row => row.cents > 0, 'drop')],
});
const gold = pipeline.materializedView('gold', [silver], rows => [
  { total: rows.reduce((sum, row) => sum + row.cents, 0) },
]);

await pipeline.run();
orders.push({ cents: 100 });
const update = await pipeline.run();
console.log(pipeline.read(gold)); // [{ total: 400 }]
console.log(update.metrics.find(step => step.dataset === 'silver')?.written); // 1
```

The streaming transform sees new rows. The materialized view computes the total over every accepted row. A checkpoint path in the constructor persists all three tables, their progress, and update history.

## Run from the command line

From a fresh checkout after building, try the [file pipeline](examples/files.mjs).

```sh
mkdir -p inbox
printf '%s\n' '{"cents":300}' '{"cents":-50}' > inbox/001.jsonl
node dist/cli.js plan examples/files.mjs
node dist/cli.js run examples/files.mjs
printf '%s\n' '{"cents":100}' > inbox/002.jsonl
node dist/cli.js run examples/files.mjs
node dist/cli.js read examples/files.mjs gold
node dist/cli.js history examples/files.mjs 2
```

The gold table contains two orders totaling 400 cents. Run `node examples/watch.mjs` to process arriving files until Ctrl+C. Place each complete file in the inbox under a unique name. Use `run examples/files.mjs --full-refresh` to rebuild tables from the files currently present.

Give each field in a JSON object a unique name. For example, `"id"` and `"\u0069d"` decode to the same name. LakeFlow reports the file and line for a duplicate and keeps the last successful checkpoint. After correcting a partially processed file, use `--full-refresh` to replay it.

An installed package provides the `lakeflow` command in place of `node dist/cli.js`. Each command loads a trusted ESM module that default-exports a Pipeline. Use a checkpoint for runs across processes. CLI output represents bigint values as decimal strings.

## Checkpoint immutable partitions

Use `fromPartitions` when each file or object has a stable key and arrives complete. This example processes one partition per update. The second update picks up a late arrival whose name sorts before the first.

```js
import { Pipeline, fromPartitions } from 'lakeflow';

const files = new Map([['b', [{ id: 2n, cents: 250 }]]]);
const job = new Pipeline('sales');
const orders = job.connect('orders', fromPartitions({
  id: 'inbox-v1',
  list: () => [...files.keys()].sort(),
  read: key => files.get(key),
}));
await job.run();
files.set('a', [{ id: 1n, cents: 120 }]);
await job.run();
console.log(job.read(orders).map(row => row.cents)); // [250, 120]
```

Pass `{ checkpoint: 'sales.sqlite' }` to the pipeline constructor to resume across processes. The [partition guide](docs/pipelines.md#immutable-partitions) covers batch sizes, empty files and retries.

Readers can reuse a buffer between calls. LakeFlow snapshots each batch returned by `read(key)` and each row returned by a custom `jsonFiles` decoder. Return structured-cloneable values and keep each row in a single partition distinct until the batch is ready.

The [Parquet replay example](examples/partition-replay.mjs) interrupts delivery after Iceberg commits, then reopens the checkpoint and retries. A merge by order ID keeps one copy of each order. Run it in a project with local builds of `lakeflow`, `opendal-typescript`, `parquet-typescript`, `daft-typescript`, `iceberg-typescript` and `iceberg-sql` installed.

```sh
node node_modules/lakeflow/examples/partition-replay.mjs
# Verified 3 orders and 720 cents
```

## Process larger streams

Run `node --experimental-strip-types examples/batches.mts` after building to see how the [batch example](examples/batches.mts) reads a JSON Lines file in three updates. Each update adds just the new orders to a running total. The sink receives two independently acknowledged batches.

The [batching guide](docs/pipelines.md#bounded-streaming) covers source limits, backfills, paged scans, checkpoint upgrades, and delivery retries. Run `npm run bench:stream` for a local million-row exercise. Use `npm run bench:stream -- 100000 5000` for a smaller run. The benchmark verifies each delivered ID, reopens the checkpoint, and checks the complete sequence again.

## Execution model

This independent implementation runs one microbatch per update in a single Node.js process. With a SQLite checkpoint, append-only tables retain their history on disk in indexed pages. A streaming update reads the rows since each flow’s last offset, and the same transaction commits new pages, progress and update metrics. Size batches for available memory and keep space on disk for retained history. AUTO CDC stores history and materialized rows by key, so each update replays only the keys in its batch. Full-table queries and in-memory mode also need room for their input or working state. The [pipeline guide](docs/pipelines.md) covers backfills, change data capture, recovery, task dependencies, and publishing to Iceberg and Delta Lake.

The design follows the ingestion, transformation, and orchestration model in the [Databricks LakeFlow overview](https://www.databricks.com/blog/announcing-general-availability-databricks-lakeflow). The [declarative pipelines article](https://www.databricks.com/blog/bringing-declarative-pipelines-apache-spark-open-source-project) informed dependency planning and checkpoints. The [AUTO CDC walkthrough](https://www.databricks.com/blog/stop-hand-coding-change-data-capture-pipelines) informed the out-of-order change and snapshot examples.

## Guides

[Pipeline guide](docs/pipelines.md) · [Orders example](examples/orders.mts) · [Lakehouse example](examples/lakehouse.mjs)

## Development

```sh
npm ci
npm test
npm run format:check
npm pack
```

The test command builds the library, checks the public TypeScript API and examples, then runs local unit and integration tests.

For local interoperability checks, install the development dependencies in each checkout. `npm run test:local` builds isolated copies of the sources in `../iceberg-typescript` and `../delta typescript`, then compiles LakeFlow and runs the suite against those builds. Set `ICEBERG_DIR` and `DELTA_DIR` to use other checkout locations.
