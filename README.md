# Lakeflow TypeScript — Streaming tables and data pipelines

Build a local data pipeline from typed sources, streaming tables and materialized views. Run it from Node.js, inspect quality metrics, and resume from a SQLite checkpoint. The core uses Node.js built-ins. Apache Iceberg, Delta Lake and Spark SQL are optional integrations.

Node.js 22.15+ · [Quick start](#quick-start) · [Partition checkpoints](#checkpoint-immutable-partitions) · [Features](FEATURES.md) · [Examples](examples) · [Development](#development) · [License](#license)

## Quick start

Run two updates from the checkout to see how the pipeline resumes. For a
small in-memory example, jump to [Declare a pipeline](#declare-a-pipeline).

```sh
npm ci
npm run example
```

The [orders example](examples/orders.mts) keeps orders with a positive amount. On the second update, the streaming table processes one new order for 300 cents. The materialized view combines it with the accepted orders from the first update.

| Region | First update | Second update |
| --- | ---: | ---: |
| west | 1,500 cents | 1,800 cents |
| east | 900 cents | 900 cents |

The example uses `dependsOn: ['refresh']` to start the report after the update succeeds. Use `dependsOn` wherever execution order matters. Independent tasks can run together, up to the job’s `concurrency` setting.

To use the package in another project, run `npm pack` here and install the resulting archive with `npm install /path/to/lakeflow-typescript-0.1.0.tgz`.

## Move changes between Iceberg and Delta Lake

Run `npm run example:lakehouse` to try the [round trip](examples/lakehouse.mjs) in a temporary directory. It reads a Delta change feed, merges changes into Iceberg, and reads Iceberg changes back into a second Delta table. Both connectors emit two initial rows, three changes after a replacement, and zero changes on the final pass.

The [integration guide](docs/pipelines.md#iceberg-and-delta-lake) covers keyed merges, complete table publication, and restart recovery. Use `npm run test:local` to compile and test against local Iceberg and Delta sources.

For a remote table, [follow a shared Delta table](docs/pipelines.md#follow-a-shared-delta-table)
with an OpenSharing recipient. The connector resumes at the next complete version
and uses the same keyed change records as the local Delta reader.

## Declare a pipeline

Save this as `sales.mts` in a project with the package installed. Run it with `node --experimental-strip-types sales.mts`.

```ts
import { Pipeline, expect, fromRows } from 'lakeflow-typescript';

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

An installed package provides the `lakeflow` command in place of `node dist/cli.js`. Each command loads a trusted ESM module that default-exports a Pipeline. Use a checkpoint for runs across processes. CLI output represents bigint values as decimal strings.

## Checkpoint immutable partitions

Use `fromPartitions` when each file or object has a stable key and arrives complete. This example processes one partition per update. The second update picks up a late arrival whose name sorts before the first.

```js
import { Pipeline, fromPartitions } from 'lakeflow-typescript';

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

The [Parquet replay example](examples/partition-replay.mjs) interrupts delivery after Iceberg commits, then reopens the checkpoint and retries. A merge by order ID keeps one copy of each order. Run it in a project with local builds of `lakeflow-typescript`, `opendal-typescript`, `parquet-typescript`, `daft-typescript`, `iceberg-typescript` and `iceberg-sql` installed.

```sh
node node_modules/lakeflow-typescript/examples/partition-replay.mjs
# Verified 3 orders and 720 cents
```

## Process larger streams

Run `node --experimental-strip-types examples/batches.mts` after building to see how the [batch example](examples/batches.mts) reads a JSON Lines file in three updates. Each update adds just the new orders to a running total. The sink receives two independently acknowledged batches.

The [batching guide](docs/pipelines.md#bounded-streaming) covers source limits, backfills, paged scans, checkpoint upgrades, and delivery retries. Run `npm run bench:stream` for a local million-row exercise. Use `npm run bench:stream -- 100000 5000` for a smaller run. The benchmark verifies each delivered ID, reopens the checkpoint, and checks the complete sequence again.

## Execution model

This independent implementation runs one microbatch per update in a single Node.js process. With a SQLite checkpoint, append-only tables retain their history on disk in indexed pages. A streaming update reads the rows since each flow’s last offset, and the same transaction commits new pages, progress and update metrics. Size batches for available memory and keep space on disk for retained history. Full-table queries, AUTO CDC and in-memory mode also need room for their input or working state. The [pipeline guide](docs/pipelines.md) covers backfills, change data capture, recovery, task dependencies, and publishing to Iceberg and Delta Lake.

The design follows the ingestion, transformation, and orchestration model in the [Databricks Lakeflow overview](https://www.databricks.com/blog/announcing-general-availability-databricks-lakeflow). The [declarative pipelines article](https://www.databricks.com/blog/bringing-declarative-pipelines-apache-spark-open-source-project) informed dependency planning and checkpoints. The [AUTO CDC walkthrough](https://www.databricks.com/blog/stop-hand-coding-change-data-capture-pipelines) informed the out-of-order change and snapshot examples.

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

For local interoperability checks, install the development dependencies in each checkout. `npm run test:local` builds isolated copies of the sources in `../iceberg-typescript` and `../delta typescript`, then compiles Lakeflow and runs the suite against those builds. Set `ICEBERG_DIR` and `DELTA_DIR` to use other checkout locations.

## License

[Apache License 2.0](LICENSE)
