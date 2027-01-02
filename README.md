# LakeFlow TypeScript

Build streaming tables and materialized views in Node.js. Publish changes to Iceberg and Delta, resume interrupted batches and compare each destination with the committed result. One npm package provides the pipeline API, independent modules and the `lakeflow` command.

Node.js 22.18+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders pipeline](examples/orders.mts) from the repository root to see how a new sale affects regional totals.

```sh
npm ci
npm run demo
```

The pipeline keeps orders with positive amounts. A new 300-cent sale in the west changes just one [grouped total](docs/pipelines.md#incremental-grouped-totals).

The script prints the totals after the second update. The table shows both updates side by side.

| Region | First update | Second update |
| --- | ---: | ---: |
| west | 1,500 cents | 1,800 cents |
| east | 900 cents | 900 cents |

## Use the npm package

[Install from source](#install-from-source) to use this checkout in another project. Import the pipeline API from `lakeflow` and use the `lakeflow` command to plan and run saved pipelines.

```ts
import { Pipeline, fromRows } from 'lakeflow';

const pipeline = new Pipeline('orders');
const orders = pipeline.connect('orders', fromRows([{ region: 'west', cents: 1500 }]));
await pipeline.run();
console.log(pipeline.read(orders)); // [{ region: 'west', cents: 1500 }]
```

## Modules

Install `lakeflow` once. For example, change `from 'lakecheckpoints/sqlite'` to `from 'lakeflow/checkpoints/sqlite'` and `lakediff compare` to `lakeflow diff compare`. Each guide includes the corresponding imports and examples.

| Task | Entry point | Guide |
| --- | --- | --- |
| Build a pipeline, job or materialized view | `lakeflow`, `lakeflow/sql` | [Pipelines](docs/pipelines.md) |
| Track delivery, resume and verify output | `lakeflow/recovery` | [Recover a publication](docs/recovery.md) |
| Connect to tables | `lakeflow/iceberg`, `lakeflow/delta`, `lakeflow/sharing` | [Table changes](GUIDE.md#move-changes-between-iceberg-and-delta-lake) |
| Keep offsets and receipts | `lakeflow/checkpoints`, `lakeflow/checkpoints/sqlite` | [Checkpoint stores](docs/checkpoints.md) |
| Coordinate writers through FoundationDB | `lakeflow/coordination` | [Transactional checkpoints](docs/recovery.md#foundationdb) |
| Compare keyed or sorted rows | `lakeflow/diff` | [Reconciliation](docs/diff.md) |
| Replay lost replies and restarts | `lakeflow/replay` | [Replay plans](docs/replay.md) |
| Schedule faults and check concurrent histories | `lakeflow/simulation`, `lakeflow/verification` | [Testing](docs/testing.md) |
| Stage, review and merge changes | `lakeflow/branch` | [Reviews](docs/branch.md) |
| Plan compaction and cleanup | `lakeflow/pilot` | [Maintenance](docs/pilot.md) |
| Fuse rankings and update an index | `lakeflow/search`, `lakeflow/search/local` | [Hybrid search](docs/search.md) |
| Encode exact rows, contracts and Arrow batches | `lakeflow/types`, `lakeflow/types/arrow` | [Representations](docs/types.md) |

Use `iceberg-typescript` and `delta-typescript` together for reviews, or the corresponding engine for a single table adapter. Add `spark-sql` for SQL, `arrow-typescript` for Arrow, and `lucene-typescript` with `faiss-typescript` for local hybrid indexes. The core pipeline and reconciliation tools work with Node.js alone.

Keep existing checkpoint paths, table IDs and replay plans when updating imports. [Module origins](docs/origins.md) records the source revisions.

## Command line

After `npm run build`, use `node dist/cli.js --help` for pipeline commands or `node dist/cli.js --version` to check the build.

Use `node dist/cli.js plan ./examples/files.mjs` to inspect the file pipeline before running it. The [shared table example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#resume-a-shared-table) shows which rows a restarted pipeline receives.

### Try recovery

From a built checkout, run this example in a fresh directory. It saves two copies of a batch, then checks every row against the committed stream.

```sh
root=$PWD
cd "$(mktemp -d)"
node "$root/dist/cli.js" run "$root/examples/recovery.mjs"
node "$root/dist/cli.js" status "$root/examples/recovery.mjs"
node "$root/dist/cli.js" verify "$root/examples/recovery.mjs"
node "$root/dist/cli.js" repair "$root/examples/recovery.mjs" --dry-run
cd "$root"
```

Use `lakeflow resume <module>` after an interruption. See [recovery](docs/recovery.md) for per-destination offsets and [testing](docs/testing.md) for seeded faults, worker histories and local benchmarks.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `lakeflow`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `lakeflow` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/lakeflow" --version
```

## Guides

[Stage large Iceberg and Delta commits](docs/pipelines.md#stage-large-commits-and-snapshot-bootstraps) · [Declare a pipeline](GUIDE.md#declare-a-pipeline) · [Checkpoint partitions](GUIDE.md#checkpoint-immutable-partitions) · [Move changes between Iceberg and Delta Lake](GUIDE.md#move-changes-between-iceberg-and-delta-lake) · [Follow an Iceberg REST catalog](docs/pipelines.md#follow-an-iceberg-rest-catalog) · [Development](GUIDE.md#development)
