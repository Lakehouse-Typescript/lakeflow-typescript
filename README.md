# Lakeflow TypeScript

Build streaming tables and materialized views from typed sources in Node.js. Check each row as it arrives, update running totals and save progress in SQLite so the pipeline can resume.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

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

## Command line

After `npm run build`, use `node dist/cli.js --help` for pipeline commands or `node dist/cli.js --version` to check the build.

Use `node dist/cli.js plan ./examples/files.mjs` to inspect the file pipeline before running it. The [shared table example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#resume-a-shared-table) shows which rows a restarted pipeline receives.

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
