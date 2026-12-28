# Lakeflow TypeScript — Streaming tables and materialized views

Build data pipelines in Node.js with typed sources, quality checks and SQLite checkpoints. Process new events incrementally and refresh materialized views over the results.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakeflow-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders pipeline](examples/orders.mts) from this checkout.

```sh
npm ci
npm run example
```

The first update keeps orders with a positive amount. The second reads one new order worth 300 cents. The [grouped aggregate](docs/pipelines.md#incremental-grouped-totals) updates just the western region’s total.

| Region | First update | Second update |
| --- | ---: | ---: |
| west | 1,500 cents | 1,800 cents |
| east | 900 cents | 900 cents |

## Guides

[Stage large Iceberg and Delta commits](docs/pipelines.md#stage-large-commits-and-snapshot-bootstraps) · [Declare a pipeline](GUIDE.md#declare-a-pipeline) · [Checkpoint partitions](GUIDE.md#checkpoint-immutable-partitions) · [Move changes between Iceberg and Delta Lake](GUIDE.md#move-changes-between-iceberg-and-delta-lake) · [Follow an Iceberg REST catalog](docs/pipelines.md#follow-an-iceberg-rest-catalog) · [Development](GUIDE.md#development)
