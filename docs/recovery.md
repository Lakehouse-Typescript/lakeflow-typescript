# Recover a publication

[Modules](../README.md#modules) · [File example](../examples/recovery.mjs) · [Checkpoint stores](checkpoints.md) · [Reconciliation](diff.md)

A pipeline update commits its input cursor and local rows together. Publication has its own ledger. A managed publication ties both to a third check that reads the destinations independently.

## Publish an ordered change feed

Use an existing Delta table and Iceberg table with an `id` long and `cents` integer. Give each key one complete after-image or delete per commit in ascending commit order. The expected dataset holds the latest rows. The stream retains every change for delivery.

```ts
import { Pipeline, fromRows } from 'lakeflow'
import { publication as manage } from 'lakeflow/recovery'
import { deltaDestination } from 'lakeflow/delta'
import { icebergDestination } from 'lakeflow/iceberg'

const pipeline = new Pipeline('orders', { checkpoint: 'orders.sqlite' })
const keys = ['id'] as const
const feed = pipeline.connect('incoming', fromRows([
  { id: 1n, cents: 100, _change_type: 'insert', _commit_version: 1n },
  { id: 1n, cents: 200, _change_type: 'update_postimage', _commit_version: 2n },
]))
const expected = pipeline.autoCdc('current', feed, {
  keys,
  sequenceBy: row => row._commit_version,
  applyAsDeletes: row => row._change_type === 'delete',
  except: ['_change_type', '_commit_version'],
})
export const publication = manage(pipeline, feed, {
  name: 'orders-export',
  store: 'receipts.sqlite',
  targets: [await deltaDestination('delta', keys), await icebergDestination('ice', keys)],
  expected,
  compare: { keys, runRows: 8192, maxSamples: 10 },
  batchSize: 1,
})
export default pipeline
```

Save the module as `orders.mts`. Each command loads your trusted module in the current directory. Keep module initialization limited to declarations and opening existing tables so inspections stay read-only.

| Command | Result |
| --- | --- |
| `lakeflow run orders.mts` | Commit one update, publish all outstanding batches and compare snapshots |
| `lakeflow status orders.mts` | Show local execution, committed version, pending range, writer epoch and each sink’s confirmed offset |
| `lakeflow resume orders.mts` | Claim a new epoch, finish outstanding deliveries and verify the committed result |
| `lakeflow verify orders.mts` | Compare pinned destination snapshots with the committed dataset |
| `lakeflow doctor orders.mts` | Recommend `run`, `resume`, `review` or `none` |
| `lakeflow repair orders.mts --dry-run` | Preview missing, changed, extra and duplicate rows, including sample keys and snapshots |

`execution: completed` refers to one local update. `delivery: delivered` means every sink confirmed the committed stream through the reported offset. `status` reports verification as `unchecked` or `waiting`. Run `verify` for a fresh `matched` or `mismatch` verdict. When `hasMore` is true, repeat `run` to consume the next bounded update. CLI reports encode bigint values as decimal strings. Incomplete verification and differences produce a nonzero exit status.

After a lost acknowledgement, `resume` reuses the pending range and delivery token, even if `batchSize` changes. A sink with a saved receipt is skipped. Each table publishes independently, so a reader can briefly see different versions. A keyed retry applies only the final value of each key in its batch. Review detected drift against the listed snapshots before applying a correction. The repair command only produces a preview.

## Writer ownership

Use one publication name for one stream generation and set of destinations. Built-in table destinations include table identity and merge keys in their sink names. For a full refresh, use a fresh publication name and fresh destinations. Preserve the original ledger for recovery.

Each `openWriter` claim advances the epoch. The built-in Iceberg and Delta merge and replacement helpers check the current ledger version after opening the table. The native commit uses that pinned parent so a concurrent table update forces the stale commit to fail. Stop a worker that receives `FENCED`. Let the active worker finish the pending batch.

For a custom sink, persist `delivery.token` atomically with the effect. When the sink supports conditional commits, pin its version, await `assertDeliveryCurrent()` from `lakeflow/checkpoints` inside the writer callback, then commit against that exact version. Retry conflicts by reopening the active writer and reading a fresh parent. External clients provide their own conditional writes and deduplication.

## FoundationDB

Install [foundationdb-typescript](https://github.com/Lakehouse-Typescript/foundationdb-typescript) alongside LakeFlow. Pass a transactional database to `FoundationDBStore`. The application owns the connection.

```ts
import { open } from 'foundationdb-typescript'
import { FoundationDBStore } from 'lakeflow/coordination'
import { openWriter } from 'lakeflow/checkpoints'

const db = open({ path: 'coordination.sqlite' })
try {
  const store = new FoundationDBStore(db, 'billing')
  const writer = await openWriter(store, {
    pipeline: 'orders-export', source: 'orders/v1', sinks: ['archive'],
  })
  console.log(await writer.snapshot())
} finally {
  db.close()
}
```

For the cluster client, supply `openCluster({ clusterFile })` from the same package and configure its native client. A publication accepts the store object directly. The shared store coordinates the delivery ledger. Every worker also needs access to the same committed stream generation.

The adapter commits a version header and chunks of up to 90,000 bytes in a single transaction. It accepts up to 8,000,000 bytes per value. Keep the namespace and key short to leave room for transaction metadata. An ambiguous commit result propagates to the caller. Read the checkpoint and resume with the original identity to resolve it.
