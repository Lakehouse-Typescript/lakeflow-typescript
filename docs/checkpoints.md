# Restarting a multi-sink stream

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/checkpoints)

[Choose stable identities](#choose-stable-identities) · [Recover a write](#recover-a-write) · [Publish to local destinations](#publish-to-local-destinations) · [Kafka clients](#kafka-clients) · [Storage and contention](#storage-and-contention)

## Choose stable identities

Give each independent stream a `pipeline` and a `source` that identifies the stream incarnation. A topic recreation, new consumer meaning or new sink set starts a new pipeline. An optional `start` map gives each partition its initial next offset. Other partitions begin at zero. Reopen with the same source and sink set to increment the writer epoch. The original sink order determines delivery order.

An input batch contains a stable `id`, a `digest` of the input and transformation version, and one half-open `[from, to)` range for every included partition. The next batch starts at the committed end. Source partition numbers are nonnegative safe integers. Offsets are nonnegative `bigint` values. Keep the original payload available in a replayable source or durable staging area.

## Recover a write

Use `lakeflow checkpoints inspect FILE PIPELINE` to review a saved v1 ledger. Reopen the same database file and pipeline to continue from the existing offsets, writer epoch and sink receipts.

1. Call `openWriter(store, options)` on startup. The store claims a new epoch with an atomic version check.
2. Read `await writer.snapshot()`. The committed `offsets` and `state` form one recovery point. If `pending` is present, reload that exact batch using its ranges, recompute its digest and call `run` again.
3. The coordinator saves a pending intent before the first callback. Each sink receives a stable token, a monotonic writer epoch, an isolated batch copy, source and pipeline. Write the token and effect in one destination transaction. Return the same durable receipt string for an already applied token. A sink can fence in-flight stale owners by checking the epoch in that transaction.
4. The writer records each receipt. The last receipt publishes the offsets and optional operator state in a single compare-and-swap. A missing state preserves the previous bytes, `null` clears them and an empty byte array is a valid state.
5. Acknowledge the returned offsets to the source after `run` resolves. Repeating a retained batch returns its receipt with `replayed: true` and the current offsets. The most recent 16 commits are retained by default. Choose `retention` for the expected retry window. Older, already consumed ranges produce a gap error.

Delivery is at least once. Atomic token deduplication at each destination gives one effect per token. Separate sinks can observe each other's work at different times. This local protocol takes inspiration from [Flink checkpoint recovery](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/checkpoints/) and uses its own storage format.

## Publish to local destinations

Pass the original delivery object from `writer.run` to one of the adapters. Return its `receipt` to the writer. The first successful call sets `written: true`. A retry that finds the published data returns the same receipt and `written: false`.

| Adapter | Destination | Recovery check |
| --- | --- | --- |
| `await publishSqlite(db, delivery, write)` | A dedicated `node:sqlite` DatabaseSync connection | Match the token stored alongside the SQL writes. |
| `await publishAdbcSqlite(connection, delivery, write)` | A dedicated ADBC SQLite connection with autocommit enabled | Match the same SQLite receipt format. |
| `await publishPostgres(connection, delivery, write)` | An embedded PostgreSQL database or an idle checked-out client | Check the token and effect in one transaction. |
| `await publishFile(path, delivery, data)` | An immutable UTF-8 string or Uint8Array | Compare every byte at the destination. |

### SQLite transactions

Use a unique batch ID for the lifetime of the pipeline, source and sink. Put every input and transformation version that can alter the result in the batch digest. Both SQLite adapters reserve that identity in `lakehouse_receipts_v1` and commit the token and data in one transaction. Retain the table alongside the published data. A reused batch ID with a different token raises `CONFLICT`. Concurrent calls on separate connections either match the committed receipt or retry the original batch after SQLite reports contention.

Use the supplied connection for the full callback and let the adapter manage the transaction. Await all work, propagate failures for rollback and keep the connection dedicated until the promise settles. Choose local storage and durable SQLite synchronization for committed writes. After a lost connection, reopen and retry the original batch.

Overlapping calls to `publishAdbcSqlite` on the same connection return a `BUSY` error, even during setup. Wait for the first call to settle before retrying, or use a separate connection for concurrent work.

The [ADBC example](../examples/checkpoints/adbc.mjs) uses Node.js 24.16 or newer with `adbc-typescript` and `arrow-typescript`. The callback receives the original typed connection, so a streaming transfer can use the same transaction.

```ts
import { transfer } from 'adbc-typescript'
import { publishAdbcSqlite } from 'lakeflow/checkpoints'

await writer.run(batch, async delivery => {
  const result = await publishAdbcSqlite(destination, delivery, tx =>
    transfer(source, 'SELECT * FROM stations', tx, 'stations'))
  return result.receipt
})
```

### PostgreSQL transactions

Use a `postgres-database` instance, a connected `PostgresProtocolClient` or a
`pg` client with `getTransactionStatus()`. For a pool, check out one client
and keep it dedicated until publication settles. The callback receives the
embedded transaction or the same wire client, including its typed query methods.

```ts
import { publishPostgres } from 'lakeflow/checkpoints'

await writer.run(batch, async delivery => {
  const result = await publishPostgres(client, delivery, async tx => {
    for (const row of orders) {
      await tx.query('INSERT INTO orders (id, cents) VALUES ($1, $2)', [row.id, row.cents])
    }
  })
  return result.receipt
})
```

Keep the same database and schema across retries. Allow the first publisher to
create `lakehouse_receipts_v1` there and retain it alongside the destination.
The adapter reserves the batch key, runs the callback once for a new token,
checks the receipt and commits. Let it own transaction control. After a lost
commit reply, reconnect and resubmit the original batch. A matching receipt
returns `written: false`. A different token for the same key raises `CONFLICT`.

The [PostgreSQL example](../examples/checkpoints/postgres.mjs) uses local builds of
`postgres-database` and `lakeflow`. Run
`node node_modules/lakeflow/examples/checkpoints/postgres.mjs` with both
installed. Each restart keeps the confirmed file and reuses the PostgreSQL
receipt for the balance change.

### Immutable files

Choose a stable, unique path per batch in an existing directory. Supply identical bytes on each retry, including stable encoder metadata. The path and contents identify the file. An existing file with different bytes raises `CONFLICT` and keeps its original contents. Keep published paths immutable for the full replay window.

Use local storage with hard links and directory sync. The adapter flushes a staged file beside its destination, links it atomically at the final path and syncs the parent directory before returning. A hard stop can leave a hidden `.lakecheckpoints-*.part` staging file. Readers can select the final path directly. Clean up leftover staging files while publishers are stopped.

## Kafka clients

```ts
const snapshot = await writer.snapshot()
const ranges = kafkaRanges(records, { start: snapshot.offsets })
const commit = await writer.run({ id, digest, ranges }, persist)
await consumer.commit(kafkaOffsets(topic, commit.offsets, 'bigint'))
```

Use `kafkaRanges` on one topic, with increasing offsets per partition. The default expects contiguous deliveries. Pass a boolean for `allowGaps`. Strings such as `"false"` raise `INVALID` before any records are read.

For a source that deliberately skips offsets, such as a compacted log, set `allowGaps: true` and supply the committed `start` to include a skipped prefix. A supplied map uses the writer's initial cursor of zero for each new partition. For example, a new partition first seen at offset 17 contributes the range `[0, 18)`. Omit `start` for standalone conversion beginning at each partition's first observed offset.

Filter the returned commit map to assigned partitions if one checkpoint covers multiple consumers. Kafka Platform accepts bigint offsets. KafkaJS accepts the default decimal strings. Turn off consumer auto-commit to let the writer control progress.

## Storage and contention

`MemoryStore` is process-local. `SqliteStore` uses the built-in Node SQLite module. A writable session configures [WAL](https://www.sqlite.org/wal.html), FULL synchronization and a five-second busy timeout. Place the database on local storage with a writable parent directory. Call `close()` or use explicit resource management. Large operator state can live in a separate object with a small immutable reference in the checkpoint.

A custom `CheckpointStore` provides linearizable `read(key)` and `compareAndSwap(key, expected, value)`. After each successful write, the writer checks that the acknowledged version still belongs to it before continuing delivery or returning offsets. A store can implement `isCurrent(key, version)` as a linearizable version check to skip reading the full value. A store with just the two required operations uses `read` for the check. An absent row compares against `undefined`. A successful create sets version `1n`. Each successful update increments it by one. Resolve only after durable commit. Preserve the opaque value exactly. The frame includes a version and a checksum to detect accidental corruption.

| Condition | Response |
| --- | --- |
| `INVALID` | Correct the identifiers, offsets or receipt. |
| `GAP` | Seek to the committed positions and rebuild the next batch. |
| `CONFLICT` | Match the pending batch or restore the original source, initial offsets and sink set. |
| `FENCED` | Stop the superseded owner and resume from the current writer. |
| `BUSY` | Wait for the active batch on this writer or publication on this connection to finish. |
| `CORRUPT` | Recover the last verified database backup and replay the source. |

The callback runs outside the store transaction. Its exception passes through unchanged. Retry the same batch after an uncertain result. Pass `{ signal }` as the third argument to stop between deliveries. A receipt returned by an in-flight sink is persisted before cancellation is checked again.
