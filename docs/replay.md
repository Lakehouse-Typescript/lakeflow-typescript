# Reproducible stream checks

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/replay)

[Plan events](#plan-events) · [Assign partition offsets](#assign-partition-offsets) · [Replay a partial delivery](#replay-a-partial-delivery) · [Connect a destination](#connect-a-destination) · [Interpret a result](#interpret-a-result) · [CLI workflow](#cli-workflow)

## Plan events

`createPlan(records, options)` takes a copy of the ordered source. Each row retains its original zero-based index. The generator independently shuffles windows, applies a write, optionally restarts the adapter, retries a lost acknowledgement and optionally sends a duplicate. Repeated deliveries keep the same index. Preserve a source key such as a log position in each record when you need identity across plans.

| Option | Default | Meaning |
| --- | ---: | --- |
| `seed` | 1 | Unsigned 32-bit integer controlling the entire schedule |
| `shuffleWindow` | 1 | Number of adjacent source rows to shuffle together |
| `lostAckRate` | 0.1 | Chance that the first completed write receives a retry |
| `restartRate` | 0.1 | Chance of calling restart after the first write and before a retry |
| `duplicateRate` | 0.2 | Chance of an extra delivery after acknowledgement |

Probabilities range from zero to one. Set a rate to one to exercise that condition for every record. The v1 plan stores the scheduling parameters and a tagged representation of the source. It supports plain records, arrays, strings, booleans, null, finite numbers with safe integer values, bigint, valid dates and unsigned byte arrays. Use bigint for exact wide counters. Byte arrays return as Uint8Array. Treat the plan as immutable. Each call to `apply` receives a separate copy.

## Assign partition offsets

`replayOffsets(plan, options)` assigns one simulated log position per source index in scheduled first-delivery order. Each partition advances independently. An initial write, its retry and its duplicate all use `ranges[step.index]`. Two separate source entries with identical content each receive their own position.

```ts
import { replayOffsets } from 'lakeflow/replay'

const ranges = replayOffsets(plan, {
  partition: row => row.tenant === 'west' ? 1 : 0,
  start: new Map([[0, 9007199254740993n], [1, 21n]]),
})
```

Each frozen range has a numeric `partition`, an inclusive bigint `from` and an exclusive bigint `to`. The defaults are partition zero and offset zero. Pass the original bootstrap offsets and the same deterministic partition function when reopening a saved plan. Compare each range's `to` with the checkpoint's next offset for that partition to skip the committed prefix. The [checkpoint example](../examples/replay/checkpoints.mjs) resumes a partial batch after 23 commits, beyond the default window of 16 receipts.

## Replay a partial delivery

Use `runCheckpointReplay` with `lakeflow/checkpoints` to test the interval between a
durable destination write and the writer recording its receipt. For each
scheduled lost reply, `loseAckAt` names the destination. Receipts for earlier
destinations stay in the checkpoint. On retry, the writer supplies the same
token to the selected destination and continues through the remaining sinks.

```ts
import { runCheckpointReplay, checkHistory } from 'lakeflow/replay'
import { openWriter, publishSqlite } from 'lakeflow/checkpoints'

const report = await runCheckpointReplay(plan, {
  version: 'readings/v1',
  loseAckAt: 'latest',
  open: source => openWriter(store, { pipeline: 'cold', source, sinks: ['archive', 'latest'] }),
  publish(row, delivery) {
    return publishSqlite(db, delivery, tx => {
      const write = delivery.sink === 'archive' ? insert : upsert
      return write(tx, row)
    })
  },
  read: () => selectLatest(db),
}, { key: row => row.id, revision: row => row.revision })

console.log(report.ok, report.publications)
console.log(checkHistory(plan, report.history, report.skippedSteps).ok)
```

Pass the generated `source` to `openWriter` on every call. It binds the input,
schedule options, partition assignments, chosen sink and transformation version.
Use a fresh pipeline for a changed mapping. Set `start` and `partition` as in
`replayOffsets` and give the writer the same bootstrap offsets.

The runner calls `open(source, restart)` at startup and for each scheduled
restart. Reopen storage there when testing a process boundary and claim a new
writer epoch for the same pipeline. Each `publish` call receives an isolated
event copy, the original delivery and the write step. Return a durable receipt
string or the destination's publication result. Real publisher failures
propagate as `ReplayError`.

On startup, committed offsets select a prefix across all partitions.
`skippedSteps` counts omitted steps, `publications` counts destination calls,
and the history covers the remaining schedule. The final comparison always
uses every source event. The [SQLite example](../examples/replay/checkpoints.mjs)
resumes after 23 commits with just the last completed receipt retained.
The [PostgreSQL example](../examples/checkpoints/postgres.mjs)
combines a file archive with a balance table.

## Connect a destination

Provide an adapter with three operations.

- `apply(row, step)` waits for the durability boundary being tested. Write steps carry `index`, `attempt`, `kind` and `loseAck`. Use the event identity for idempotency. The attempt counts successive calls.
- `restart(step)` closes or reopens the service and rebuilds live state from its persistent source. This method is required when the schedule contains a restart.
- `read()` returns a sync or async iterable over the final snapshot. The runner captures each result before advancing the iterator.

Pass `{ onHistory, signal }` as the fourth argument to `runReplay` to observe operations and support cancellation. The runner awaits the history callback before sending each operation and after its outcome. `checkHistory(plan, history)` checks each invocation and completion against the schedule. A callback error from the destination produces a `ReplayError` with its original cause and observed history. The runner simulates a lost acknowledgement after an acknowledged durable write. Use [the checkpoint example](../examples/replay/checkpoints.mjs) for abrupt interruption between persistence and the reply.

## Interpret a result

The independent checker uses the highest revision for each source key. A revision is a safe integer or bigint. The optional `deleted` function marks tombstones. A `project` callback selects the payload for equality checks, letting a sink add ingestion metadata. Exact structural comparison treats field order as immaterial and keeps key types distinct, including decimal text and bigint. Normalize both sides in your projections when a driver represents the same field differently. For cursors that reuse a row or a byte buffer, pass the iterable directly to `checkLatest`. It captures streamed source rows and sampled differences before the cursor advances. Use portable replay values for these streams. Replay captures only the visible bytes of each Uint8Array, including slices of Arrow IPC and shared driver pages. Keep the current row stable until the next read.

| Issue | Meaning |
| --- | --- |
| `conflicting-revision` | A source key and revision have incompatible payloads or deletion markers. |
| `duplicate` | The snapshot contains another row for a key already seen. |
| `missing` | A live source key is absent. |
| `unexpected` | A snapshot key is absent from the expected live set. |
| `stale` or `ahead` | The snapshot revision falls below or above the source maximum. |
| `changed` | Revisions agree and the payloads differ. |

`maxIssues` bounds detailed samples, default 50. The count and verdict cover all rows. The report includes the final rows, a chronological history and totals for writes, retries, restarts, lost acknowledgements and duplicates. Runs use a single ordered client and an in-memory history. This package draws on [Jepsen's operation histories](https://github.com/jepsen-io/jepsen) and checks convergence and schedule fidelity. Linearizability of concurrent clients is a separate property.

## CLI workflow

Run existing v1 plans with `lakeflow replay run`. The saved format and seeded schedule are stable across the package rename.

`lakeflow replay check source.ndjson snapshot.json --key tenant,id --revision version --deleted deleted --limit 10` checks an existing snapshot. Input files contain JSON arrays or one object per line in .ndjson or .jsonl. Plain integer tokens outside the safe JavaScript range become bigint. Diagnostic JSON presents bigint values as decimal strings.

For `run`, supply a trusted local module exporting a default factory. The factory can be async. The CLI calls the adapter's optional `close()` on completion. A new history file receives one JSON entry per line. Use status 0 for a clean comparison, 1 for divergent data and 2 for input or execution errors.

For a durable demonstration, install the LakeFlow archive and run `node node_modules/lakeflow/examples/replay/checkpoints.mjs` on Linux. A child process stops immediately after persisting the second destination. The parent checks the pending cursor, resumes the schedule and verifies 48 archive rows, 16 latest readings, all 96 sink tokens and the exact next offset above 2⁵³.
