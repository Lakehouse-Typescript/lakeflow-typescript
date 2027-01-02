# Review and merge table changes

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/branch)

[Stage and inspect](#stage-and-inspect) · [Compare a review with main](#compare-a-review-with-main) · [Rebase a review](#rebase-a-review) · [Publish Iceberg tables together](#publish-iceberg-tables-together) · [Local tables and mixed formats](#local-tables-and-mixed-formats) · [Recover a review](#recover-a-review) · [Command line](#command-line) · [Development](#development)

[Working example](../examples/branch/orders.mjs)

## Stage and inspect

Give each branch a unique name and each source a distinct alias. `lake.list()`
returns saved branch IDs, revisions, statuses and publication progress.
`lake.open(name)` binds the handle to that review's ID immediately. The handle
follows edits to that review. Open a fresh handle after creating a review
or reusing a name. Operations on a missing or replaced review return
`NOT_FOUND`. Use the same local workspace and catalog for each call.

`append` and `overwrite` capture the rows when you call them. They read each
enumerable field once, including fields on class instances, and copy the visible
bytes of binary views. You can reuse the input buffers and records as soon as
the call returns its promise. Keep shared memory stable during the call.

| Method | Result |
| --- | --- |
| `branch.readBase(name)` | Original rows from the pinned snapshot or Delta version |
| `branch.scan(name, { base, signal })` | Async row stream from the reviewed or original table |
| `branch.read(name)` | Rows including all staged edits |
| `branch.append(name, rows)` | New rows in the private table |
| `branch.overwrite(name, rows)` | Exact replacement in the private table |
| `branch.diff()` | Original, staged and current heads plus publication and conflict information |
| `branch.changes(name, keys)` | Inserts, deletes and updates with before and after images |
| `branch.preview(name, keys)` | Proposed rows and conflicting keys across the original, staged and current table |
| `branch.rebase(newName, { revision, keys })` | A fresh private review with independent edits applied to current main |
| `branch.check(validate?)` | A review with a revision, atomicity flag and conflicts |
| `branch.merge(options?)` | Published tables and final status, or a recoverable error |
| `branch.drop()` | Removal of private references, Delta branch files and the journal entry |

Use `change.type` to narrow each `Difference` from `branch.changes`.
An `insert` carries `after`, a `delete` carries `before`, and an `update`
carries both rows.

`changes` compares unique, non-null scalar keys on both sides. Use exact
top-level column names. Lakebranch checks them against the pinned schema
even for an empty table. Floating-point keys preserve the sign of zero,
including within composite keys. A change from `-0` to `+0` appears as a
delete and an insert. Use `diff` for metadata-only reviews. For large tables,
iterate with `for await (const row of branch.scan(name))`. Finish the iterator
or break the loop to release the workspace lease before the next operation.

`changes`, `preview` and `rebase` index up to 262,144 input rows per comparison
in memory by default. Larger comparisons move the indexes to a temporary local
SQLite database that closes at the end of the operation. Adjust the threshold
for wide rows or a smaller heap when creating or reopening a workspace.

```ts
const lake = new Lakebranch('./reviews', { comparisonRows: 8192 });
```

Set `comparisonRows: 0` to use SQLite from the first row. The threshold counts
input rows across the scans. Shared snapshots reuse their rows. Budget separately
for reader and writer buffers, temporary storage and the arrays returned by
`read`, `changes` and `preview`. Use `rebase` to send a large combined result
directly to the table writers.

Pass an async validator to `check` or as `merge({ validate })`. Read the
reviewed snapshots through the supplied `read` callback and return `false` or throw to veto
publication. Lakebranch checks source heads again after validation. A later
branch edit changes the revision, so pass `revision: review.revision` to
bind the merge to your review.

## Compare a review with main

While a review is open, use `preview` to see how its changes fit the current
table. For example, a reviewer can correct an order while a writer adds new
orders to main. The preview keeps the correction and the new orders together.

```ts
const plan = await branch.preview('orders', ['tenant', 'id']);
for (const { key, base, staged, current } of plan.conflicts) {
  console.log(key, base, staged, current);
}
console.log(plan.revision, plan.current, plan.rows.length);
```

Choose a unique, non-null key in all three snapshots. Comparison uses whole
rows. Identical edits count once. When both sides change a row differently,
`conflicts` shows all three versions and `rows` keeps the current main value.
A missing row appears as `null`, so a deletion on main keeps that key absent.
For an overwrite, the preview applies the changes relative to the pinned base
and preserves new keys added on main.

The preview leaves the original review and main in place. Iceberg rows use
the schema at review creation, including earlier column renames and additions.
The journal pins the schema definition and default name mapping as well as
the schema ID. A restore that reuses the ID with different fields returns
`CONFLICT`. For an earlier journal that saved only the ID, export your rows
with `read` or `scan`, then stage and validate them in a fresh review.

## Rebase a review

When main advances during review, use `rebase` to stage the combined rows
under a new name. Pass the original revision and a unique key for each edited
table. Lakebranch also pins the current versions of the read-only inputs.

```ts
const original = await branch.check();
const fresh = await branch.rebase('orders-round-two', {
  revision: original.revision,
  keys: { orders: ['tenant', 'id'] },
});
const review = await fresh.check(async ({ read }) => {
  const orders = await read('orders');
  return orders.every(order => order.id != null);
});
console.log(review.revision, review.changes);
```

Inspect the new review and use its revision with `fresh.merge` after approval.
The original review stays available for comparison. Drop each review separately
when you finish. Use `allowPartial: true` to approve multiple independent writes.

Lakebranch compares one edited table at a time. For Delta and local Iceberg
tables, `changes` and `rebase` check the original keys once and compare just
the appended rows when the original files and their deletes still match.
Matching changes count once. New rows use an append, and corrections or
deletions use a replacement
that includes concurrent inserts. Each new review has its own private files
and references. A conflicting key or moving source raises `CONFLICT` and
triggers cleanup of the fresh review. Use `preview` on the original to inspect
the conflicting keys. To accept the main version of a key, update that row in
the original review to match main and retry with the latest revision. For a
custom resolution, create a fresh branch and verify its base matches
`plan.current` before staging the agreed rows. After an interrupted rebase,
use `drop()` on the partially staged review and retry from the original.

## Publish Iceberg tables together

Connect a single catalog for each workspace. Reconnect to the same
warehouse when reopening. The client holds credentials in memory. Opt in
to local file access only for a trusted catalog serving local paths.

```ts
import { RestCatalog } from 'iceberg-typescript/rest';
import { Lakebranch } from 'lakeflow/branch';

const catalog = await RestCatalog.connect('http://127.0.0.1:8181', {
  token: process.env.ICEBERG_BEARER_TOKEN!,
  allowLocalFileIO: true,
});
const lake = new Lakebranch('./catalog-reviews', { catalog });
const branch = await lake.create('release', {
  orders: { format: 'iceberg', identifier: { namespace: ['retail'], name: 'orders' } },
  stores: { format: 'iceberg', identifier: { namespace: ['retail'], name: 'stores' } },
});
await branch.append('stores', [{ city: 'Oslo' }]);
await branch.append('orders', [{ id: 2n, store: 'Oslo' }]);
const review = await branch.check();
if (review.ok) {
  await branch.merge({ revision: review.revision });
  await branch.drop();
}
```

Iceberg branches use unique native snapshot references. An empty Iceberg
table starts with a staged empty snapshot. Main retains its previous state
throughout review. A fast-forward requires the retained ancestry, the
expected main head and the exact staged head. Lakebranch applies retention to each private reference at creation. It
keeps the full reachable ancestry during review, including intermediate
branch edits. Use `drop()` after publication to release this history to
normal snapshot expiration.

Before cleanup, Lakebranch checks every private reference and Delta marker.
If another writer advanced a reference, preserve its work under a new
branch name. Restore the reviewed head under the original name to continue
the review, or retry `drop()` after moving the external branch. Cleanup also
recognizes the review’s own pending write after a lost response.

The [Iceberg REST transaction protocol](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)
supports a single atomic commit for multiple Iceberg tables in one catalog.
Lakebranch includes checked, read-only catalog inputs in the transaction.
A catalog configured with `metadataLocationGuard` also checks the metadata
location during pinning and publication. This protects concurrent name mapping
edits that keep the same schema ID. With standard REST requirements, coordinate
mapping updates with the publication window. After a lost response, `check()`
reports confirmed publications alongside any later mapping conflicts.
For a single catalog table it uses the table commit endpoint. Use a catalog
with transaction support for multi-table publication, such as
[Iceberg Catalog](https://github.com/Lakehouse-Typescript/iceberg-catalog).

## Local tables and mixed formats

Lakebranch pins the Delta version, table ID, schema, protocol, configuration
and active files, including partition values and deletion vectors. A checkpoint
of the same snapshot keeps the review valid. If a restore changes the snapshot
at that version, restore the original log and files or create a fresh review.
Before upgrading a workspace with earlier Delta reviews, finish those reviews
or export the proposed edits with the version that created them. The new
version requires a snapshot fingerprint for reading and publishing. Use
`drop()` to release the old marker and start a fresh review from the verified
source.

Lakebranch reads immutable data files from the source and stores private
Parquet files and log entries in the
workspace. Each active Delta review owns a small `_lakebranch/<ref>.json`
marker in its table directory. [LakeFlow maintenance](pilot.md)
defers Delta vacuum while any review marker remains. Use `drop()` to release
the marker, including after a merge. Lakebranch checks the exact marker before
reading, staging and publishing. If a marker changes or goes missing, pause
vacuum, verify the pinned log and data files, and restore the original marker
from backup before retrying. The review still lists confirmed publications.
To start fresh, use `drop()` or `drop({ abandon: true })` for an interrupted
merge. Cleanup preserves changed markers for manual review and accepts markers
already removed. For external maintenance tools, retain
source files and Delta log history throughout review. Merge publishes
the new rows for append-only edits or the full reviewed data for replacements
through the native Delta writer in one commit. Delta versions with file
selection read just the appended files. Earlier versions scan the snapshot
and filter by file before batching. For large replacements, use a Delta
version with `overwriteBatches` to stream the review. Earlier versions hold the
replacement rows in memory. Iceberg local publication
uses a metadata transaction for a single guarded fast-forward.

If a Delta table starts empty, `overwrite(name, [])` after a private append
returns it to its original state. The review gets a new revision and reports
`change: 'none'`. Merge still checks the pinned version and publishes only
the other edits. Reopen an earlier review and call `merge()` to resume it.

`review.atomic` describes visibility of the writes. Multiple independently
committed targets require `allowPartial: true`. The catalog group publishes
first, followed by local tables in registration order. Each successful unit
is visible immediately. Source checks span the whole review before merge
and run again before each local write. Concurrent readers and writers see
per-table isolation across independent targets. Use a single Iceberg REST
catalog for cross-table transactional checks and publication.

## Recover a review

Use a trusted, private local workspace on a filesystem with SQLite locking.
Keep its files together during backup. A concurrent operation receives
`BUSY` and can retry when the current operation finishes. The lease releases
at process exit.

```ts
const branch = lake.open('oslo');
const review = await branch.check();
console.log(review.status, review.published, review.changes);
if (review.ok && review.status === 'merging') {
  await branch.merge({ revision: review.revision, allowPartial: true });
}
```

After interruption, Lakebranch checks Iceberg main history and exact Delta
commit receipts. If another writer appends or rolls back after publication,
`check()` lists confirmed writes in `published` and reports the later change as
a conflict. This preserves the operator's rollback, including a return to the
original Iceberg snapshot. The journal records the time of the last main
history entry so a return to that snapshot stays detectable after history
expiration. Catalog retries require a consistent outcome across all edited
tables. An interruption before publication can resume against unchanged inputs.

Lakebranch replays the intended Delta commit on
the pinned history and compares the resulting snapshot with the one a
reader opens. If a restored checkpoint points to different files, restore
the matching checkpoint or log before retrying. A conflict keeps published
units in place. Review those tables, then use `drop({ abandon: true })` to
discard the remaining work and stage a new review against the latest sources.
A repeated merge of a completed review returns the previous result. Use
`drop()` to finish an interrupted creation or cleanup. Standard Iceberg snapshot
expiration reclaims retired data on the table's retention schedule.
SQLite reuses workspace pages as later branches stage files.

## Command line

Use `lakeflow branch` or `node dist/cli.js branch` in a built checkout. Every command accepts
`--workspace DIR` (default `.lakebranch`). Table paths resolve against the
working directory at creation.

```sh
printf '%s\n' '{"orders":{"format":"delta","path":"./orders"}}' > tables.json
printf '%s\n' '[{"id":{"$bigint":"2"},"store":"Oslo"}]' > rows.json
lakeflow branch create oslo tables.json
lakeflow branch append oslo orders rows.json
lakeflow branch read oslo orders --base
lakeflow branch diff oslo orders --keys id
lakeflow branch preview oslo orders --keys id
lakeflow branch check oslo
lakeflow branch merge oslo
lakeflow branch drop oslo
```

To carry an open review forward when another writer adds orders, save the
keys by table and use the revision printed by `check`. The command prints
the new review for approval.

```sh
printf '%s\n' '{"orders":["id"]}' > keys.json
lakeflow branch rebase oslo oslo-next keys.json --revision "$REVISION"
lakeflow branch check oslo-next
```

Use `--revision ID` for a reviewed merge, `--allow-partial` for independent
targets, and `drop NAME --abandon` for interrupted publication cleanup.
`preview` prints the proposed rows and exits with code 2 for row conflicts.
`check` reports table conflicts with code 2. Commands use code 1 for errors.
For REST tables, pass `--catalog URL` and set `ICEBERG_BEARER_TOKEN`.
`--allow-local-files` enables local file access for trusted catalogs.
The CLI reads and writes these JSON forms so a preview can supply rows for a
new review. The TypeScript API accepts the corresponding native values.

| Value | JSON example |
| --- | --- |
| 64-bit integer | `{"$bigint":"9007199254740993"}` |
| Binary key in base64 | `{"$bytes":"AP8="}` |
| Date | `{"$date":"2026-12-28T00:00:00.000Z"}` |
| Map of key-value pairs | `{"$map":[["west",12],["east",8]]}` |
| Special floating-point value | `{"$number":"NaN"}` |
| Delta Variant timestamp | `{"$variant":{"type":"timestamp","value":{"$bigint":"123456789"}}}` |
| Delta Variant JSON null | `{"$variant":null}` |
| Literal record with a single reserved name | `{"$record":["$map","west"]}` |

Delta Variant values retain their scalar types in nested records and arrays
through staging, comparisons and rebase. Use `null` for SQL null and
`VARIANT_NULL` for a Variant containing JSON null. Import `VARIANT_NULL` and
`variantScalarValue` from the same installation of `delta-typescript` as Lakebranch.

## Development

From the repository root, run `npm ci`, `npm test`, `node examples/branch/orders.mjs` and
`npm run format:check`. Tests use temporary directories, local Parquet files
and a SQLite REST server listening on a loopback port.
