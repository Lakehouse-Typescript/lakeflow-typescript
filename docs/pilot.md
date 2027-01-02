# Plan and apply table maintenance

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/pilot)

[Choose a policy](#choose-a-policy) · [Connect an Iceberg REST catalog](#connect-an-iceberg-rest-catalog) · [Apply one action](#apply-one-action) · [Learn from Optima](#learn-from-optima) · [Review cleanup](#review-cleanup) · [Development](#development) · [Preview the snapshots you inspected](#preview-the-snapshots-you-inspected)

## Choose a policy

Use `planMaintenance({ format, path }, options)` for a local Iceberg table directory or a Delta directory containing `_delta_log`. The returned plan includes the resolved path, table identity, revision, active file count and byte size. Iceberg snapshot IDs and Delta versions are strings so JSON preserves their precision.

| Library option | CLI option | Default | Purpose |
| --- | --- | ---: | --- |
| `minFiles` | `--min-files` | 5 | Minimum files for ordinary small-file compaction |
| `targetFileSizeBytes` | `--target-file-size` | 128 MiB | Iceberg output file target |
| `maxRowsPerFile` | `--max-rows-per-file` | 100,000 | Delta optimizer row budget per file |
| `maxRewriteBytes` | `--max-rewrite-bytes` | 1 GiB | Compressed input budget for rewrites |
| `clusterBy` | `--cluster-by id,city` | Table layout | Up to four top-level columns |
| `analyze` | `--analyze` | Off | Include a fresh Delta statistics scan |
| `cleanup` | `--cleanup` | Off | Preview retention candidates |
| `retentionHours` | `--retention-hours` | 168 | Requested minimum age in hours |
| `retainLast` | `--retain-last` | 2 | Recent snapshots to keep per Iceberg branch |

Iceberg selects groups using its compaction planner. Oversized files and groups above the target size can also qualify. Explicit clustering groups all current data files by partition for a Z-order rewrite. Each group is sorted in memory. Budget for decoded rows as well as the compressed input. A snapshot summary records the selected key so the same snapshot can be recognized on the next plan.

Delta considers files within the same partition and checks row limits. The native optimizer determines final eligibility from file metadata, so Delta input counts are upper bounds. The rewrite budget uses the entire active table. A native optimizer pass can return `changed: false` when it finds the current layout sufficient.

## Connect an Iceberg REST catalog

Pass an authenticated `RestCatalog` with each call. Plans contain the identifier, table UUID, metadata location and maintenance recommendations. The client keeps its endpoint and credentials separate from the saved plan. Choose a catalog and warehouse that support client-side file planning and writable storage.

```ts
import { RestCatalog } from 'iceberg-typescript/rest';
import { planMaintenance, applyMaintenance } from 'lakeflow/pilot';

const catalog = await RestCatalog.connect(process.env.ICEBERG_CATALOG_URL!, {
  token: process.env.ICEBERG_BEARER_TOKEN!,
});
const target = {
  format: 'iceberg' as const,
  identifier: { namespace: ['retail'], name: 'orders' },
};
const plan = await planMaintenance(target, { catalog, minFiles: 3 });
console.log(plan.actions);

// After reviewing the compact action
const result = await applyMaintenance(plan, { catalog, action: 'compact' });
console.log(result.after);
```

The [catalog example](../examples/pilot/catalog.mjs) prints a preview. For the CLI, set `ICEBERG_BEARER_TOKEN` in the environment and pass your endpoint for both operations.

```sh
node dist/cli.js pilot plan iceberg retail.orders --catalog "$ICEBERG_CATALOG_URL" --min-files 3 > plan.json
node dist/cli.js pilot apply plan.json --catalog "$ICEBERG_CATALOG_URL" --action compact
```

For a trusted catalog backed by a filesystem on the same machine, add `--allow-local-files` to both commands or set `allowLocalFileIO: true` on the client. Use the library for namespace components containing literal periods.

REST compaction and clustering verify the transaction’s UUID and metadata location before staging a rewrite. The native transaction checks the snapshot and layout at publication. Statistics target the reviewed snapshot ID, so a simultaneous append can leave the statistics attached to the earlier snapshot. Replan to collect statistics for the latest snapshot.

For snapshot expiration, choose a catalog with an atomic metadata location guard. With `iceberg-catalog`, pass `--metadata-guard` on both commands or add this option to the client configuration.

```ts
metadataLocationGuard: (expected: string) => ({
  type: 'assert-metadata-location',
  'metadata-location': expected,
})
```

The guard binds the exact list of reviewed snapshot IDs to the original metadata revision. A concurrent tag, append or metadata edit causes a conflict. For catalogs with standard snapshot assertions alone, LakeFlow offers compaction, clustering and statistics.

## Apply one action

Keep each plan in a trusted location outside the table. Review its target and action before passing it to `applyMaintenance(plan, { action })`. The plan format supports a JSON round trip. LakeFlow reconstructs the preview at the original planning time and compares it to the saved plan, including Iceberg metadata changes and Delta cleanup candidates. A mismatch or a plan older than 24 hours raises `StalePlanError`. Create a new plan after a change or conflict.

For Delta, `version` is the log version. Treat `revision` as an opaque fingerprint of the version, table metadata, protocol, clustering keys and active file identities, including deletion vectors. LakeFlow reopens the table and checks this fingerprint before executing the action. A restored table can share the original version and file counts while holding different files. Create a fresh preview for older Delta plans that stored only the version in `revision`.

The result includes `before`, `after` and `changed`. Check the returned revision and file counts. After a rewrite, planning again attaches the next statistics action to the newly published snapshot.

| Action | Scope | Result |
| --- | --- | --- |
| `compact` | Both | Rewrites eligible file groups through the format library |
| `cluster` | Both | Reorders files using Iceberg Z-order or the configured Delta key |
| `configure-clustering` | Delta | Activates a clustering key and backfills required file statistics |
| `stats` | Iceberg | Publishes a partition statistics file for this snapshot |
| `stats` | Delta | Returns exact `statistics.rows` and `statistics.nullCounts` as decimal strings while preserving the table version |
| `expire` | Iceberg | Removes the reviewed snapshot IDs from metadata |
| `vacuum` | Delta | Returns the paths of deleted files |

### Delta clustering

Use an unpartitioned Delta table. Plan with `clusterBy: ['id']` to see whether the table needs `configure-clustering`. When `upgradesProtocol` is true, confirm compatibility with every writer and pass `allowProtocolChange: true` or `--allow-protocol-change`. The native operation may publish several statistics backfill commits and retry conflicts. Arrange a quiet maintenance window and replan from the latest commit if interrupted.

Once the key is configured, create a fresh plan and apply `cluster` for eligible data files. Native optimization preserves logical rows and refreshes the rewritten files’ statistics. Choose `analyze: true` for an independent, read-only scan of live rows.

After a key change, LakeFlow checks the current sort order within each eligible file. When metadata alone leaves the decision open, planning reads the clustering columns and counts rows for files with missing statistics. A single file can qualify for sorting up to and including `maxRowsPerFile`. The limit counts physical rows, including those covered by deletion vectors. The `minFiles` threshold applies to combining small files.

## Learn from Optima

Run the [Optima example](../examples/pilot/optima.mjs) with a built sibling checkout. From this repository root, run the following command.

```sh
node examples/pilot/optima.mjs ../../../optima-typescript/dist/index.js
```

The example issues four lookups against five overlapping files. For your own session, use the Optima registration that refers to the same table directory as the target.

```ts
import { fromOptima, planMaintenance } from 'lakeflow/pilot';

await db.waitForMaintenance();
const workload = fromOptima(db, 'orders');
const plan = await planMaintenance({ format: 'iceberg', path: './orders' }, { workload });
console.log(plan.notes, plan.actions);
```

The adapter reads public `tables()` and `history()` results. It keeps scans for the registered name and current source version, then ranks learned columns by use count. A workload suggestion needs three scans that collectively select at least half of the input bytes. Explicit keys take precedence. Refresh the session after a commit so the profile version matches the target.

## Review cleanup

Cleanup has two steps. Request candidates using `cleanup: true` or `--cleanup`, then explicitly allow the selected action with `allowCleanup: true` or `--allow-cleanup`. Choose a retention period that covers readers, streams, recovery and active writers. LakeFlow enforces a minimum of seven days.

- Iceberg uses the [snapshot retention policy](https://iceberg.apache.org/spec/#snapshot-retention-policy). Longer configured retention takes precedence. The preview identifies snapshots by ID and defers expiration when named references would expire or branch policies would shorten the requested history. A metadata transaction keeps physical files available for a separate cleanup window.
- Delta uses native vacuum planning and enforces the table’s deleted-file retention. Set `retentionHours` at least as high as the table setting. LakeFlow limits vacuum to Parquet data, change data files and deletion vectors. Keep workspace files outside the table and review every candidate path. Vacuum permanently deletes eligible files, which can affect historical reads. It checks the approved inventory against the latest log and file information. A fresh preview shows remaining work after an interruption.

### Coordinate with Lakebranch

LakeFlow recognizes native Iceberg review references and Delta marker files under `_lakebranch/`. A preview highlights layout changes that could advance main and cause a merge conflict. Finish the review before rewriting files when you want to keep the original base.

Iceberg honors each review reference’s retention settings. LakeFlow defers Delta vacuum while a review marker exists, and checks again before each file removal. Drop the review through Lakebranch and plan again to release its history. Keep external cleanup tools on the same retention schedule.

## Development

From the `lakeflow-typescript` checkout, use Node.js 22.18 or newer.

```sh
npm ci
npm test
node examples/pilot/orders.mjs
npm run format:check
npm pack --dry-run
```

Use `lakeflow pilot --help` for maintenance options.

## Preview the snapshots you inspected

Pass the structured content from Lakehouse MCP table reads or partition pages to `planSnapshotMaintenance`. Each selection carries an Iceberg `identifier` and its exact `snapshotId` as a decimal string. Use `null` for a table awaiting its first snapshot.

```ts
import { planSnapshotMaintenance } from 'lakeflow/pilot';

const pages = [
  { identifier: { namespace: ['retail'], name: 'orders' }, snapshotId: '9007199254740993' },
];
const previews = await planSnapshotMaintenance(pages, { catalog, minFiles: 3, concurrency: 2 });
for (const plan of previews) console.log(plan.before.version, plan.actions);
```

Repeated pages for the same table and snapshot share one preview. Results follow the first occurrence of each table. The default concurrency is four. Each inspection checks the current snapshot before planning files. A changed snapshot or conflicting pages raise `StalePlanError`. Refresh those selections and retry the batch. For writes, use the usual `applyMaintenance` flow to review and recheck each plan separately.
