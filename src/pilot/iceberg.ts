import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { LocalTable, type IcebergTable } from 'iceberg-typescript/table';
import { planSnapshotExpiration, type CompactionPlanOptions } from 'iceberg-typescript/maintenance';
import {
  byteCount,
  suggestedKeys,
  type Inspection,
  type MaintenanceAction,
  type Policy,
  type TableState,
  type TableTarget,
  StalePlanError,
} from './model.js';

const clusterSummary = 'lakepilot.cluster-by';

async function state(table: IcebergTable): Promise<TableState> {
  const files = await table.planFiles();
  return {
    id: table.uuid() ?? table.metadata.location,
    version: String(table.currentSnapshot()?.['snapshot-id'] ?? 'empty'),
    revision: table.metadataLocation,
    files: files.length,
    bytes: byteCount(files.reduce((n, t) => n + t.file.fileSize, 0n)),
  };
}

function retention(
  table: IcebergTable,
  options: Policy,
  now: number,
  notes: string[],
): MaintenanceAction | undefined {
  const metadata = table.metadata;
  const configuredAge = BigInt(metadata.properties?.['history.expire.max-snapshot-age-ms'] ?? '0');
  const age = BigInt(options.retentionHours * 3_600_000);
  const cutoff = BigInt(now) - (configuredAge > age ? configuredAge : age);
  if (cutoff < 0n) {
    return;
  }
  const olderThan = Number(cutoff);
  const retainLast = Math.max(
    options.retainLast,
    Number(metadata.properties?.['history.expire.min-snapshots-to-keep'] ?? '1'),
  );
  const { snapshotIds, refNames } = planSnapshotExpiration(metadata, { now, olderThan, retainLast });
  if (refNames.length) {
    notes.push('Review expiring named references in Iceberg before scheduling snapshot expiration.');
    return;
  }
  // A branch can have its own age or count. Keep the stricter user floor as well.
  const ids = new Set(snapshotIds);
  const snapshots = new Map(metadata.snapshots?.map((s) => [s['snapshot-id'], s]));
  const heads = [
    table.currentSnapshot()?.['snapshot-id'],
    ...Object.values(metadata.refs ?? {}).map((r) => r['snapshot-id']),
  ];
  for (let id of heads) {
    for (let depth = 0; id !== undefined && depth < retainLast; depth++) {
      if (ids.has(id)) {
        notes.push(
          'A branch policy would shorten the requested snapshot history. Review retention in Iceberg.',
        );
        return;
      }
      id = snapshots.get(id)?.['parent-snapshot-id'];
    }
  }
  if (snapshotIds.some((id) => BigInt(snapshots.get(id)!['timestamp-ms']) >= cutoff)) {
    notes.push('A branch policy would expire recent snapshots. Review retention in Iceberg.');
    return;
  }
  if (snapshotIds.length) {
    return {
      kind: 'expire',
      olderThan,
      retainLast,
      snapshotIds: snapshotIds.map(String).sort(),
      reason: `Expire ${snapshotIds.length} historical snapshots in metadata. Keep physical files for separate cleanup.`,
    };
  }
}

interface Remote {
  catalog: RestCatalog;
  identifier: TableIdentifier;
}

async function publishRemote(
  { catalog, identifier }: Remote,
  table: IcebergTable,
  action: MaintenanceAction,
  rewrite: CompactionPlanOptions,
  keys: string[],
) {
  const id = table.currentSnapshot()?.['snapshot-id'];
  const revision = table.metadataLocation;
  const uuid = table.uuid();
  if (!uuid) {
    throw new Error('REST maintenance requires a table UUID');
  }
  switch (action.kind) {
    case 'compact':
    case 'cluster':
      await catalog.transaction(
        identifier,
        async (tx) => {
          if (tx.table.metadataLocation !== revision || tx.table.uuid() !== uuid) {
            throw new StalePlanError();
          }
          await tx.compact({
            selection: rewrite.selection!,
            targetFileSizeBytes: rewrite.targetFileSizeBytes!,
            expectedSnapshotId: id!,
            retries: 0,
            ...(rewrite.clustering && {
              clustering: rewrite.clustering,
              snapshotSummary: { [clusterSummary]: JSON.stringify(keys) },
            }),
          });
        },
        { retries: 0 },
      );
      break;
    case 'stats':
      // Explicit snapshot selection keeps the output attached to the reviewed data even if main advances.
      await catalog.writePartitionStatistics(identifier, { snapshotId: id!, retries: 0 });
      break;
    case 'expire': {
      // The general expiration helper replans on conflicts. Commit exactly the reviewed IDs, guarded by the metadata pointer.
      if (!catalog.supportsMetadataLocationGuard) {
        throw new Error('Connect a catalog with a metadata location guard for expiration.');
      }
      const base = await catalog.loadTableMetadata(identifier, { snapshots: 'all', expectedUuid: uuid });
      if (base.metadataLocation !== revision) {
        throw new StalePlanError();
      }
      await catalog.commitTable(
        {
          identifier,
          expectedMetadataLocation: revision,
          requirements: [
            { type: 'assert-table-uuid', uuid },
            { type: 'assert-ref-snapshot-id', ref: 'main', 'snapshot-id': id ?? null },
          ],
          updates: [{ action: 'remove-snapshots', 'snapshot-ids': action.snapshotIds.map((s) => BigInt(s)) }],
        },
        { authConfig: base.config },
      );
      break;
    }
    default:
      throw new Error('Expected an Iceberg action');
  }
  const result = await catalog.openTable(identifier);
  if (result.uuid() !== uuid) {
    throw new StalePlanError('Table identity changed after publication. Check catalog history.');
  }
  return result;
}

export async function inspectIceberg(
  target: TableTarget,
  options: Policy,
  now: number,
  catalog?: RestCatalog,
  expectedSnapshotId?: string | null,
): Promise<Inspection> {
  const remote = 'identifier' in target ? { catalog: catalog!, identifier: target.identifier } : undefined;
  const table =
    'path' in target ? await LocalTable.open(target.path) : await catalog!.openTable(target.identifier);
  if (remote && !table.uuid()) {
    throw new Error('REST maintenance requires a table UUID');
  }
  const snapshot = table.currentSnapshot();
  if (
    expectedSnapshotId !== undefined &&
    (snapshot?.['snapshot-id']?.toString() ?? null) !== expectedSnapshotId
  ) {
    throw new StalePlanError('The selected Iceberg snapshot has changed. Refresh the table selection.');
  }
  const before = await state(table);
  const actions: MaintenanceAction[] = [];
  const notes: string[] = [];
  const reviewing = Object.keys(table.metadata.refs ?? {}).some((name) =>
    /^lakebranch_[0-9a-f]{32}$/.test(name),
  );
  if (reviewing) {
    notes.push(
      'Lakebranch is reviewing this table. Rewriting files can advance main and cause a merge conflict.',
    );
  }
  const id = snapshot?.['snapshot-id'];
  const keys = suggestedKeys('iceberg', before, options, notes);
  const cluster =
    keys.length > 0 &&
    snapshot?.summary?.[clusterSummary] !== JSON.stringify(keys) &&
    (options.clusterBy.length > 0 || before.files >= options.minFiles);
  const rewrite = {
    targetFileSizeBytes: options.targetFileSizeBytes,
    selection: {
      minInputFiles: options.minFiles,
      rewriteAll: cluster,
      maxFileGroupSizeBytes: 128 * 1024 ** 2,
    },
    ...(cluster && { clustering: { strategy: 'z-order', columns: keys.map((k) => [k]) } }),
  } satisfies CompactionPlanOptions;
  if (before.files > 0 && id !== undefined) {
    const plan = await table.planCompaction(rewrite);
    const { inputFiles } = plan;
    const inputBytes = byteCount(plan.inputBytes);
    if (inputBytes > options.maxRewriteBytes) {
      notes.push(`The planned rewrite needs ${inputBytes} bytes, above maxRewriteBytes.`);
    } else if (inputFiles) {
      actions.push(
        cluster
          ? {
              kind: 'cluster',
              inputFiles,
              inputBytes,
              columns: keys,
              strategy: 'z-order',
              reason: `Group nearby ${keys.join(', ')} values within ${plan.groups.length} rewrite groups.`,
            }
          : {
              kind: 'compact',
              inputFiles,
              inputBytes,
              reason: `Rewrite ${inputFiles} files in ${plan.groups.length} Iceberg group${plan.groups.length === 1 ? '' : 's'} for the target size.`,
            },
      );
    }
    if (!table.metadata['partition-statistics']?.some((s) => s['snapshot-id'] === id)) {
      actions.push({
        kind: 'stats',
        operation: 'write-partition-statistics',
        reason: 'Publish partition statistics for the current snapshot.',
      });
    }
  }
  if (options.cleanup) {
    if (remote && !remote.catalog.supportsMetadataLocationGuard) {
      notes.push('Enable the REST metadata location guard to preview and apply snapshot expiration.');
    } else {
      if (remote) {
        const all = await remote.catalog.loadTableMetadata(remote.identifier, { snapshots: 'all' });
        if (
          all.metadataLocation !== table.metadataLocation ||
          all.metadata.snapshots?.length !== table.metadata.snapshots?.length
        ) {
          throw new StalePlanError(
            'REST expiration requires a complete retained snapshot history for the same revision.',
          );
        }
      }
      const expiration = retention(table, options, now, notes);
      if (expiration) {
        actions.push(expiration);
      }
    }
  }
  return {
    before,
    actions,
    notes,
    async execute(action) {
      if (remote) {
        return { after: await state(await publishRemote(remote, table, action, rewrite, keys)) };
      }
      if (!(table instanceof LocalTable)) {
        throw new Error('Expected a local Iceberg table');
      }
      let result: LocalTable;
      switch (action.kind) {
        case 'cluster':
        case 'compact':
          result = await table.compact({
            ...rewrite,
            retries: 0,
            expectedSnapshotId: id!,
            ...(cluster && { snapshotSummary: { [clusterSummary]: JSON.stringify(keys) } }),
          });
          break;
        case 'stats':
          result = await table.writePartitionStatistics({ snapshotId: id!, retries: 0 });
          break;
        case 'expire':
          // Publish from the reviewed metadata version, with no automatic rebase.
          result = await table.transaction(async (tx) => {
            await tx.table.expireSnapshots({
              now,
              olderThan: action.olderThan,
              retainLast: action.retainLast,
              cleanupLevel: 'none',
            });
          });
          break;
        default:
          throw new Error('Expected an Iceberg action');
      }
      return { after: await state(result) };
    },
  };
}
