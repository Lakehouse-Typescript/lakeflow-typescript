import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { join, resolve } from 'node:path';
import { openTable, type ChangeRow, type DeltaTable } from 'delta-typescript';
import { mergeRows, type TableChange } from './merge.js';
import { deltaFeed, type DeltaChangeOptions, type DeltaCursor } from './delta-feed.js';
import type { Connector } from './connect.js';

export type { DeltaChangeOptions } from './delta-feed.js';

// A restored copy can reuse both the table UUID and version. Compare the
// active files by identity, independent of checkpoint order and long decoding.
async function snapshotFingerprint(location: string, table: DeltaTable, first: bigint) {
  const { id, schemaString, partitionColumns } = table.metadata;
  const hash = createHash('sha256').update(JSON.stringify([id, schemaString, partitionColumns]));
  const files = table.files().map((file) => {
    const dv = file.deletionVector;
    const partitions = Object.keys(file.partitionValues)
      .sort()
      .map((key) => [key, file.partitionValues[key]]);
    return JSON.stringify([
      file.path,
      String(file.size),
      String(file.modificationTime),
      partitions,
      dv
        ? [
            dv.storageType,
            dv.pathOrInlineDv,
            dv.offset ?? null,
            String(dv.sizeInBytes),
            String(dv.cardinality),
          ]
        : null,
    ]);
  });
  for (const file of files.sort()) hash.update(file);
  // Two histories can end at the same live files after a rewrite or deletion.
  // Bind the change images to every log entry in the most recent batch.
  if (first < 0n || first > table.version) throw new Error('Invalid Delta range. Use a full refresh.');
  for (let version = first; version <= table.version; version++) {
    const log = join(location, '_delta_log', String(version).padStart(20, '0') + '.json');
    try {
      const commit = createHash('sha256');
      for await (const chunk of createReadStream(log)) commit.update(chunk);
      hash.update(commit.digest());
    } catch (cause) {
      throw new Error(`Restore Delta commit ${version} or use a full refresh.`, { cause });
    }
  }
  return hash.digest('hex');
}

/** Use { keys } for one logical change per key per commit, or a starting version for the raw postimage feed. */
export function deltaChanges(
  directory: string,
  options: bigint | DeltaChangeOptions = 0n,
): Connector<ChangeRow, DeltaCursor> {
  const location = resolve(directory);
  return deltaFeed(
    `deltaChanges:${location}`,
    async () => {
      const table = await openTable(location);
      const at = async (version: bigint) => {
        if (version === table.version) return table;
        try {
          return await table.atVersion(version);
        } catch (cause) {
          throw new Error('Restore the saved Delta version or use a full refresh.', { cause });
        }
      };
      return {
        id: table.metadata.id,
        version: table.version,
        fingerprint: async (first, last) => snapshotFingerprint(location, await at(last), first),
        changes: (first, last) => table.changes(first, last),
        async *snapshot(version) {
          const pinned = await at(version);
          const latest = (await pinned.history({ limit: 1 }))[0];
          const millis = Number(latest?.inCommitTimestamp ?? latest?.timestamp);
          if (latest?.version !== version || !Number.isFinite(new Date(millis).getTime()))
            throw new Error('Delta snapshot requires a retained timestamp for its pinned version');
          for (const field of pinned.schema.fields)
            if (['_change_type', '_commit_version', '_commit_timestamp'].includes(field.name))
              throw new Error('Reserved Delta change column: ' + field.name);
          for await (const row of pinned.scan())
            yield {
              ...row,
              _change_type: 'insert' as const,
              _commit_version: version,
              _commit_timestamp: new Date(millis),
            };
        },
      };
    },
    options,
  );
}

/** Run as a downstream job task with a dedicated Delta output table. */
export async function publishDelta<T extends object, W extends object>(
  target: DeltaTable<T, W>,
  rows: readonly W[],
) {
  return target.overwrite(rows);
}

/** Apply a keyed change batch in one Delta merge, preserving unrelated rows. */
export async function mergeDelta<T extends object, W extends object>(
  target: DeltaTable<T, W>,
  changes: readonly TableChange[],
  keys: readonly string[],
) {
  const columns = target.schema.fields.map((field) => field.name);
  const rows = mergeRows(changes, keys, columns);
  if (!rows.length) return target;
  const quote = (name: string) => '`' + name.replaceAll('`', '``') + '`';
  const match = (name: string) => 'target.' + quote(name) + ' <=> source.' + quote(name);
  return target.merge(rows, {
    on: keys.map(match).join(' AND '),
    sourceSchema: {
      type: 'struct',
      fields: [
        ...target.schema.fields,
        { name: '_change_type', type: 'string', nullable: false, metadata: {} },
      ],
    },
    whenMatched: [
      { action: 'delete', condition: "source._change_type = 'delete'" },
      { action: 'update', condition: 'NOT (' + columns.map(match).join(' AND ') + ')' },
    ],
    whenNotMatched: [{ action: 'insert', condition: "source._change_type <> 'delete'" }],
  });
}
