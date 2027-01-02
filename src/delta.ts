import { checkFence } from './checkpoints/fence.js';
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { join, resolve } from 'node:path';
import { openTable, type ChangeRow, type DeltaTable, type DeltaType, type Metadata } from 'delta-typescript';
import { mergeRows, type TableChange } from './merge.js';
import { deltaFeed, type DeltaChangeOptions, type DeltaCursor } from './delta-feed.js';
import type { VersionedConnector } from './connect.js';

export type { DeltaChangeOptions } from './delta-feed.js';

// Track the fields a reader sees. Comments, writer defaults and identity
// high-water marks can change without changing a single change image.
function shape(type: DeltaType): unknown {
  if (typeof type === 'string') return type;
  if (type.type === 'array') return ['array', type.containsNull, shape(type.elementType)];
  if (type.type === 'map') return ['map', type.valueContainsNull, shape(type.keyType), shape(type.valueType)];
  return [
    'struct',
    type.fields.map(({ name, type, nullable, metadata }) => [
      name,
      shape(type),
      nullable,
      metadata['delta.columnMapping.id'],
      metadata['delta.columnMapping.physicalName'],
    ]),
  ];
}

function projection(metadata: Metadata) {
  return JSON.stringify([
    metadata.configuration?.['delta.columnMapping.mode'] ?? 'none',
    shape(JSON.parse(metadata.schemaString)),
  ]);
}

function changedSchema(version: bigint, base?: bigint) {
  const range = base === undefined ? `at version ${version}` : `between versions ${base} and ${version}`;
  return new Error(`Delta schema changed ${range}. Choose initial: 'snapshot' and run a full refresh.`);
}

// A rename followed by its inverse has identical endpoints. Inspect the
// metadata actions between them while hashing the log, one line at a time.
async function commitDigest(log: string, version: bigint, expected?: string) {
  const commit = createHash('sha256');
  const decoder = expected ? new TextDecoder() : undefined;
  let tail = '';
  function check(line: string) {
    // Most log lines describe data files. Escaped JSON keys still need decoding.
    if (!line.includes('metaData') && !line.includes('\\u')) return;
    const metadata = JSON.parse(line).metaData;
    if (metadata && projection(metadata) !== expected) throw changedSchema(version);
  }
  const stream = createReadStream(log);
  for await (const chunk of stream) {
    commit.update(chunk);
    if (decoder) {
      const lines = (tail + decoder.decode(chunk, { stream: true })).split('\n');
      tail = lines.pop()!;
      for (const line of lines) check(line);
    }
  }
  if (decoder) check(tail + decoder.decode());
  return commit.digest();
}

// A restored copy can reuse both the table UUID and version. Compare the
// active files by identity, independent of checkpoint order and long decoding.
async function snapshotFingerprint(
  location: string,
  table: DeltaTable,
  first: bigint,
  keyed?: { keys: readonly string[]; base: DeltaTable },
) {
  const expected = keyed && projection(keyed.base.metadata);
  if (keyed) {
    if (keyed.base !== table && projection(table.metadata) !== expected)
      throw changedSchema(table.version, keyed.base.version);
    const names = new Set(table.schema.fields.map((field) => field.name));
    for (const name of ['_change_type', '_commit_version', '_commit_timestamp'])
      if (names.has(name)) throw new Error('Reserved Delta change column: ' + name);
    for (const key of keyed.keys) if (!names.has(key)) throw new Error('Unknown Delta key: ' + key);
  }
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
  // A consumer can reach this exact snapshot via different commit windows.
  // Keep the endpoint proof separate from the full range used to validate retries.
  const endpoint = hash.copy();
  // Two histories can end at the same live files after a rewrite or deletion.
  // Bind the change images to every log entry in the most recent batch.
  if (first < 0n || first > table.version) throw new Error('Invalid Delta range. Use a full refresh.');
  for (let version = first; version <= table.version; version++) {
    const log = join(location, '_delta_log', String(version).padStart(20, '0') + '.json');
    try {
      const intermediate = keyed && version > keyed.base.version && version < table.version;
      const digest = await commitDigest(log, version, intermediate ? expected : undefined);
      hash.update(digest);
      if (version === table.version) endpoint.update(digest);
    } catch (cause) {
      if (!(cause instanceof Error && 'code' in cause)) throw cause;
      throw new Error(`Restore Delta commit ${version} or use a full refresh.`, { cause });
    }
  }
  return { fingerprint: hash.digest('hex'), endpoint: endpoint.digest('hex') };
}

/** Use { keys } for one logical change per key per commit, or a starting version for the raw postimage feed. */
export function deltaChanges(
  directory: string,
  options: bigint | DeltaChangeOptions = 0n,
): VersionedConnector<ChangeRow, DeltaCursor> {
  const location = resolve(directory);
  return deltaFeed(
    `deltaChanges:${location}`,
    async () => {
      const table = await openTable(location);
      let previous: DeltaTable | undefined;
      const at = async (version: bigint) => {
        if (version === table.version) return table;
        if (previous?.version === version) return previous;
        try {
          previous = await table.atVersion(version);
          return previous;
        } catch (cause) {
          throw new Error('Restore the saved Delta version or use a full refresh.', { cause });
        }
      };
      return {
        id: table.metadata.id,
        version: table.version,
        sameProjection: async (version) =>
          projection((await at(version)).metadata) === projection(table.metadata),
        async fingerprint(first, last, keyed) {
          const check = keyed && { keys: keyed.keys, base: await at(keyed.base) };
          return snapshotFingerprint(location, await at(last), first, check);
        },
        changes: (first, last) => table.changes(first, last),
        async *snapshot(version) {
          const pinned = await at(version);
          const latest = (await pinned.history({ limit: 1 }))[0];
          const millis = Number(latest?.inCommitTimestamp ?? latest?.timestamp);
          if (latest?.version !== version || !Number.isFinite(new Date(millis).getTime()))
            throw new Error('Delta snapshot requires a retained timestamp for its pinned version');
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
  await checkFence();
  return target.overwrite(rows, { retries: 0 });
}

/** Apply a keyed change batch in one Delta merge, preserving unrelated rows. */
export async function mergeDelta<T extends object, W extends object>(
  target: DeltaTable<T, W>,
  changes: readonly TableChange[],
  keys: readonly string[],
) {
  const columns = target.schema.fields.map((field) => field.name);
  const rows = mergeRows(changes, keys, columns);
  await checkFence();
  if (!rows.length) return target;
  const quote = (name: string) => '`' + name.replaceAll('`', '``') + '`';
  const match = (name: string) => 'target.' + quote(name) + ' <=> source.' + quote(name);
  return target.merge(rows, {
    retries: 0,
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

/** Open a pinned parent for every retry and preserve the original table identity. */
export async function deltaDestination(path: string, keys: readonly string[]) {
  const location = resolve(path);
  const id = (await openTable(location)).metadata.id;
  const columns = [...keys];
  async function open() {
    const table = await openTable(location);
    if (table.metadata.id !== id) throw new Error('Delta destination was replaced');
    return table;
  }
  return {
    name: JSON.stringify(['delta', id, columns]),
    async write(rows: readonly TableChange[]) {
      return String((await mergeDelta(await open(), rows, columns)).version);
    },
    async read() {
      const table = await open();
      return { snapshot: String(table.version), rows: table.scan() };
    },
  };
}
