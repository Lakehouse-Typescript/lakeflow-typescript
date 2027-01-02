import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { FileStorage, openTable, type AddFile, type DeltaTable, type DeltaType } from 'delta-typescript';
import {
  byteCount,
  suggestedKeys,
  StalePlanError,
  type Inspection,
  type MaintenanceAction,
  type Policy,
  type TableState,
} from './model.js';

// Vacuum calculates its cutoff against the current clock. Constrain its final
// inventory to the exact files and identities reviewed by the caller.
class ReviewedStorage extends FileStorage {
  approved?: Map<string, { size: number; modifiedAt: number }>;
  async reviewing() {
    return (await this.list('_lakebranch')).length > 0;
  }
  override async remove(key: string) {
    if (this.approved) {
      const identity = this.approved.get(key);
      if (!identity || (await this.reviewing())) {
        throw new StalePlanError();
      }
      const stat = await this.stat(key);
      if (stat.modifiedAt !== identity.modifiedAt || stat.size !== identity.size) {
        throw new StalePlanError();
      }
    }
    return super.remove(key);
  }
  override async *walk(
    directory: string,
    include?: (key: string, directory: boolean) => boolean,
    prefetch = false,
  ) {
    for await (const file of super.walk(directory, include, prefetch)) {
      if (!this.approved || this.approved.has(file.key)) {
        yield file;
      }
    }
  }
}

function entries(map: Readonly<Record<string, string | null>>) {
  return Object.keys(map)
    .sort()
    .map((key) => [key, map[key]]);
}

// Restored tables can reuse both the UUID and log version. A checkpoint can
// reorder files and maps or expose the same 64-bit fields as bigint.
function state(table: DeltaTable, files = table.files()): TableState {
  const { metadata, protocol } = table;
  const version = String(table.version);
  const hash = createHash('sha256');
  hash.update(
    JSON.stringify([
      version,
      metadata.id,
      metadata.name,
      metadata.description,
      metadata.createdTime?.toString(),
      metadata.schemaString,
      metadata.partitionColumns,
      metadata.format.provider,
      entries(metadata.format.options),
      entries(metadata.configuration),
      protocol.minReaderVersion,
      protocol.minWriterVersion,
      [...(protocol.readerFeatures ?? [])].sort(),
      [...(protocol.writerFeatures ?? [])].sort(),
      table.clusteringColumns,
    ]),
  );
  const active = files.map((file) => {
    const dv = file.deletionVector;
    return JSON.stringify([
      file.path,
      entries(file.partitionValues),
      String(file.size),
      String(file.modificationTime),
      file.baseRowId?.toString(),
      file.defaultRowCommitVersion?.toString(),
      file.clusteringProvider,
      entries(file.tags ?? {}),
      dv && [dv.storageType, dv.pathOrInlineDv, dv.offset, dv.sizeInBytes, String(dv.cardinality)],
    ]);
  });
  for (const file of active.sort()) {
    hash.update(file);
  }
  return {
    id: metadata.id,
    version,
    revision: 'delta:' + hash.digest('hex'),
    files: files.length,
    bytes: byteCount(files.reduce((n, f) => n + BigInt(f.size), 0n)),
  };
}

function fileRows(file: AddFile): number | undefined {
  const parsed = file.stats_parsed?.numRecords;
  if (
    (typeof parsed === 'bigint' || typeof parsed === 'number') &&
    Number.isSafeInteger(Number(parsed)) &&
    parsed >= 0
  ) {
    return Number(parsed);
  }
  if (!file.stats) {
    return;
  }
  try {
    const n: unknown = JSON.parse(file.stats)?.numRecords;
    if (typeof n === 'number' && Number.isSafeInteger(n) && n >= 0) {
      return n;
    }
  } catch {
    /* An unknown count is verified by the native planner. */
  }
}

const maxBinBytes = 64n * 1024n ** 2n;
type Candidate = {
  file: AddFile;
  rows: number | undefined;
  observed: number;
  needsSort: boolean;
};

function compactable(files: Candidate[], options: Policy) {
  const groups = new Map<string, { count: number; previous: number; bytes: bigint; pair: boolean }>();
  for (const { file, rows = 0 } of files) {
    if (rows > options.maxRowsPerFile) {
      continue;
    }
    const partition = JSON.stringify(
      Object.entries(file.partitionValues).sort(([a], [b]) => a.localeCompare(b)),
    );
    const group = groups.get(partition) ?? { count: 0, previous: Infinity, bytes: 0n, pair: false };
    group.count++;
    if (group.previous + rows <= options.maxRowsPerFile && group.bytes + BigInt(file.size) <= maxBinBytes) {
      group.pair = true;
    }
    group.previous = rows;
    group.bytes = BigInt(file.size);
    if (group.count >= options.minFiles && group.pair) {
      return true;
    }
    groups.set(partition, group);
  }
  return false;
}

// Delta's sort marker identifies the writer. A later key change keeps that
// marker, so compare adjacent keys within each file using Delta's scalar order.
function clusterOrder(table: DeltaTable) {
  const schema = table.schema;
  const fields = table.clusteringColumns.map((path) => {
    let type: DeltaType = schema;
    for (const part of path) {
      if (typeof type === 'string' || type.type !== 'struct') {
        throw new Error('Invalid Delta cluster path');
      }
      type = type.fields.find((field) => field.name === part)!.type;
    }
    return (row: object) => {
      let value: unknown = row;
      for (const part of path) {
        if (!value || typeof value !== 'object' || !Object.hasOwn(value, part)) {
          return null;
        }
        value = Reflect.get(value, part);
      }
      if (value == null) {
        return null;
      }
      if (typeof value !== 'string') {
        return value as bigint | number | boolean;
      }
      // Delta reads decimal strings at their declared scale and dates as signed ISO years.
      if (type === 'date') {
        return Number(value.slice(0, -6)) * 10000 + Number(value.slice(-5).replace('-', ''));
      }
      if (type !== 'string') {
        return BigInt(value.replace('.', ''));
      }
      return Buffer.from(value);
    };
  });
  return (left: object, right: object) => {
    for (const read of fields) {
      const a = read(left),
        b = read(right);
      if (a === b || (Number.isNaN(a) && Number.isNaN(b))) {
        continue;
      }
      if (a === null || Number.isNaN(b)) {
        return -1;
      }
      if (b === null || Number.isNaN(a)) {
        return 1;
      }
      if (Buffer.isBuffer(a) && Buffer.isBuffer(b)) {
        const order = a.compare(b);
        if (order) {
          return order;
        }
      } else {
        return a < b ? -1 : 1;
      }
    }
    return 0;
  };
}

async function needsRewrite(table: DeltaTable, files: readonly AddFile[], options: Policy) {
  const paths = table.clusteringColumns;
  const candidates: Candidate[] = [];
  for (const file of files) {
    if (BigInt(file.size) >= maxBinBytes) {
      continue;
    }
    const rows = fileRows(file);
    if (rows !== undefined && rows > options.maxRowsPerFile) {
      continue;
    }
    if (paths.length) {
      if (file.clusteringProvider === undefined) {
        if (rows !== undefined) {
          return true;
        }
      } else if (file.clusteringProvider !== 'delta-lake-ts-sort-v1') {
        continue;
      }
    }
    candidates.push({
      file,
      rows,
      observed: Number(file.deletionVector?.cardinality ?? 0),
      needsSort: file.clusteringProvider === undefined,
    });
  }
  if (!paths.length) {
    return compactable(candidates, options);
  }
  if (!candidates.length) {
    return false;
  }
  if (candidates.every(({ rows }) => rows !== undefined) && compactable(candidates, options)) {
    return true;
  }

  const compare = clusterOrder(table);
  const columns = [...new Set(paths.map((path) => path[0]!))];
  const selected = new Map(candidates.map((candidate) => [candidate.file, candidate]));
  // A progress callback keeps scans sequential and identifies the file for each batch.
  // Earlier Delta releases expose the full snapshot scan only.
  let scanned = files;
  let reader: Pick<DeltaTable, 'scan'> = table;
  if (candidates.length < files.length && 'selectFiles' in table && typeof table.selectFiles === 'function') {
    scanned = candidates.map(({ file }) => file);
    reader = table.selectFiles(scanned.map((file) => file.path));
  }
  let index = 0;
  let previous: object | undefined;
  for await (const row of reader.scan({
    columns,
    onProgress({ filesProcessed }) {
      if (index !== filesProcessed) {
        previous = undefined;
      }
      index = filesProcessed;
    },
  })) {
    const candidate = selected.get(scanned[index]!);
    if (!candidate) {
      continue;
    }
    if (candidate.rows === undefined) {
      candidate.observed++;
    }
    if (!candidate.needsSort && previous && compare(previous, row) > 0) {
      if (candidate.rows !== undefined) {
        return true;
      }
      candidate.needsSort = true;
    }
    previous = row;
  }
  for (const candidate of candidates) {
    // Optimizer limits count physical rows, including rows hidden by deletion vectors.
    candidate.rows ??= candidate.observed;
    if (candidate.needsSort && candidate.rows <= options.maxRowsPerFile) {
      return true;
    }
  }
  return compactable(candidates, options);
}

async function scanStats(table: DeltaTable) {
  const fields = table.schema.fields.map((f) => f.name);
  const counts = fields.map(() => 0n);
  let rows = 0n;
  for await (const row of table.scan()) {
    rows++;
    for (const [index, key] of fields.entries()) {
      if (row[key] == null) counts[index] = counts[index]! + 1n;
    }
  }
  return {
    rows: String(rows),
    nullCounts: Object.fromEntries(fields.map((name, i) => [name, String(counts[i])])),
  };
}

export async function inspectDelta(path: string, options: Policy): Promise<Inspection> {
  const storage = new ReviewedStorage(path);
  const table = await openTable(storage);
  const files = table.files();
  const before = state(table, files);
  const reviewing = await storage.reviewing();
  const actions: MaintenanceAction[] = [];
  const notes: string[] = [];
  const columns = suggestedKeys('delta', before, options, notes);
  const current = table.clusteringColumns;
  const partitioned = !!table.metadata.partitionColumns.length;
  const configure =
    columns.length &&
    !isDeepStrictEqual(
      current,
      columns.map((k) => [k]),
    );
  if (configure && partitioned) {
    notes.push('Delta clustering requires an unpartitioned table.');
  }
  if (configure && !partitioned) {
    for (const key of columns) {
      const field = table.schema.fields.find((f) => f.name === key);
      if (!field || typeof field.type !== 'string' || field.type === 'binary' || field.type === 'variant') {
        throw new TypeError(`Choose a comparable Delta clustering column: ${key}`);
      }
    }
  }
  if (reviewing) {
    notes.push(
      'Lakebranch is reviewing this table. Layout changes can cause a merge conflict. Vacuum resumes after the review is dropped.',
    );
  }
  if (before.bytes > options.maxRewriteBytes) {
    notes.push(`Delta may read up to ${before.bytes} bytes, above maxRewriteBytes.`);
  } else {
    if (configure && !partitioned) {
      const upgradesProtocol = !table.protocol.writerFeatures?.includes('clustering');
      actions.push({
        kind: 'configure-clustering',
        columns,
        upgradesProtocol,
        reason: `Set the Delta clustering key to ${columns.join(', ')} and backfill its statistics. Replan to sort files.`,
      });
    }
    const merge = await needsRewrite(table, files, options);
    const bounds = { inputFiles: before.files, inputBytes: before.bytes };
    if (current.length && merge) {
      actions.push({
        kind: 'cluster',
        columns: current.map((k) => k.join('.')),
        strategy: 'delta',
        ...bounds,
        reason: 'Sort eligible files on the current Delta key. File and byte counts are upper bounds.',
      });
    } else if (merge) {
      actions.push({
        kind: 'compact',
        ...bounds,
        reason:
          'Combine eligible files within partitions. Delta verifies row limits and sizes. Counts are upper bounds.',
      });
    }
  }
  if (before.files && (options.analyze || files.some((f) => fileRows(f) === undefined))) {
    actions.push({
      kind: 'stats',
      operation: 'scan-visible-rows',
      reason: 'Count visible rows and nulls per column in a read-only scan.',
    });
  }
  if (options.cleanup && !reviewing) {
    const paths = await table.vacuumDryRun({ retentionHours: options.retentionHours });
    const candidates = [];
    for (const path of paths) {
      // Native vacuum also lists unrelated files. Keep local checkpoints and review journals intact.
      if (/\.parquet$/i.test(path) || /(?:^|\/)deletion_vector_[\da-f-]{36}\.bin$/i.test(path)) {
        candidates.push({ path, ...(await storage.stat(path)) });
      }
    }
    if (candidates.length) {
      actions.push({
        kind: 'vacuum',
        candidates,
        reason: `Delete ${candidates.length} unreferenced files older than ${options.retentionHours} hours.`,
      });
    }
  }
  return {
    before,
    actions,
    notes,
    async execute(action) {
      if (action.kind === 'vacuum' && (await storage.reviewing())) {
        throw new StalePlanError();
      }
      // latest() can reuse a cached snapshot when the log version is unchanged.
      const latest = await openTable(storage);
      if (state(latest).revision !== before.revision) {
        throw new StalePlanError();
      }
      switch (action.kind) {
        case 'compact':
        case 'cluster': {
          // Older clients perform one attempt. Keep this behavior on clients with retry support.
          const settings = { maxRowsPerFile: options.maxRowsPerFile, retries: 0 };
          return { after: state(await latest.optimize(settings)) };
        }
        case 'configure-clustering':
          return { after: state(await latest.setClusteringColumns(action.columns)) };
        case 'stats':
          return { after: before, statistics: await scanStats(latest) };
        case 'vacuum': {
          storage.approved = new Map(action.candidates.map((f) => [f.path, f]));
          const deleted = await latest.vacuum({ retentionHours: options.retentionHours });
          return { after: before, deleted };
        }
        default:
          throw new Error('Expected a Delta action');
      }
    },
  };
}
