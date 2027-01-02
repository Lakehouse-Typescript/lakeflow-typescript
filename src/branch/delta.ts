import { createHash, randomUUID } from 'node:crypto';
import { link, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import {
  DeltaCommitConflictError,
  DeltaVersionError,
  FileStorage,
  openTable,
  type ByteRange,
  type DeltaStorage,
  type DeltaTable,
} from 'delta-typescript';
import { conflict, type Edit, type Entry, type Row, type State } from './model.js';
import type { Journal } from './journal.js';
import { checkKeyFields } from './diff.js';

function files(e: Entry) {
  if (e.source.format !== 'delta') {
    conflict(e, 'Expected a Delta source');
  }
  return new FileStorage(e.source.path);
}

// Checkpoint readers can return int64 values as bigint and enumerate maps
// and files in a different order. Pin the logical inputs to the review.
export function deltaSnapshotDigest(t: DeltaTable) {
  const { metadata, protocol } = t;
  const entries = (map: Readonly<Record<string, string | null>>) =>
    Object.keys(map)
      .sort()
      .map((key) => [key, map[key]]);
  const hash = createHash('sha256');
  hash.update(
    JSON.stringify([
      t.version.toString(),
      metadata.id,
      metadata.schemaString,
      metadata.partitionColumns,
      metadata.format.provider,
      entries(metadata.format.options),
      entries(metadata.configuration),
      protocol.minReaderVersion,
      protocol.minWriterVersion,
      [...(protocol.readerFeatures ?? [])].sort(),
      [...(protocol.writerFeatures ?? [])].sort(),
    ]),
  );
  const active = t.files().map((file) => {
    const dv = file.deletionVector;
    return JSON.stringify([
      file.path,
      entries(file.partitionValues),
      String(file.size),
      String(file.modificationTime),
      file.baseRowId?.toString(),
      file.defaultRowCommitVersion?.toString(),
      dv && [dv.storageType, dv.pathOrInlineDv, dv.offset, dv.sizeInBytes, String(dv.cardinality)],
    ]);
  });
  for (const file of active.sort()) {
    hash.update(file);
  }
  return hash.digest('hex');
}

function verifyBase(e: Entry, base: DeltaTable) {
  if (!e.baseDigest) {
    conflict(e, 'Create a fresh review to pin this Delta snapshot');
  }
  if (base.version !== e.base || deltaSnapshotDigest(base) !== e.baseDigest) {
    conflict(e, 'Restore the pinned Delta snapshot or create a fresh review');
  }
}

// Keep markers outside the Delta log, which belongs exclusively to the
// native writer. Lakepilot checks this directory before planning vacuum.
function reviewMarker(e: Entry) {
  return {
    key: '_lakebranch/' + e.ref + '.json',
    bytes: Buffer.from(JSON.stringify({ id: e.uuid, version: String(e.base), ref: e.ref })),
  };
}

export async function pinDelta(e: Entry) {
  const storage = files(e);
  const { key, bytes } = reviewMarker(e);
  if (!(await storage.create(key, bytes))) {
    conflict(e, 'Unexpected Delta review marker');
  }
  const source = await openTable(storage);
  if (source.metadata.id !== e.uuid || source.version !== e.base) {
    conflict(e, 'Delta changed during branch creation');
  }
  verifyBase(e, source);
}

async function verifyMarker(e: Entry, storage: FileStorage, cleaning = false, claimed?: string) {
  const marker = reviewMarker(e);
  const { bytes } = marker;
  const key = claimed ?? marker.key;
  let actual: Uint8Array;
  try {
    actual = await storage.read(key);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw error;
    }
    if (cleaning) {
      return;
    }
    conflict(
      e,
      `Missing Delta review marker. Restore ${key} and the pinned Delta files, or drop the review.`,
    );
  }
  if (!bytes.equals(actual)) {
    conflict(e, `Delta review marker changed. Restore the original ${key}.`);
  }
  return key;
}

export async function prepareUnpinDelta(e: Entry) {
  const storage = files(e);
  const key = reviewMarker(e).key;
  const present = await verifyMarker(e, storage, true);
  // The journal saves this private name before any rename. Keeping both
  // names inside _lakebranch keeps the vacuum guard visible across crashes.
  const token = e.dropToken ?? randomUUID();
  const claimed = key + '.dropping-' + token;
  const resumed = e.dropToken && (await verifyMarker(e, storage, true, claimed));
  if (!present && !resumed) {
    return;
  }
  if (present && resumed) {
    conflict(e, 'A Delta marker reappeared during cleanup. Check ' + key);
  }
  e.dropToken = token;
  return async () => {
    const original = join(storage.root, key);
    const target = join(storage.root, claimed);
    if (!resumed) {
      try {
        await rename(original, target);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
          return;
        }
        throw error;
      }
    }
    // A replacement racing the rename belongs to its writer. Restore it
    // by linking only if the public name is still free.
    try {
      await verifyMarker(e, storage, false, claimed);
    } catch (error) {
      if (
        await link(target, original).then(
          () => true,
          () => false,
        )
      ) {
        await storage.remove(claimed);
      }
      throw error;
    }
    await storage.remove(claimed);
    if (await verifyMarker(e, storage, true)) {
      conflict(e, 'A Delta marker reappeared during cleanup. Check ' + key);
    }
  };
}

function visible(key: string, base: bigint) {
  if (!key.startsWith('_delta_log/')) {
    return true;
  }
  // Checkpoints and compacted logs can span multiple commits.
  const match = /^_delta_log\/(\d{20})\.(?:(\d{20})\.compacted\.)?/.exec(key);
  if (match) {
    return BigInt(match[2] ?? match[1]!) <= base;
  }
  return key.startsWith('_delta_log/_sidecars/');
}

// One observation can read main, the private head and the pinned base.
// Share only complete log objects during that observation. Release them
// before scanning rows, staging edits or rechecking a publication.
async function reviewLog(e: Entry, recoverReceipt = false) {
  const root = files(e);
  // The marker read can race a restore. Observe main and the overlay only
  // afterwards. A missing marker still lets us identify a durable commit.
  let markerFailure: { error: unknown } | undefined;
  try {
    await verifyMarker(e, root);
  } catch (error) {
    if (!recoverReceipt || !e.receipt) {
      throw error;
    }
    markerFailure = { error };
  }
  let remaining = 8 * 1024 * 1024;
  const bytes = new Map<string, Uint8Array>();
  let entries: Awaited<ReturnType<FileStorage['list']>> | undefined;
  return {
    markerFailure,
    async list(directory: string) {
      if (directory !== '_delta_log' || remaining < 0) {
        return root.list(directory);
      }
      return (entries ??= await root.list(directory));
    },
    async read(key: string, range?: ByteRange, signal?: AbortSignal) {
      signal?.throwIfAborted();
      if (range || remaining < 0 || !key.startsWith('_delta_log/')) {
        return root.read(key, range, signal);
      }
      const hit = bytes.get(key);
      if (hit) {
        return hit;
      }
      const body = await root.read(key, range, signal);
      if (body.byteLength <= remaining && bytes.size < 4096) {
        bytes.set(key, body);
        remaining -= body.byteLength;
      }
      return body;
    },
    stat: (key: string) => root.stat(key),
    directoryIdentity: (key: string) => root.directoryIdentity(key),
    release() {
      remaining = -1;
      entries = undefined;
      bytes.clear();
    },
  };
}

type ReviewLog = Awaited<ReturnType<typeof reviewLog>>;

// The branch overlays a private transaction log and Parquet files on the
// immutable inputs of a single Delta version. All new files and the new branch
// head become visible together when the SQLite transaction commits.
function overlay(e: Entry, log: Journal, root: ReviewLog): DeltaStorage {
  const db = log.db;
  const base = e.base!;
  const put = db.prepare('INSERT OR IGNORE INTO files VALUES (?,?,?,?)');
  const part = db.prepare('SELECT substr(body,?,?) AS bytes FROM files WHERE ref=? AND key=?');
  const get = db.prepare('SELECT body AS bytes FROM files WHERE ref=? AND key=?');
  const details = db.prepare('SELECT length(body) AS size, modified FROM files WHERE ref=? AND key=?');
  const entries = db.prepare('SELECT key,modified FROM files WHERE ref=? AND substr(key,1,?)=?');
  const del = db.prepare('DELETE FROM files WHERE ref=? AND key=?');
  return {
    async list(directory) {
      const prefix = directory + '/';
      const existing: { name: string; modifiedAt?: number }[] = (await root.list(directory)).filter((f) =>
        visible(prefix + f.name, base),
      );
      for (const row of entries.all(e.ref, prefix.length, prefix)) {
        const name = String(row.key).slice(prefix.length);
        if (!name.includes('/')) {
          existing.push({ name, modifiedAt: Number(row.modified) });
        }
      }
      return existing;
    },
    async read(key: string, range?: ByteRange, signal?: AbortSignal) {
      signal?.throwIfAborted();
      const row = range
        ? part.get(range.start + 1, range.end - range.start, e.ref, key)
        : get.get(e.ref, key);
      if (row) {
        return row.bytes as Uint8Array;
      }
      if (!visible(key, base)) {
        throw Object.assign(new Error('Outside the pinned Delta version'), { code: 'ENOENT' });
      }
      return root.read(key, range, signal);
    },
    async stat(key) {
      const row = details.get(e.ref, key);
      if (row) {
        return { size: Number(row.size), modifiedAt: Number(row.modified) };
      }
      if (!visible(key, base)) {
        throw Object.assign(new Error('Outside the pinned Delta version'), { code: 'ENOENT' });
      }
      return root.stat(key);
    },
    async create(key, bytes) {
      if (key.startsWith('_delta_log/') && visible(key, base)) {
        return false;
      }
      return put.run(e.ref, key, Date.now(), bytes).changes === 1;
    },
    async remove(key) {
      del.run(e.ref, key);
    },
  };
}

async function stagedDelta(e: Entry, log: Journal, view?: ReviewLog, verifiedMain?: DeltaTable) {
  view ??= await reviewLog(e);
  try {
    if (view.markerFailure) {
      throw view.markerFailure.error;
    }
    // mainDelta already verified the pinned fingerprint in this observation.
    // With no private files, opening the overlay would replay the same log.
    if (
      verifiedMain &&
      verifiedMain.version === e.base &&
      e.head === e.base &&
      !e.edit &&
      !log.db.prepare('SELECT 1 FROM files WHERE ref=? LIMIT 1').get(e.ref)
    ) {
      return { branch: verifiedMain, base: verifiedMain };
    }
    const t = await openTable(overlay(e, log, view));
    if (t.metadata.id !== e.uuid || t.version !== e.head) {
      conflict(e, 'Restore the pinned Delta log and data files');
    }
    const base = t.version === e.base ? t : await t.atVersion(e.base!);
    verifyBase(e, base);
    return { branch: t, base };
  } finally {
    view.release();
  }
}

// Delta skips an overwrite when there are no files to remove or add. Keep
// the private head for reads and the pinned base for conflict detection.
export function clearEmptyOverwrite(e: Entry, { branch, base }: Awaited<ReturnType<typeof stagedDelta>>) {
  if (e.edit !== 'overwrite' || e.published || e.receipt || branch.files().length || base.files().length) {
    return false;
  }
  delete e.edit;
  return true;
}

export async function* scanDelta(
  e: Entry,
  base: boolean,
  log: Journal,
  signal?: AbortSignal,
): AsyncGenerator<Row, void> {
  const staged = await stagedDelta(e, log);
  const source = base ? staged.base : staged.branch;
  yield* source.scan(signal ? { signal } : {});
}
// Transpose a bounded slice for the native streaming writer. Delta scans return
// every field in the reviewed schema, including explicit nulls.
function* batches(rows: Iterable<Row>) {
  let batch: Row[] = [];
  const columns = () =>
    Object.fromEntries(Object.keys(batch[0]!).map((key) => [key, batch.map((r) => r[key])]));
  for (const row of rows) {
    batch.push(row);
    if (batch.length === 4096) {
      yield { rowCount: batch.length, columns: columns() };
      batch = [];
    }
  }
  if (batch.length) {
    yield { rowCount: batch.length, columns: columns() };
  }
}

async function writeRows(t: DeltaTable, edit: Edit, rows: Iterable<Row>) {
  if (Array.isArray(rows)) {
    return edit === 'append' ? t.append(rows, { retries: 0 }) : t.overwrite(rows, { retries: 0 });
  }
  if (edit === 'append') {
    return t.appendBatches(batches(rows), { retries: 0 });
  }
  if ('overwriteBatches' in t && typeof t.overwriteBatches === 'function') {
    return t.overwriteBatches(batches(rows));
  }
  return t.overwrite([...rows], { retries: 0 });
}

export async function writeDelta(s: State, e: Entry, edit: Edit, rows: Iterable<Row>, log: Journal) {
  await log.transaction(async () => {
    const staged = await stagedDelta(e, log);
    const t = staged.branch;
    // Older journals can carry an empty overwrite into a subsequent append.
    if (edit === 'append') {
      clearEmptyOverwrite(e, staged);
    }
    const next = await writeRows(t, edit, rows);
    if (next.version !== t.version) {
      await verifyMarker(e, files(e));
      verifyBase(e, await next.atVersion(e.base!));
      e.head = next.version;
      if (e.edit !== 'overwrite') {
        e.edit = edit;
      }
      if (edit === 'overwrite' && !next.files().length) {
        clearEmptyOverwrite(e, { branch: next, base: staged.base });
      }
      s.revision = randomUUID();
      log.save(s);
    }
  });
}
const digest = (bytes: Uint8Array) => createHash('sha256').update(bytes).digest('hex');

async function mainDelta(e: Entry, root: ReviewLog) {
  const t = await openTable(root);
  if (t.metadata.id !== e.uuid) {
    conflict(e, 'The Delta table was replaced');
  }
  if (t.version === e.base) {
    verifyBase(e, t);
  }
  return t;
}

export async function inspectDelta(e: Entry) {
  const view = await reviewLog(e, true);
  const main = await mainDelta(e, view);
  const target = e.base! + 1n;
  const confirmed =
    main.version >= target &&
    !!e.receipt &&
    (!e.published || main.version === target) &&
    (await deltaPublished(e, main, view));
  if (main.version === target && (e.published || e.receipt) && !confirmed) {
    conflict(e, 'Restore the reviewed Delta publication');
  }
  return { current: main.version, confirmed, staged: (log: Journal) => stagedDelta(e, log, view, main) };
}

export async function deltaInputs(e: Entry, log: Journal, expected?: Entry) {
  const view = await reviewLog(e);
  const main = await mainDelta(e, view);
  const { branch, base: pinned } = await stagedDelta(e, log, view, main);
  if (main.version < e.base!) {
    conflict(e, 'Restore the pinned Delta version');
  }
  if (!isDeepStrictEqual(main.schema, branch.schema)) {
    conflict(e, 'The Delta schema changed');
  }
  if (expected) {
    verifyBase(expected, main);
  }
  return { pinned, branch, main };
}

// When both histories retain every base file unchanged, their only possible
// edits are inserts. Validate shared keys once and compare just the new files.
function additions(t: DeltaTable, pinned: DeltaTable, preserveOrder = false) {
  if (typeof t.selectFiles !== 'function') {
    return;
  }
  const base = pinned.files();
  const existing = new Map(base.map((file) => [file.path, file]));
  const paths: string[] = [];
  for (const [i, file] of t.files().entries()) {
    if (preserveOrder && i < base.length && file.path !== base[i]!.path) {
      return;
    }
    const before = existing.get(file.path);
    if (!before) {
      paths.push(file.path);
    } else if (!isDeepStrictEqual(file, before)) {
      return;
    } else {
      existing.delete(file.path);
    }
  }
  if (existing.size) {
    return;
  }
  return t.selectFiles(paths).scan();
}

export async function changesDelta(e: Entry, log: Journal, keys: readonly string[]) {
  const { branch, base: pinned } = await stagedDelta(e, log);
  checkKeyFields(keys, pinned.schema.fields);
  if (e.edit === 'append' || e.head === e.base) {
    const staged = e.head === e.base ? [] : additions(branch, pinned);
    if (staged) {
      return { base: pinned.scan({ columns: keys }), staged, sharedBase: true };
    }
  }
  const base = pinned.scan();
  return { base, staged: e.head === e.base ? base : branch.scan() };
}

export async function previewDelta(e: Entry, log: Journal, expected?: Entry, keys?: readonly string[]) {
  const { pinned, branch, main } = await deltaInputs(e, log, expected);
  if (keys) {
    checkKeyFields(keys, pinned.schema.fields);
  }
  if (e.edit === 'append' && keys) {
    const staged = additions(branch, pinned);
    const current = additions(main, pinned, !expected);
    if (staged && current) {
      return {
        version: main.version,
        ...(expected ? {} : { baseOrder: 'first' as const }),
        base: expected ? pinned.scan({ columns: keys }) : pinned.scan(),
        staged,
        current,
        sharedBase: true,
      };
    }
  }
  const base = pinned.scan();
  // A staged version can share its number with a completely different main commit.
  const staged = e.head === e.base ? base : branch.scan();
  if (main.version !== e.base) {
    const tail = additions(main, pinned, true);
    if (tail) {
      return { version: main.version, base, staged, current: tail, mainExtendsBase: true };
    }
  }
  const current = main.version === e.base ? base : main.scan();
  return { version: main.version, base, staged, current };
}

async function deltaPublished(e: Entry, main: DeltaTable, view: ReviewLog) {
  const receipt = e.receipt;
  const target = e.base! + 1n;
  if (!receipt || receipt.key !== '_delta_log/' + String(target).padStart(20, '0') + '.json') {
    return false;
  }
  let commit: Uint8Array;
  try {
    commit = await view.read(receipt.key);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      return false;
    }
    throw error;
  }
  if (digest(commit) !== receipt.digest) {
    return false;
  }
  // A later commit still blocks resumption, but a verified historical
  // publication belongs in the recovery report.
  if (main.version !== target) {
    try {
      main = await main.atVersion(target);
    } catch (error) {
      if (error instanceof DeltaVersionError) {
        return false;
      }
      throw error;
    }
  }
  // A restored checkpoint or compacted log can shadow the exact commit
  // that we wrote. Replay just that commit on the pinned history and
  // compare the logical file set the next reader will see.
  const entries = await view.list('_delta_log');
  const pinned = entries.filter(({ name }) => {
    const key = '_delta_log/' + name;
    return key === receipt.key || visible(key, e.base!);
  });
  const expected = await openTable({
    ...view,
    list: async (directory) => (directory === '_delta_log' ? pinned : view.list(directory)),
    read: async (key, range, signal) =>
      key === receipt.key ? commit.subarray(range?.start, range?.end) : view.read(key, range, signal),
  });
  if (expected.version !== main.version) {
    return false;
  }
  verifyBase(e, await expected.atVersion(e.base!));
  return deltaSnapshotDigest(expected) === deltaSnapshotDigest(main);
}

// Delta cleans up unpublished data files on a known conflict. Other errors
// from log creation have an unknown outcome and must keep their data files.
class ReviewConflict extends DeltaCommitConflictError {
  constructor(
    version: bigint,
    readonly reason: unknown,
  ) {
    super(version);
  }
}

function publicationError(error: unknown): never {
  throw error instanceof ReviewConflict ? error.reason : error;
}

function addedBatches(branch: DeltaTable, existing: Set<string>) {
  const files = branch.files();
  if ('selectFiles' in branch && typeof branch.selectFiles === 'function') {
    const paths = files.map((f) => f.path).filter((path) => !existing.has(path));
    const selected: Pick<DeltaTable, 'scanColumnar'> = branch.selectFiles(paths);
    return selected.scanColumnar();
  }
  // Delta 0.5.0 scans files in snapshot order and advances progress after
  // each file. Filter before batching because a batch can span several files.
  let index = 0;
  return branch.scanColumnar({
    onProgress({ filesProcessed }) {
      index = filesProcessed;
    },
    where: () => !existing.has(files[index]!.path),
  });
}

export async function publishDelta(s: State, e: Entry, log: Journal) {
  const root = files(e);
  const view = await reviewLog(e);
  // Keep the exact intended log digest before its atomic create. If the
  // process exits after publication a retry can prove which commit won.
  const storage: DeltaStorage = {
    list: view.list,
    read: view.read,
    remove: (key) => root.remove(key),
    stat: (key) => root.stat(key),
    directoryIdentity: (key) => root.directoryIdentity(key),
    async create(key, bytes) {
      const commit = /^_delta_log\/(\d{20})\.json$/.exec(key);
      if (commit) {
        const version = BigInt(commit[1]!);
        try {
          if (version !== e.base! + 1n) {
            conflict(e, 'Unexpected publication version');
          }
          await verifyMarker(e, root);
          // The source may have been restored while writing the new Parquet files.
          verifyBase(e, await openTable(root));
          e.receipt = { key, digest: digest(bytes) };
          log.save(s);
        } catch (error) {
          throw new ReviewConflict(version, error);
        }
      }
      return root.create(key, bytes);
    },
  };
  const t = await openTable(storage);
  if (t.metadata.id !== e.uuid || t.version !== e.base) {
    conflict(e, 'Main changed before publication');
  }
  verifyBase(e, t);
  const { branch } = await stagedDelta(e, log, view);
  if (e.edit === 'append') {
    const existing = new Set(t.files().map((f) => f.path));
    const options = { retries: 0, transaction: { appId: e.ref, version: 1 } };
    await t.appendBatches(addedBatches(branch, existing), options).catch(publicationError);
  } else if ('overwriteBatches' in t && typeof t.overwriteBatches === 'function') {
    await t.overwriteBatches(branch.scanColumnar()).catch(publicationError);
  } else {
    await t.overwrite(await branch.read(), { retries: 0 }).catch(publicationError);
  }
  if (!e.receipt) {
    conflict(e, 'Expected a Delta commit receipt');
  }
}
