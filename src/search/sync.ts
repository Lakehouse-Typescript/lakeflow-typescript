import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import { hybridReader, validateVector, type HybridIndex, type Vector } from './local.js';
import {
  blockSize,
  blockOf,
  directory,
  engines,
  updateBlocks,
  vectorReader,
  type Engines,
} from './segments.js';
import { check, identity, integer, snapshot } from './validate.js';
import type { Id } from './types.js';

export interface SearchChange {
  readonly _change_type: string;
  readonly _commit_version: bigint;
}
export interface ChangeSource<Row extends SearchChange, Cursor> {
  readonly id: string;
  snapshot(cursor: Cursor): string;
  read(
    cursor: Cursor | undefined,
  ):
    | { rows: readonly Row[]; cursor: Cursor; hasMore?: boolean }
    | PromiseLike<{ rows: readonly Row[]; cursor: Cursor; hasMore?: boolean }>;
}
export interface SyncOptions<Row extends SearchChange, Cursor, I extends Id = Id> {
  source: ChangeSource<Row, Cursor>;
  /** Use one local SQLite file per index. */
  checkpoint: string;
  /** Change the revision and use a fresh checkpoint when changing projections or models. */
  revision?: string;
  id?: (row: NoInfer<Row>) => I;
  text(row: NoInfer<Row>): string;
  vector(row: NoInfer<Row>): Vector | PromiseLike<Vector>;
  /** Defaults to projected text. Include every other input to the embedding model here. */
  vectorKey?: (row: NoInfer<Row>) => string;
}
export interface SyncedIndex<I extends Id = Id> extends HybridIndex<I> {
  readonly hasMore: boolean;
  readonly stats: Readonly<{
    read: number;
    indexed: number;
    deleted: number;
    embedded: number;
    vectorBlocks: number;
  }>;
}

function initialize(db: DatabaseSync) {
  db.exec(`
    PRAGMA busy_timeout=5000;
    CREATE TABLE IF NOT EXISTS search_state(
      id INTEGER PRIMARY KEY, generation TEXT, config TEXT, cursor BLOB, snapshot TEXT, dimensions INTEGER, last_version TEXT
    );
    CREATE TABLE IF NOT EXISTS search_documents(
      slot INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE, document BLOB, vector BLOB
    );
    CREATE INDEX IF NOT EXISTS search_order ON search_documents ((slot-1)/${blockSize}, key);
    CREATE TABLE IF NOT EXISTS search_lexical(id INTEGER PRIMARY KEY, generation INTEGER, manifest BLOB);
    CREATE TABLE IF NOT EXISTS search_segments(id INTEGER PRIMARY KEY, bytes BLOB);
    CREATE TABLE IF NOT EXISTS search_vectors(block INTEGER PRIMARY KEY, bytes BLOB);
  `);
}

interface Indexed<I> {
  id: I;
  text: string;
  vectorKey: string;
}
interface Write<I> {
  key: string;
  previous?: number;
  document?: Indexed<I>;
  vector?: Uint8Array;
}

// Both retrieval engines resolve ties by logical ID. The encoded key sorts
// integers numerically, followed by strings in JavaScript UTF-16 order.
function orderedKey(value: bigint | string): string {
  if (typeof value === 'string') {
    return 's' + Buffer.from(value, 'utf16le').swap16().toString('hex');
  }
  const negative = value < 0n;
  const digits = String(negative ? -value : value);
  const length = (negative ? 0xffffffff - digits.length : digits.length).toString(16).padStart(8, '0');
  return negative
    ? 'a' + length + digits.replace(/[0-9]/g, (d) => String(9 - Number(d)))
    : 'b' + length + digits;
}

function latest<Row extends SearchChange, I extends Id>(rows: readonly Row[], identify: (row: Row) => I) {
  const changes = new Map<string, { row: Row; id: I }>();
  for (const row of rows) {
    check(
      ['insert', 'update_postimage', 'delete'].includes(row._change_type) &&
        typeof row._commit_version === 'bigint',
      'Expected keyed after-images and deletes',
    );
    const id = identify(row);
    const value = identity(id);
    const key = orderedKey(value);
    const prior = changes.get(key);
    check(
      !prior || row._commit_version > prior.row._commit_version,
      'Duplicate or unordered change for one ID',
    );
    changes.set(key, { row, id });
  }
  return changes;
}

function publish<I extends Id>(
  db: DatabaseSync,
  engine: Engines,
  writes: Write<I>[],
  dimensions: number,
  version: string,
) {
  const writer = engine.IndexWriter.open(directory(db), { defaultField: 'body' });
  const remove = db.prepare('DELETE FROM search_documents WHERE slot=?');
  const add = db.prepare('INSERT INTO search_documents(slot,key,document,vector) VALUES (?,?,?,?)');
  const dirty = new Set<number>();
  let deleted = 0,
    indexed = 0,
    replace = false;
  for (const { key, previous, document, vector } of writes) {
    if (previous !== undefined) {
      check(writer.deleteDocument(key), 'Missing lexical document');
      remove.run(previous);
      dirty.add(blockOf(previous));
      replace = true;
    }
    if (!document) {
      deleted++;
      continue;
    }
    const slot = integer(
      Number(add.run(previous ?? null, key, serialize(document), vector!).lastInsertRowid),
      'Document slot',
      1,
    );
    writer.addDocument({ id: key, body: document.text });
    dirty.add(blockOf(slot));
    indexed++;
  }
  // Expunge deleted postings from affected segments so BM25 corpus statistics
  // match the live documents even before the next automatic merge.
  if (replace) {
    writer.forceMerge(Math.max(1, writer.getReader().segments.length));
  }
  const reader = writer.commit();
  updateBlocks(db, engine, dimensions, dirty);
  const rows: Readonly<{ id: I; text: string }>[] = [];
  const ids = new Map<string | bigint, number>(),
    positions = new Map<string, number>();
  const keys: string[] = [];
  for (const row of db
    .prepare(`SELECT key, document FROM search_documents ORDER BY (slot-1)/${blockSize}, key`)
    .iterate()) {
    const { id, text } = deserialize(row.document as Uint8Array) as Indexed<I>;
    positions.set(String(row.key), rows.length);
    keys.push(String(row.key));
    ids.set(identity(id), rows.length);
    rows.push(Object.freeze({ id, text }));
  }
  check(reader.numDocs === rows.length, 'Lexical count mismatch');
  const vectors = vectorReader(db, engine, dimensions, keys);
  return {
    index: hybridReader(rows, ids, dimensions, version, reader, vectors, positions),
    indexed,
    deleted,
    vectorBlocks: dirty.size,
  };
}

// Holding an open reader keeps idle polls cheap. A fresh commit UUID also
// guards against a checkpoint file being restored or replaced between polls.
const readers = new WeakMap<object, { generation: string; index: WeakRef<HybridIndex> }>();

type Saved = ReturnType<StatementSync['get']>;

function configuration<Row extends SearchChange, Cursor>(
  source: ChangeSource<Row, Cursor>,
  checkpoint: string,
  revision: string,
) {
  check(
    typeof source.id === 'string' && source.id.trim() && typeof source.snapshot === 'function',
    'Expected a versioned change feed',
  );
  check(
    typeof revision === 'string' && revision.trim() && checkpoint.trim(),
    'Provide a checkpoint and revision',
  );
  return JSON.stringify([source.id, revision]);
}

async function readBatch<Row extends SearchChange, Cursor>(source: ChangeSource<Row, Cursor>, before: Saved) {
  const cursor = before ? (deserialize(before.cursor as Uint8Array) as Cursor) : undefined;
  if (before) {
    check(source.snapshot(cursor!) === before.snapshot, 'Saved snapshot identity changed');
  }
  const batch = await source.read(structuredClone(cursor));
  check(batch.cursor !== undefined, 'Expected a source cursor');
  const version = source.snapshot(batch.cursor);
  check(
    typeof version === 'string' &&
      snapshot(version) &&
      !version.includes('\0') &&
      !/\p{Surrogate}/u.test(version),
    'Expected a source snapshot',
  );
  check(
    !before || version !== before.snapshot || !batch.rows.length,
    'Changes require a new source snapshot',
  );
  const idle = before && version === before.snapshot && isDeepStrictEqual(batch.cursor, cursor);
  return { batch, version, idle };
}

function reuse<I extends Id>(
  source: object,
  generation: string,
  current: StatementSync,
  hasMore: boolean,
): SyncedIndex<I> | undefined {
  const priorReader = readers.get(source);
  if (priorReader?.generation === generation) {
    const index = priorReader.index.deref() as HybridIndex<I> | undefined;
    if (index && current.get()?.generation === generation) {
      const result = Object.freeze({
        ...index,
        hasMore,
        stats: Object.freeze({
          read: 0,
          indexed: 0,
          deleted: 0,
          embedded: 0,
          vectorBlocks: 0,
        }),
      });
      readers.set(source, { generation: priorReader.generation, index: new WeakRef(result) });
      return result;
    }
  }
  return undefined;
}

async function prepare<Row extends SearchChange, Cursor, I extends Id>(
  db: DatabaseSync,
  options: SyncOptions<Row, Cursor, I>,
  rows: readonly Row[],
  before: Saved,
) {
  const { text, vector, vectorKey } = options;
  const identify = options.id ?? ((row: Row) => (row as Row & { id: I }).id);
  const previousVersion = before?.last_version == null ? undefined : BigInt(String(before.last_version));
  let lastVersion = previousVersion;
  for (const row of rows) {
    check(
      typeof row._commit_version === 'bigint' &&
        row._commit_version >= 0n &&
        (previousVersion === undefined || row._commit_version > previousVersion) &&
        (lastVersion === undefined || row._commit_version >= lastVersion),
      'Expected complete commits in increasing order',
    );
    lastVersion = row._commit_version;
  }
  let dimensions = Number(before?.dimensions ?? 0),
    embedded = 0;
  const lookup = db.prepare('SELECT slot,document,vector FROM search_documents WHERE key=?');
  const writes: Write<I>[] = [];
  // Embedding callbacks run outside the write transaction. The generation
  // check below prevents a slow worker from overwriting a newer snapshot.
  for (const [key, { row, id }] of latest(rows, identify)) {
    const old = lookup.get(key);
    const change: Write<I> = { key };
    if (old) {
      change.previous = Number(old.slot);
    }
    if (row._change_type === 'delete') {
      if (old) {
        writes.push(change);
      }
      continue;
    }
    const body = text(row);
    const input = vectorKey ? vectorKey(row) : body;
    check(typeof body === 'string' && typeof input === 'string', 'Expected string text and vector key');
    const prior = old && (deserialize(old.document as Uint8Array) as Indexed<I>);
    if (prior && prior.vectorKey === input) {
      if (prior.text === body && prior.id === id) {
        continue;
      }
      change.vector = old!.vector as Uint8Array;
    } else {
      const values = await vector(row);
      if (!dimensions) {
        dimensions = integer(values.length, 'dimensions', 1);
      }
      validateVector(values, dimensions);
      change.vector = new Uint8Array(Float32Array.from(values).buffer);
      embedded++;
    }
    change.document = { id, text: body, vectorKey: input };
    writes.push(change);
  }
  return { writes, dimensions, embedded, lastVersion };
}

export async function syncIndex<Row extends SearchChange, Cursor, I extends Id>(
  options: SyncOptions<Row, Cursor, I>,
): Promise<SyncedIndex<I>> {
  const { source, checkpoint, revision = '1' } = options;
  const config = configuration(source, checkpoint, revision);
  const engine = await engines();
  const db = new DatabaseSync(checkpoint);
  try {
    initialize(db);
    const current = db.prepare('SELECT * FROM search_state WHERE id=1');
    const before = current.get();
    check(!before || before.config === config, 'Source or revision changed. Use a fresh checkpoint');
    const { batch, version, idle } = await readBatch(source, before);
    if (idle) {
      const cached = reuse<I>(source, String(before!.generation), current, batch.hasMore === true);
      if (cached) {
        return cached;
      }
    }
    const { writes, dimensions, embedded, lastVersion } = await prepare(db, options, batch.rows, before);
    db.exec('BEGIN IMMEDIATE');
    try {
      check(
        current.get()?.generation === before?.generation,
        'Concurrent sync committed. Retry against the latest snapshot',
      );
      const { index, ...stats } = publish(db, engine, writes, dimensions, version);
      const generation = idle ? String(before!.generation) : randomUUID();
      if (!idle) {
        db.prepare('INSERT OR REPLACE INTO search_state VALUES (1,?,?,?,?,?,?)').run(
          generation,
          config,
          serialize(batch.cursor),
          version,
          dimensions,
          lastVersion?.toString() ?? null,
        );
      }
      const result = Object.freeze({
        ...index,
        hasMore: batch.hasMore === true,
        stats: Object.freeze({ ...stats, read: batch.rows.length, embedded }),
      });
      db.exec('COMMIT');
      readers.set(source, { generation, index: new WeakRef(result) });
      return result;
    } catch (error) {
      db.exec('ROLLBACK');
      throw error;
    }
  } finally {
    db.close();
  }
}
