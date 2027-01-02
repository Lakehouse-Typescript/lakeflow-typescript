import type { DatabaseSync } from 'node:sqlite';
import type { CosineIndex, Reader } from './local.js';
import { check } from './validate.js';

interface DirectoryData {
  manifest: Uint8Array;
  segments: ReadonlyMap<number, Uint8Array>;
}

interface SegmentReader extends Reader {
  readonly segments: readonly unknown[];
  readonly numDocs: number;
}
interface SegmentWriter {
  addDocument(doc: { id: string; body: string }): void;
  deleteDocument(id: string): boolean;
  getReader(): SegmentReader;
  forceMerge(count: number): void;
  commit(): SegmentReader;
}

interface Flat extends CosineIndex {
  readonly ntotal: number;
  readonly d: number;
  serialize(): Uint8Array;
}
export interface Engines {
  IndexWriter: {
    open(store: ReturnType<typeof directory>, options: { defaultField: string }): SegmentWriter;
  };
  IndexFlatCosine: new (d: number) => Flat;
  deserializeIndex(bytes: Uint8Array): Flat;
}
export async function engines(): Promise<Engines> {
  const lucene = 'lucene-typescript',
    faiss = 'faiss-typescript';
  const [{ IndexWriter }, { IndexFlatCosine, deserializeIndex }] = await Promise.all([
    import(lucene),
    import(faiss),
  ]);
  return { IndexWriter, IndexFlatCosine, deserializeIndex };
}

// Lucene assigns a fresh, increasing ID to each immutable segment. Only changed
// segments and the manifest are written within the caller's SQLite transaction.
export function directory(db: DatabaseSync) {
  const known = new Set<number>();
  let generation = 0;
  return {
    read(): DirectoryData | undefined {
      const row = db.prepare('SELECT generation, manifest FROM search_lexical WHERE id=1').get();
      if (!row) {
        return;
      }
      generation = Number(row.generation);
      const segments = new Map<number, Uint8Array>();
      for (const part of db.prepare('SELECT id, bytes FROM search_segments').iterate()) {
        known.add(Number(part.id));
        segments.set(Number(part.id), part.bytes as Uint8Array);
      }
      return { manifest: row.manifest as Uint8Array, segments };
    },
    publish(expected: number, data: DirectoryData) {
      check(expected === generation, 'Lexical generation changed');
      const add = db.prepare('INSERT INTO search_segments VALUES (?,?)');
      const remove = db.prepare('DELETE FROM search_segments WHERE id=?');
      for (const [id, bytes] of data.segments) {
        if (!known.has(id)) {
          add.run(id, bytes);
        }
      }
      for (const id of known) {
        if (!data.segments.has(id)) {
          remove.run(id);
        }
      }
      db.prepare('INSERT OR REPLACE INTO search_lexical VALUES (1,?,?)').run(generation + 1, data.manifest);
    },
  };
}

export const blockSize = 512;
export const blockOf = (slot: number) => Math.floor((slot - 1) / blockSize);

export function updateBlocks(db: DatabaseSync, engine: Engines, dimensions: number, dirty: Set<number>) {
  const read = db.prepare('SELECT vector FROM search_documents WHERE slot BETWEEN ? AND ? ORDER BY key');
  const put = db.prepare('INSERT OR REPLACE INTO search_vectors VALUES (?,?)');
  const drop = db.prepare('DELETE FROM search_vectors WHERE block=?');
  for (const block of dirty) {
    const rows = read.all(block * blockSize + 1, (block + 1) * blockSize);
    if (!rows.length) {
      drop.run(block);
      continue;
    }
    const matrix = new Float32Array(rows.length * dimensions);
    for (let i = 0; i < rows.length; i++) {
      const bytes = rows[i]!.vector as Uint8Array;
      check(bytes.byteLength === dimensions * 4, 'Invalid stored vector');
      new Uint8Array(matrix.buffer).set(bytes, i * dimensions * 4);
    }
    const index = new engine.IndexFlatCosine(dimensions);
    index.add(matrix);
    put.run(block, index.serialize());
  }
}

/** The top k of a union is contained in the union of each partition's top k.
 * Each block is sorted by ID, with the same tie break across blocks. */
export function vectorReader(
  db: DatabaseSync,
  engine: Engines,
  dimensions: number,
  keys: readonly string[],
): Pick<CosineIndex, 'search'> {
  const blocks: Flat[] = [];
  let count = 0;
  for (const { bytes } of db.prepare('SELECT bytes FROM search_vectors ORDER BY block').iterate()) {
    const part = engine.deserializeIndex(bytes as Uint8Array);
    check(part.d === dimensions, 'Vector dimension mismatch');
    count += part.ntotal;
    blocks.push(part);
  }
  check(count === keys.length, 'Vector count mismatch');
  return {
    search(query, k, { filter }) {
      let labels = new Float64Array(k).fill(-1),
        distances = new Float64Array(k).fill(-Infinity);
      let offset = 0;
      for (const part of blocks) {
        const next = part.search(
          query,
          Math.min(part.ntotal, k),
          filter ? { filter: (i) => filter(offset + i) } : {},
        );
        const merged = new Float64Array(k).fill(-1),
          scores = new Float64Array(k).fill(-Infinity);
        let a = 0,
          b = 0;
        for (let i = 0; i < k; i++) {
          if (
            b < next.labels.length &&
            next.labels[b] !== -1 &&
            (labels[a] === -1 ||
              next.distances[b]! > distances[a]! ||
              (next.distances[b] === distances[a] && keys[offset + next.labels[b]!]! < keys[labels[a]!]!))
          ) {
            merged[i] = offset + next.labels[b]!;
            scores[i] = next.distances[b++]!;
          } else {
            merged[i] = labels[a]!;
            scores[i] = distances[a++]!;
          }
        }
        labels = merged;
        distances = scores;
        offset += part.ntotal;
      }
      return { labels, distances };
    },
  };
}
