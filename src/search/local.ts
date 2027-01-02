import { fuse } from './fusion.js';
import type { FusionOptions, Hit, Id, Page, Ranking, Snapshot } from './types.js';
import { check, identity, integer, snapshot, candidateDepth, visible as allowed } from './validate.js';

export type Vector = readonly number[] | Float32Array | Float64Array;
export interface Document<I extends Id = Id> {
  readonly id: I;
  readonly text: string;
  readonly vector: Vector;
}
export interface Query {
  readonly text?: string;
  readonly vector?: Vector;
}
export interface LocalOptions<I extends Id = Id> extends FusionOptions<I> {
  readonly candidates?: number;
  readonly lexicalWeight?: number;
  readonly vectorWeight?: number;
}
export interface HybridIndex<I extends Id = Id> {
  readonly snapshot: Snapshot;
  readonly size: number;
  readonly dimensions: number;
  search(query: Query, options?: LocalOptions<I>): Page<I>;
  get(id: Id): Pick<Document<I>, 'id' | 'text'> | undefined;
}

interface Match {
  readonly id: string;
  readonly score: number;
  readonly docId: number;
}
export interface Reader {
  search(
    query: string,
    options: { limit: number; after?: Match; tieBreak?: 'id' },
  ): { readonly hits: readonly Match[] };
}
interface Writer {
  addDocument(doc: { id: string; body: string }): void;
  commit(): Reader;
  close(): void;
}
export interface CosineIndex {
  add(vectors: Float32Array): unknown;
  search(
    vector: Vector,
    k: number,
    options: { filter?: (ordinal: number) => boolean },
  ): { labels: Float64Array; distances: Float64Array };
}
export interface Engines {
  IndexWriter: new (options: { defaultField: string }) => Writer;
  IndexFlatCosine: new (d: number) => CosineIndex;
}
async function load(): Promise<Engines> {
  const lucene = 'lucene-typescript',
    faiss = 'faiss-typescript';
  const [{ IndexWriter }, { IndexFlatCosine }] = await Promise.all([import(lucene), import(faiss)]);
  return { IndexWriter, IndexFlatCosine } as Engines;
}
export function validateVector(v: Vector, dimensions: number) {
  check(
    (Array.isArray(v) || v instanceof Float32Array || v instanceof Float64Array) && v.length === dimensions,
    'Vector dimensions must match',
  );
  let nonzero = false;
  for (const x of v) {
    check(Number.isFinite(x) && Number.isFinite(Math.fround(x)), 'A vector needs finite Float32 components');
    if (Math.fround(x) !== 0) {
      nonzero = true;
    }
  }
  check(nonzero, 'Cosine similarity needs a nonzero vector');
}

/** Freeze lexical and vector inputs together. Dense ordinals stay private to the two engines. */
export async function buildHybridIndex<I extends Id = Id>(
  documents: readonly Document<I>[],
  options: { snapshot: Snapshot; engines?: Engines },
): Promise<HybridIndex<I>> {
  const version = snapshot(options.snapshot);
  const dimensions = integer(documents[0]?.vector.length ?? 0, 'dimensions', 1);
  const ids = new Map<bigint | string, number>();
  const sample = new Float32Array(dimensions * documents.length);
  const rows = Array.from(documents, ({ id, text, vector }, i) => {
    const key = identity(id);
    check(!ids.has(key), 'Duplicate document ID');
    check(typeof text === 'string', 'Expected document text');
    validateVector(vector, dimensions);
    sample.set(vector, i * dimensions);
    ids.set(key, i);
    return Object.freeze({ id, text });
  });
  const { IndexWriter, IndexFlatCosine } = options.engines ?? (await load());
  const writer = new IndexWriter({ defaultField: 'body' });
  const vectors = new IndexFlatCosine(dimensions);
  let reader: Reader;
  try {
    for (let i = 0; i < rows.length; i++) {
      writer.addDocument({ id: String(i), body: rows[i]!.text });
    }
    vectors.add(sample);
    reader = writer.commit();
  } finally {
    writer.close();
  }
  return hybridReader(rows, ids, dimensions, version, reader, vectors);
}

/** @internal */
export function hybridReader<I extends Id>(
  rows: readonly Pick<Document<I>, 'id' | 'text'>[],
  ids: ReadonlyMap<bigint | string, number>,
  dimensions: number,
  version: Snapshot,
  reader: Reader,
  vectors: Pick<CosineIndex, 'search'>,
  positions?: ReadonlyMap<string, number>,
): HybridIndex<I> {
  function search(query: Query, options: LocalOptions<I> = {}): Page<I> {
    const { filter, lexicalWeight = 1, vectorWeight = 1, ...settings } = options;
    const depth = candidateDepth(options);
    const n = Math.min(rows.length, depth);
    check(
      settings.snapshot === undefined || settings.snapshot === version,
      'Snapshot mismatch for local index',
    );
    check(query.vector !== undefined || query.text !== undefined, 'Provide a text or vector query');
    const visible = filter ? rows.map((row) => allowed(filter, row.id)) : undefined;
    const sources: Ranking<I>[] = [];
    if (query.text !== undefined) {
      check(typeof query.text === 'string' && query.text.trim().length > 0, 'Expected a nonempty text query');
      const hits: Hit<I>[] = [];
      let after: Match | undefined,
        limit = n;
      // Matching pages can contain only hidden rows. Keep reading until the window fills.
      while (hits.length < n) {
        const page: readonly Match[] = reader.search(query.text, {
          limit,
          ...(positions ? { tieBreak: 'id' } : {}),
          ...(after ? { after } : {}),
        }).hits;
        for (const hit of page) {
          const i = positions ? positions.get(hit.id) : Number(hit.id);
          check(i !== undefined, 'Unknown lexical index position');
          if (!visible || visible[i]) {
            hits.push({ id: rows[i]!.id, score: hit.score });
          }
          if (hits.length === n) {
            break;
          }
        }
        if (page.length < limit) {
          break;
        }
        after = page.at(-1);
        limit = Math.min(rows.length, limit * 2);
      }
      sources.push({ name: 'lexical', snapshot: version, weight: lexicalWeight, hits });
    }
    if (query.vector !== undefined) {
      validateVector(query.vector, dimensions || query.vector.length);
      const { labels, distances } = vectors.search(
        query.vector,
        n,
        visible ? { filter: (i) => visible[i] === true } : {},
      );
      const hits: Hit<I>[] = [];
      for (let j = 0; j < labels.length; j++) {
        const i = labels[j]!;
        if (i === -1) {
          continue;
        }
        hits.push({ id: rows[i]!.id, score: distances[j]! });
      }
      sources.push({ name: 'vector', snapshot: version, weight: vectorWeight, hits });
    }
    return fuse<I>(sources, settings);
  }
  return Object.freeze({
    snapshot: version,
    dimensions,
    size: rows.length,
    search,
    get: (id: Id) => rows[ids.get(identity(id)) ?? -1],
  });
}
