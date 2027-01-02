import type { Retriever } from './search.js';
import type { Hit, Page, Snapshot } from './types.js';
import { check, integer, snapshot, visible } from './validate.js';

type Vector = readonly number[] | Float32Array | Float64Array;
type Metric = 'l2' | 'ip' | 'cosine';
interface Batch {
  readonly numRows: number;
  getChild(name: string): { get(index: number): unknown } | null;
}

interface Dataset<B extends Batch> {
  readonly version: bigint;
  readonly schema: readonly { id: number; name: string; parentId: number; logicalType: string }[];
  scanBatchesWithRowIndices(
    fieldIds: readonly number[],
    options: { batchSize?: number; signal?: AbortSignal },
  ): AsyncIterable<{ batch: B; rowIndices: readonly bigint[] }>;
  take(
    indices: readonly bigint[],
    fieldIds: readonly number[],
    options: { signal?: AbortSignal },
  ): Promise<B>;
}
interface Vectors<B> {
  readonly ntotal: number;
  addArrow(batch: B, columns: { id: string; vector: string; nulls: 'skip' }): unknown;
  search(
    query: Vector,
    k: number,
    options: { filter?: (id: bigint) => boolean },
  ): {
    readonly distances: Float64Array;
    readonly labels: BigInt64Array;
    readonly valid: Uint8Array;
  };
}
export interface LanceIndexOptions<B> {
  readonly id: string;
  readonly vector: string;
  readonly metric?: Metric;
  /** Shared ranking token. Defaults to the opened Lance version. */
  readonly snapshot?: Snapshot;
  readonly batchSize?: number;
  readonly signal?: AbortSignal;
  /** Optional statically imported constructor for browser bundlers. */
  readonly IndexFlat64?: new (dimensions: number, metric: Metric) => Vectors<B>;
}

export interface LanceIndex<B> {
  readonly snapshot: Snapshot;
  /** Total live documents, including rows with a missing embedding. */
  readonly size: number;
  readonly vectors: number;
  readonly dimensions: number;
  retriever(
    query: Vector,
    options?: { name?: string; weight?: number; filter?: (id: bigint) => boolean },
  ): Retriever<bigint>;
  /** Read projected fields in fused rank order from this same version. */
  take(
    page: Pick<Page<bigint>, 'snapshot' | 'hits'>,
    columns: readonly string[],
    options?: { signal?: AbortSignal },
  ): Promise<B>;
}

function field(schema: Dataset<Batch>['schema'], name: string) {
  const found = schema.filter((f) => f.parentId === -1 && f.name === name);
  check(found.length === 1, 'Expected one top-level Lance field named ' + name);
  return found[0]!;
}

/** Index one Lance snapshot from projected Arrow batches. Hydrate only the final page. */
export async function buildLanceIndex<B extends Batch>(
  dataset: Dataset<B>,
  options: LanceIndexOptions<NoInfer<B>>,
): Promise<LanceIndex<B>> {
  const { id, vector, metric = 'l2', signal, batchSize } = options;
  signal?.throwIfAborted();
  const version = dataset.version;
  const token = snapshot(options.snapshot === undefined ? version : options.snapshot);
  const schema = dataset.schema;
  const key = field(schema, id),
    embedding = field(schema, vector);
  check(key.logicalType === 'int64', 'Expected a signed int64 Lance ID');
  const type = /^fixed_size_list:(?:float16|halffloat|float|float32|double|float64):(\d+)$/.exec(
    embedding.logicalType,
  );
  check(type, 'Expected a fixed-size Lance floating-point vector');
  const dimensions = integer(Number(type[1]), 'dimensions', 1);
  const peer = 'faiss-typescript';
  const Index = options.IndexFlat64 ?? (await import(peer)).IndexFlat64;
  check(typeof Index === 'function', 'Install faiss-typescript with IndexFlat64 support');
  const index: Vectors<B> = new Index(dimensions, metric);
  check(typeof index.addArrow === 'function', 'Install faiss-typescript with addArrow support');
  const positions = new Map<bigint, bigint>();
  const scan = {
    ...(signal && { signal }),
    ...(batchSize !== undefined && { batchSize: integer(batchSize, 'batchSize', 1) }),
  };
  signal?.throwIfAborted();
  for await (const { batch, rowIndices } of dataset.scanBatchesWithRowIndices([key.id, embedding.id], scan)) {
    signal?.throwIfAborted();
    const ids = batch.getChild(id);
    check(ids && rowIndices.length === batch.numRows, 'Invalid Lance ID projection');
    for (let i = 0; i < batch.numRows; i++) {
      const label = ids.get(i);
      check(
        typeof label === 'bigint' && BigInt.asIntN(64, label) === label,
        'Expected a signed int64 Lance ID',
      );
      const row = rowIndices[i];
      check(typeof row === 'bigint' && row >= 0n, 'Expected a visible Lance row position');
      if (positions.has(label)) {
        throw new TypeError('Duplicate Lance ID ' + label);
      }
      positions.set(label, row);
    }
    index.addArrow(batch, { id, vector, nulls: 'skip' });
  }
  signal?.throwIfAborted();
  function confirm(requested: Snapshot) {
    check(dataset.version === version && requested === token, 'Lance snapshot mismatch');
  }
  confirm(token);
  return {
    snapshot: token,
    size: positions.size,
    vectors: index.ntotal,
    dimensions,
    retriever(query, { name = 'vector', weight, filter } = {}) {
      check(query.length === dimensions, 'Expected one query vector of dimension ' + dimensions);
      const values = new Float32Array(dimensions);
      for (let i = 0; i < dimensions; i++) {
        const value = query[i]!;
        check(
          Number.isFinite(value) && Number.isFinite(Math.fround(value)),
          'Expected finite Float32 coordinates',
        );
        values[i] = value;
      }
      return {
        name,
        ...(weight !== undefined && { weight }),
        order: metric === 'l2' ? 'asc' : 'desc',
        search({ snapshot: requested, limit, signal: stop }) {
          stop.throwIfAborted();
          confirm(requested);
          const hits: Hit<bigint>[] = [];
          const k = Math.min(integer(limit, 'limit'), index.ntotal);
          if (k) {
            const result = index.search(
              values,
              k,
              filter ? { filter: (label) => visible(filter, label) } : {},
            );
            stop.throwIfAborted();
            for (let i = 0; i < k; i++) {
              // -1n is a valid signed document ID. Only the validity mask marks padding.
              if (result.valid[i]) {
                hits.push({ id: result.labels[i]!, score: result.distances[i]! });
              }
            }
          }
          confirm(requested);
          return { hits, snapshot: token };
        },
      };
    },
    async take(page, columns, { signal: stop } = {}) {
      stop?.throwIfAborted();
      confirm(page.snapshot);
      const rows = page.hits.map((hit) => {
        const row = positions.get(hit.id);
        check(row !== undefined, 'Unknown Lance ID ' + hit.id);
        return row;
      });
      const fields = columns.map((name) => field(schema, name).id);
      const result = await dataset.take(rows, fields, stop ? { signal: stop } : {});
      stop?.throwIfAborted();
      confirm(page.snapshot);
      return result;
    },
  };
}
