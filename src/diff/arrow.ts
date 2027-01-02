import type { Row } from './types.js';

export interface BatchSchema {
  readonly fields: readonly { readonly name: string }[];
}
export interface BatchColumn {
  readonly length: number;
  get(index: number): unknown;
}
export interface RecordBatchLike {
  readonly schema: BatchSchema;
  readonly numRows: number;
  readonly columns?: readonly BatchColumn[];
  getChildAt?(position: number): BatchColumn | null;
}

export type BatchSeries = Iterable<RecordBatchLike> | AsyncIterable<RecordBatchLike>;
export type BatchInput =
  | RecordBatchLike
  | (BatchSeries & { readonly schema?: BatchSchema })
  | { readonly schema?: BatchSchema; readonly batches: BatchSeries; readonly numRows?: number };

function names(schema: BatchSchema): string[] {
  const fields = schema.fields.map((field) => field.name);
  if (fields.some((field) => typeof field !== 'string') || new Set(fields).size !== fields.length) {
    throw new TypeError('Expected distinct Arrow field names');
  }
  return fields;
}

/** Read a single batch, a table, an ADBC BatchReader or an iterable of batches. */
export async function* rowsFromBatches(
  input: BatchInput,
  options: { readonly signal?: AbortSignal } = {},
): AsyncGenerator<Row> {
  const { signal } = options;
  const table = 'batches' in input;
  const source = table ? input.batches : 'numRows' in input ? [input] : input;
  let fields: string[] | undefined;
  let seen = 0;
  // Validate stream metadata inside the loop so for-await can close the driver on error.
  for await (const batch of source) {
    signal?.throwIfAborted();
    const actual = names(batch.schema);
    fields ??= input.schema ? names(input.schema) : actual;
    if (actual.length !== fields.length || actual.some((name, i) => name !== fields![i])) {
      throw new TypeError('Arrow field order changed across batches');
    }
    if (!Number.isSafeInteger(batch.numRows) || batch.numRows < 0) {
      throw new RangeError('Invalid Arrow row count');
    }
    const columns = batch.columns ?? fields.map((_, i) => batch.getChildAt?.(i));
    if (
      columns.length !== fields.length ||
      columns.some((c) => !c || c.length !== batch.numRows || typeof c.get !== 'function')
    ) {
      throw new TypeError('Arrow columns disagree with the record batch');
    }
    for (let i = 0; i < batch.numRows; i++) {
      signal?.throwIfAborted();
      const pairs = fields.map((field, j) => [field, columns[j]!.get(i)]);
      yield Object.fromEntries(pairs);
      seen++;
    }
  }
  if (!fields && input.schema) {
    names(input.schema);
  }
  if (table && input.numRows !== undefined && seen !== input.numRows) {
    throw new RangeError('Arrow table row count mismatch');
  }
  signal?.throwIfAborted();
}
