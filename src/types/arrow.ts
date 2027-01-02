import {
  decimal,
  field,
  recordBatchFromArrays,
  schema,
  Table,
  timestamp,
  schemaEquals,
  type DataType,
  type RecordBatch,
  type Schema,
} from 'arrow-typescript';
import { checkFormat, type Format } from './formats.js';
import { contractColumns, defineRecord, type Column, type Kind, type RecordOf, type Row } from './index.js';

function arrowType(type: Kind): DataType {
  if (type === 'bytes') {
    return 'binary';
  }
  if (type === 'string') {
    return 'utf8';
  }
  if (typeof type === 'string') {
    return type;
  }
  if (type.kind === 'timestamp') {
    return timestamp(type.unit, 'UTC');
  }
  return decimal(type.precision, type.scale, type.precision > 38 ? 256 : 128);
}

/** Share the same physical decimal coefficient and timestamp units on either side of IPC. */
export function arrowRecord<const C extends readonly Column[]>(columns: C) {
  const record = defineRecord(columns);
  const layout = schema(record.columns.map((c) => field(c.name, arrowType(c.type), c.nullable ?? false)));
  return withLayout<C>(record, layout);
}

/** Keep the contract version and field IDs carried by toArrow(contract) through Arrow IPC. */
export function arrowContract(projection: Schema) {
  const layout = structuredClone(schema(projection.fields, projection.metadata));
  return withLayout<Column[]>(defineRecord(contractColumns(layout)), layout);
}

function withLayout<C extends readonly Column[]>(record: ReturnType<typeof defineRecord<C>>, layout: Schema) {
  // Collect columns directly so a batch never needs a second array of decoded rows.
  function builder() {
    const columns = Object.fromEntries(record.columns.map(({ name }) => [name, [] as unknown[]]));
    let size = 0;
    function append(row: RecordOf<C>) {
      const decoded: Row = record.decode(row, 'native');
      for (const { name } of record.columns) {
        const value = decoded[name];
        // A streaming decoder can overwrite its byte buffer on the very next read.
        columns[name]!.push(value instanceof Uint8Array ? Uint8Array.from(value) : value);
      }
      return ++size;
    }
    function flush() {
      const batch = recordBatchFromArrays(columns, layout);
      for (const values of Object.values(columns)) {
        values.length = 0;
      }
      size = 0;
      return batch;
    }
    return {
      append,
      flush,
      get size() {
        return size;
      },
    };
  }

  function table(rows: Iterable<RecordOf<C>>) {
    const buffer = builder();
    for (const row of rows) {
      buffer.append(row);
    }
    return new Table(layout, [buffer.flush()]);
  }

  function* syncBatches(rows: Iterable<RecordOf<C>>, size: number) {
    const buffer = builder();
    for (const row of rows) {
      if (buffer.append(row) === size) {
        yield buffer.flush();
      }
    }
    if (buffer.size) {
      yield buffer.flush();
    }
  }

  async function* asyncBatches(rows: AsyncIterable<RecordOf<C>>, size: number) {
    const buffer = builder();
    for await (const row of rows) {
      if (buffer.append(row) === size) {
        yield buffer.flush();
      }
    }
    if (buffer.size) {
      yield buffer.flush();
    }
  }

  /** Yield up to batchSize validated rows at a time, without reading ahead. */
  function batches(rows: Iterable<RecordOf<C>>, batchSize?: number): Generator<RecordBatch>;
  function batches(rows: AsyncIterable<RecordOf<C>>, batchSize?: number): AsyncGenerator<RecordBatch>;
  function batches(
    rows: Iterable<RecordOf<C>> | AsyncIterable<RecordOf<C>>,
    batchSize?: number,
  ): Generator<RecordBatch> | AsyncGenerator<RecordBatch>;
  function batches(rows: Iterable<RecordOf<C>> | AsyncIterable<RecordOf<C>>, batchSize = 4096) {
    if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > 0x7fffffff) {
      throw new RangeError('Expected an Arrow batch size from 1 to 2147483647');
    }
    return Symbol.iterator in rows ? syncBatches(rows, batchSize) : asyncBatches(rows, batchSize);
  }

  /** Stream wire records straight from Arrow with one conversion per field. */
  function* encodeRows(input: Table | RecordBatch, to: Format = 'json'): Generator<Record<string, unknown>> {
    checkFormat(to);
    if (!schemaEquals(input.schema, layout)) {
      throw new TypeError('Incompatible Arrow schema');
    }
    for (const row of input) {
      yield record.transcode(row as Row, 'native', to);
    }
  }
  function rows(input: Table | RecordBatch) {
    return encodeRows(input, 'native') as Generator<RecordOf<C>>;
  }
  return { ...record, schema: layout, table, batches, rows, encodeRows };
}
