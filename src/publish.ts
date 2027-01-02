import { batchDigest } from './digest.js';
import type { State } from './checkpoint.js';
import type { OffsetRange } from './checkpoints/types.js';

/** The checkpoint writer methods used by a single LakeFlow stream. */
export interface PublicationWriter<Delivery> {
  snapshot(): Promise<{
    readonly source: string;
    readonly offsets: ReadonlyMap<number, bigint>;
    readonly pending: { readonly ranges: readonly OffsetRange[] } | null;
  }>;
  run(
    batch: { id: string; digest: string; ranges: readonly OffsetRange[] },
    deliver: (delivery: Delivery) => string | PromiseLike<string>,
  ): Promise<unknown>;
}

export function publicationId(pipeline: string, source: string, state: State) {
  if (!state.incarnation) {
    throw new Error('Run the pipeline once to initialize publication identity');
  }
  return JSON.stringify([
    'lakeflow',
    pipeline,
    source,
    state.incarnation,
    state.definitions.get('dataset:' + source),
  ]);
}

export function publicationProgress(
  length: number,
  offsets: ReadonlyMap<number, bigint>,
  pending: { readonly ranges: readonly OffsetRange[] } | null,
) {
  const offset = offsets.get(0) ?? 0n;
  if (offset < 0n || offset > BigInt(length) || [...offsets.keys()].some((partition) => partition !== 0)) {
    throw new Error('Expected one publication position within the stream');
  }
  const range = pending?.ranges[0];
  if (
    pending &&
    (!range ||
      pending.ranges.length !== 1 ||
      range.partition !== 0 ||
      range.from !== offset ||
      range.to <= offset ||
      range.to > BigInt(length))
  ) {
    throw new Error('Invalid pending publication range');
  }

  return { offset, range };
}

export async function publishRows<T extends object, D>(
  pipeline: string,
  name: string,
  state: State,
  writer: PublicationWriter<D>,
  write: (rows: readonly T[], delivery: D) => string | PromiseLike<string>,
  size: number,
) {
  const { source, offsets, pending } = await writer.snapshot();
  if (source !== publicationId(pipeline, name, state)) {
    throw new Error('Publication source changed. Open a writer for this stream generation.');
  }
  const length = state.tables.size(name);
  const { offset, range } = publicationProgress(length, offsets, pending);
  // The writer is the sole delivery cursor. Finish its pending intent first,
  // even after another update appended rows or the caller changed batch size.
  let start = Number(offset);
  while (start < length) {
    const end = range && start === Number(offset) ? Number(range.to) : Math.min(length, start + size);
    const rows = state.tables.slice(name, start, end) as T[];
    const digest = batchDigest(rows);
    await writer.run(
      {
        id: JSON.stringify([start, end]),
        digest,
        ranges: [{ partition: 0, from: BigInt(start), to: BigInt(end) }],
      },
      (delivery) => write(structuredClone(rows), delivery),
    );
    start = end;
  }
  return length - Number(offset);
}
