import { CheckpointError, name, requireInput, type OffsetRange } from './types.js';

export function checkPartition(value: number): void {
  requireInput(Number.isSafeInteger(value) && value >= 0, 'Expected a nonnegative partition number');
}

export function checkOffset(value: bigint): void {
  requireInput(typeof value === 'bigint' && value >= 0n, 'Expected a nonnegative bigint offset');
}

export interface KafkaPosition<T extends bigint | number | string = bigint | number | string> {
  readonly topic: string;
  readonly partition: number;
  readonly offset: T;
}

/** Convert an ordered per-partition delivery to half-open ranges. Accept contiguous offsets by default. */
export function kafkaRanges(
  records: Iterable<KafkaPosition>,
  options: { readonly allowGaps?: boolean; readonly start?: ReadonlyMap<number, bigint> } = {},
): OffsetRange[] {
  const { allowGaps = false } = options;
  requireInput(typeof allowGaps === 'boolean', 'Expected a boolean allowGaps option');
  const ranges = new Map<number, OffsetRange>();
  let topic: string | undefined;
  for (const record of records) {
    const { partition, offset } = record;
    name(record.topic, 'Topic');
    topic ??= record.topic;
    requireInput(topic === record.topic, 'Use one topic per source');
    checkPartition(partition);
    requireInput(
      typeof offset === 'bigint' ||
        (typeof offset === 'number' && Number.isSafeInteger(offset)) ||
        (typeof offset === 'string' && /^\d+$/.test(offset)),
      'Expected a lossless Kafka offset',
    );
    const current = BigInt(offset);
    checkOffset(current);
    const range = ranges.get(partition);
    // A writer snapshot is a complete cursor. Partitions it has yet to see start at zero.
    const expected =
      range?.to ?? (options.start === undefined ? current : (options.start.get(partition) ?? 0n));
    checkOffset(expected);
    if (current < expected || (!allowGaps && current !== expected)) {
      throw new CheckpointError(
        'GAP',
        'Expected offset ' + expected + ' in partition ' + partition + ', got ' + current,
      );
    }
    ranges.set(partition, { partition, from: range?.from ?? expected, to: current + 1n });
  }
  return [...ranges.values()].sort((a, b) => a.partition - b.partition);
}

export function kafkaOffsets(
  topic: string,
  offsets: ReadonlyMap<number, bigint>,
  format?: 'string',
): KafkaPosition<string>[];
export function kafkaOffsets(
  topic: string,
  offsets: ReadonlyMap<number, bigint>,
  format: 'bigint',
): KafkaPosition<bigint>[];
export function kafkaOffsets(
  topic: string,
  offsets: ReadonlyMap<number, bigint>,
  format: 'bigint' | 'string' = 'string',
): KafkaPosition[] {
  requireInput(format === 'string' || format === 'bigint', 'Choose a string or bigint offset');
  name(topic, 'Topic');
  return [...offsets]
    .sort(([a], [b]) => a - b)
    .map(([partition, offset]) => {
      checkPartition(partition);
      checkOffset(offset);
      return { topic, partition, offset: format === 'bigint' ? offset : String(offset) };
    });
}
