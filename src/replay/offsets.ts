import type { ReplayPlan } from './plan.js';

export interface ReplayOffset {
  readonly partition: number;
  readonly from: bigint;
  /** Exclusive next offset for the checkpoint. */
  readonly to: bigint;
}

export interface ReplayOffsetOptions<T> {
  /** Choose a log partition for each event. Defaults to partition zero. */
  readonly partition?: (event: T, index: number) => number;
  /** Bootstrap offsets by partition. Unspecified partitions begin at zero. */
  readonly start?: ReadonlyMap<number, bigint>;
}

function checkPartition(partition: number): void {
  if (!Number.isSafeInteger(partition) || partition < 0) {
    throw new RangeError('Expected a nonnegative integer partition');
  }
}

/** Assign one log position per source index, in scheduled first-delivery order. */
export function replayOffsets<T>(
  plan: ReplayPlan<T>,
  options: ReplayOffsetOptions<T> = {},
): readonly ReplayOffset[] {
  const next = new Map(options.start);
  for (const [partition, offset] of next) {
    checkPartition(partition);
    if (typeof offset !== 'bigint' || offset < 0n) {
      throw new RangeError('Expected a nonnegative bigint offset');
    }
  }
  const ranges = new Array<ReplayOffset>(plan.events.length);
  let assigned = 0;
  for (const step of plan.steps) {
    if (step.type !== 'write' || step.kind !== 'initial') {
      continue;
    }
    const { index } = step;
    if (!Number.isSafeInteger(index) || index < 0 || index >= ranges.length || ranges[index]) {
      throw new TypeError('Expected one initial write per source index');
    }
    const partition = options.partition === undefined ? 0 : options.partition(plan.events[index]!, index);
    checkPartition(partition);
    const from = next.get(partition) ?? 0n;
    const to = from + 1n;
    ranges[index] = Object.freeze({ partition, from, to });
    next.set(partition, to);
    assigned++;
  }
  if (assigned !== ranges.length) {
    throw new TypeError('Expected one initial write per source index');
  }
  return Object.freeze(ranges);
}
