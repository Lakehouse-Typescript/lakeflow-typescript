import { createHash } from 'node:crypto';
import type { LatestModel } from './check.js';
import { replayOffsets, type ReplayOffset, type ReplayOffsetOptions } from './offsets.js';
import type { ReplayPlan, RestartStep, WriteStep } from './plan.js';
import {
  runReplay,
  type Awaitable,
  type ReplayAdapter,
  type ReplayReport,
  type RunOptions,
} from './runner.js';
import { canonical, capture } from './value.js';

export interface ReplayBatch {
  readonly id: string;
  readonly digest: string;
  readonly ranges: readonly ReplayOffset[];
}

/** Fields used when replaying a checkpoint delivery. */
export interface ReplayDelivery {
  readonly pipeline: string;
  readonly source: string;
  readonly sink: string;
  readonly token: string;
  readonly epoch: bigint;
  readonly batch: ReplayBatch;
}

export interface ReplayProgress {
  readonly pipeline: string;
  readonly source: string;
  readonly sinks: readonly string[];
  readonly offsets: ReadonlyMap<number, bigint>;
  readonly pending: (ReplayBatch & { readonly receipts: ReadonlyMap<string, string> }) | null;
}

export interface ReplayWriter {
  readonly epoch: bigint;
  snapshot(): Awaitable<ReplayProgress>;
  run(
    batch: ReplayBatch,
    deliver: (delivery: ReplayDelivery) => Promise<string>,
    options?: { readonly signal?: AbortSignal },
  ): Awaitable<unknown>;
}

export interface CheckpointAdapter<T> extends ReplayOffsetOptions<T> {
  /** Stable name and version of the destination mapping. */
  readonly version: string;
  /** Lose scheduled replies from this sink after publication and before the writer records its receipt. */
  readonly loseAckAt: string;
  /** Claim a writer for this source. On restart, first close the previous store. */
  open(source: string, restart?: RestartStep): Awaitable<ReplayWriter>;
  publish(
    row: T,
    delivery: ReplayDelivery,
    step: WriteStep,
  ): Awaitable<string | { readonly receipt: string }>;
  read: ReplayAdapter<T>['read'];
}

export interface CheckpointReport<T> extends ReplayReport<T> {
  /** A durable prefix omitted from the schedule on startup. */
  readonly skippedSteps: number;
  /** Calls to the destination, excluding receipts the writer already holds. */
  readonly publications: number;
}

function sourceId<T>(plan: ReplayPlan<T>, adapter: CheckpointAdapter<T>, ranges: readonly ReplayOffset[]) {
  const hash = createHash('sha256');
  hash.update(canonical([adapter.version, adapter.loseAckAt, plan.options]));
  for (const [index, row] of plan.events.entries()) {
    hash.update(canonical([row, ranges[index]]));
  }
  return 'lakereplay/1/' + hash.digest('hex');
}

// A single writer consumes the scheduled first deliveries in order. Verify the
// cursor is one prefix across all partitions, even after old receipts expire.
function resume(
  plan: ReplayPlan<unknown>,
  ranges: readonly ReplayOffset[],
  start: ReadonlyMap<number, bigint> | undefined,
  progress: ReplayProgress,
  sink: string,
): number {
  const positions = new Map(start);
  let next = plan.steps.length;
  for (const [i, step] of plan.steps.entries()) {
    if (step.type !== 'write' || step.kind !== 'initial') {
      continue;
    }
    const { partition, to } = ranges[step.index]!;
    if (to > (progress.offsets.get(partition) ?? 0n)) {
      next = i;
      break;
    }
    positions.set(partition, to);
  }
  for (const partition of new Set([...positions.keys(), ...progress.offsets.keys()])) {
    if ((positions.get(partition) ?? 0n) !== (progress.offsets.get(partition) ?? 0n)) {
      throw new Error('Checkpoint offsets must match a prefix of the replay schedule');
    }
  }
  if (progress.pending) {
    const first = plan.steps[next];
    if (first?.type !== 'write' || progress.pending.id !== 'event/' + first.index) {
      throw new Error('Expected the next replay event in the pending checkpoint');
    }
    // A crash during the retry can leave further sinks outstanding.
    if (first.loseAck && progress.pending.receipts.has(sink)) {
      next += plan.steps[next + 1]?.type === 'restart' ? 2 : 1;
    }
  }
  return next;
}

/** Run a plan with lost replies at the destination boundary and resume from the committed offsets. */
export async function runCheckpointReplay<T>(
  plan: ReplayPlan<T>,
  adapter: CheckpointAdapter<T>,
  model: LatestModel<T>,
  options: RunOptions = {},
): Promise<CheckpointReport<T>> {
  options.signal?.throwIfAborted();
  const { version, loseAckAt } = adapter;
  if (!version?.trim() || !loseAckAt?.trim()) {
    throw new TypeError('Supply a transformation version and a sink name');
  }
  const start = new Map(adapter.start);
  const input = { ...plan, events: plan.events.map((row) => capture(row)) };
  const partition = adapter.partition;
  const ranges = replayOffsets(input, {
    start,
    ...(partition && { partition: (row, index) => partition(capture(row), index) }),
  });
  const source = sourceId(input, adapter, ranges);
  const open = async (restart?: RestartStep) => {
    const writer = await adapter.open(source, restart);
    const progress = await writer.snapshot();
    if (progress.source !== source || !progress.sinks.includes(loseAckAt)) {
      throw new Error('Expected the replay source and selected sink in the checkpoint');
    }
    return { writer, progress };
  };
  let current = await open();
  const skippedSteps = resume(input, ranges, start, current.progress, loseAckAt);
  let publications = 0;
  const report = await runReplay(
    { ...input, steps: plan.steps.slice(skippedSteps) },
    {
      async apply(row, step) {
        const { index } = step;
        const batch = { id: 'event/' + index, digest: source, ranges: [ranges[index]!] };
        let lost: Error | undefined;
        try {
          await current.writer.run(
            batch,
            async (delivery) => {
              publications++;
              const result = await adapter.publish(capture(row), delivery, step);
              const receipt = typeof result === 'string' ? result : result.receipt;
              if (typeof receipt !== 'string' || !receipt.trim() || /[\0\uD800-\uDFFF]/u.test(receipt)) {
                throw new TypeError('Expected a destination receipt');
              }
              if (step.loseAck && delivery.sink === loseAckAt) {
                lost = new Error('Simulated lost destination acknowledgement');
                throw lost;
              }
              return receipt;
            },
            options.signal && { signal: options.signal },
          );
          if (step.loseAck) {
            throw new Error('The writer skipped the scheduled destination');
          }
        } catch (error) {
          if (lost === undefined || error !== lost) {
            throw error;
          }
        }
      },
      async restart(step) {
        const next = await open(step);
        if (
          next.progress.pipeline !== current.progress.pipeline ||
          next.writer.epoch <= current.writer.epoch
        ) {
          throw new Error('Restart must reclaim the same pipeline in a newer writer epoch');
        }
        current = next;
      },
      read: () => adapter.read(),
    },
    model,
    options,
  );
  return { ...report, skippedSteps, publications };
}
