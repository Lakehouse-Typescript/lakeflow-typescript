import { publicationProgress } from '../publish.js';
import { unorderedSettings } from '../diff/unordered.js';
import { existsSync } from 'node:fs';
import {
  openWriter,
  readCheckpoint,
  type CheckpointStore,
  type Delivery,
  type Checkpoint,
} from '../checkpoints/index.js';
import { SqliteStore } from '../checkpoints/sqlite.js';
import { diffUnordered, type Rows, type UnorderedDiffOptions } from '../diff/index.js';
import type { Dataset, Pipeline, Stream } from '../pipeline.js';
import type { Awaitable } from '../connect.js';
import { checkName } from '../graph.js';
import { positiveSize } from '../tables.js';

export interface Destination<T extends object> {
  /** Stable destination identity, including the table generation and projection. */
  readonly name: string;
  write: (rows: readonly T[], delivery: Delivery) => Awaitable<string>;
  /** Open a pinned destination version for an independent read. */
  read(): Awaitable<{ snapshot: string; rows: Rows<object> }>;
}

export interface PublicationOptions<T extends object> {
  /** Dedicated checkpoint key. Use a fresh key after a full refresh. */
  name: string;
  store: string | CheckpointStore;
  targets: readonly Destination<T>[];
  /** A committed result dataset, e.g. the latest state of a change stream. */
  expected: Dataset;
  compare: UnorderedDiffOptions;
  batchSize?: number;
}

async function usingStore<R>(
  store: string | CheckpointStore,
  readOnly: boolean,
  fn: (s: CheckpointStore) => Promise<R>,
): Promise<R> {
  if (typeof store !== 'string') {
    return fn(store);
  }
  const local = new SqliteStore(store, { readOnly });
  try {
    return await fn(local);
  } finally {
    local.close();
  }
}

function deliveryProgress(
  checkpoint: Checkpoint | undefined,
  state: ReturnType<Pipeline['publicationState']> | undefined,
  sinks: readonly string[],
) {
  if (
    checkpoint &&
    (checkpoint.source !== state?.source ||
      checkpoint.sinks.length !== sinks.length ||
      checkpoint.sinks.some((sink) => !sinks.includes(sink)))
  ) {
    throw new Error('Publication source or destinations changed. Select a fresh ledger key.');
  }
  const length = state?.length ?? 0;
  const pending = checkpoint?.pending ?? null;
  const { offset, range } = publicationProgress(length, checkpoint?.offsets ?? new Map(), pending);
  const complete = !!checkpoint && !pending && offset === BigInt(length);
  const delivery = state ? 'pending' : 'idle';
  return {
    offset,
    epoch: checkpoint?.epoch ?? 0n,
    delivery: complete ? 'delivered' : delivery,
    verification: complete ? 'unchecked' : 'waiting',
    pending: range ?? null,
    targets: sinks.map((name) => {
      const receipt = pending?.receipts.get(name);
      return { name, offset: receipt && range ? range.to : offset, confirmed: complete || !!receipt };
    }),
  } as const;
}

function recommendation(
  result: { execution: string; delivery: string; hasMore: boolean },
  differences: number,
) {
  if (result.execution !== 'completed') {
    return 'run';
  }
  if (result.delivery !== 'delivered') {
    return 'resume';
  }
  if (differences) {
    return 'review';
  }
  return result.hasMore ? 'run' : 'none';
}

/** Bind execution, durable destination receipts and keyed readback to a single stream. */
export function publication<T extends object>(
  pipeline: Pipeline,
  source: Stream<T>,
  options: PublicationOptions<T>,
) {
  const { name, store, expected } = options;
  checkName(name);
  if (typeof store === 'string') {
    checkName(store);
  }
  const targets = new Map(options.targets.map((target) => [target.name, target]));
  const sinks = [...targets.keys()];
  if (!sinks.length || sinks.length !== options.targets.length) {
    throw new Error('Provide distinct destinations');
  }
  for (const id of sinks) {
    checkName(id);
  }
  const batchSize = positiveSize(options.batchSize ?? 1024);
  const compare = { ...options.compare, keys: [...options.compare.keys] };
  unorderedSettings(compare);

  async function status() {
    const update = pipeline.history(1)[0];
    const checkpoint =
      typeof store === 'string' && !existsSync(store)
        ? undefined
        : await usingStore(store, true, (db) => readCheckpoint(db, name));
    const state = update?.version ? pipeline.publicationState(source) : undefined;
    const progress = deliveryProgress(checkpoint, state, sinks);
    const execution = update?.status ?? 'idle';
    return {
      pipeline: pipeline.name,
      name,
      execution,
      version: state?.version ?? 0,
      ...(update?.error && { error: update.error }),
      hasMore: update?.hasMore ?? false,
      rows: state?.length ?? 0,
      ...progress,
    } as const;
  }

  async function verify() {
    const before = await status();
    if (before.delivery !== 'delivered') {
      return { ...before, ok: false, verification: 'waiting' as const, reports: [] };
    }
    const reports = [];
    for (const target of targets.values()) {
      compare.signal?.throwIfAborted();
      const { snapshot, rows } = await target.read();
      const result = await diffUnordered(pipeline.rows(expected), rows, compare);
      reports.push({ name: target.name, snapshot, ...result });
    }
    const after = await status();
    if (after.version !== before.version || after.epoch !== before.epoch || after.delivery !== 'delivered') {
      throw new Error('Publication changed during verification. Retry against a stable version.');
    }
    const equal = reports.every((report) => report.equal);
    return {
      ...after,
      ok: equal && after.execution === 'completed',
      verification: equal ? ('matched' as const) : ('mismatch' as const),
      reports,
    };
  }

  async function resume() {
    const id = pipeline.publicationSource(source);
    const delivered = await usingStore(store, false, async (db) => {
      const writer = await openWriter(db, { pipeline: name, source: id, sinks });
      return pipeline.publish(
        source,
        writer,
        (rows, delivery) => targets.get(delivery.sink)!.write(rows, delivery),
        { batchSize },
      );
    });
    return { delivered, ...(await verify()) };
  }

  async function run() {
    const update = await pipeline.run();
    return { update, ...(await resume()) };
  }

  async function diagnose() {
    const result = await verify();
    const actions = result.reports
      .filter((report) => !report.equal)
      .map((report) => ({
        name: report.name,
        snapshot: report.snapshot,
        missing: report.leftOnly,
        changed: report.changed,
        extra: report.rightOnly,
        duplicateKeys: report.rightDuplicates,
        samples: report.samples,
      }));
    const next = recommendation(result, actions.length);
    return { ...result, next, actions };
  }
  return { pipeline, status, run, resume, verify, diagnose };
}
