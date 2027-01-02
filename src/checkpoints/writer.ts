import { withFence } from './fence.js';
import {
  config,
  decode,
  deliveryToken,
  encode,
  input,
  normalize,
  offsets,
  positions,
  receipts,
  snapshot,
  type Document,
  type Pending,
} from './document.js';
import {
  CheckpointError,
  name,
  requireInput,
  type Checkpoint,
  type CheckpointStore,
  type Commit,
  type VersionedValue,
  type Writer,
  type WriterOptions,
} from './types.js';

/** Observe the last committed offsets and any partial receipts without taking writer ownership. */
export async function readCheckpoint(
  store: CheckpointStore,
  pipeline: string,
): Promise<Checkpoint | undefined> {
  name(pipeline, 'Pipeline');
  const entry = await store.read(pipeline);
  return entry && snapshot(decode(entry.value, pipeline));
}

function match(doc: Document, batch: Pending) {
  const completed = doc.completed.find((entry) => entry.id === batch.id);
  const previous = completed ?? doc.pending;
  if (previous && previous.signature !== batch.signature) {
    throw new CheckpointError(
      'CONFLICT',
      completed
        ? 'The completed batch has different content'
        : 'Resume the original pending batch ' + doc.pending!.id,
    );
  }
  if (!previous) {
    const committed = offsets(doc.offsets);
    for (const [partition, from] of batch.ranges) {
      const next = committed.get(partition) ?? 0n;
      if (BigInt(from) !== next) {
        throw new CheckpointError(
          'GAP',
          'Partition ' + partition + ' expects ' + next + ', received ' + from,
        );
      }
    }
  }
  return completed;
}

function fenced(): never {
  throw new CheckpointError('FENCED', 'Writer superseded. Resume with the current writer.');
}

async function requireCurrent(store: CheckpointStore, pipeline: string, version: bigint): Promise<void> {
  const owned = store.isCurrent
    ? await store.isCurrent(pipeline, version)
    : (await store.read(pipeline))?.version === version;
  if (!owned) {
    fenced();
  }
}

interface Saved extends VersionedValue {
  readonly document: Document;
}

async function persist(
  store: CheckpointStore,
  document: Document,
  version: bigint | undefined,
): Promise<Saved> {
  const { pipeline } = document;
  const value = encode(document);
  if (!(await store.compareAndSwap(pipeline, version, value))) {
    fenced();
  }
  // A replacement may have claimed the row while this successful write was being acknowledged.
  const next = (version ?? 0n) + 1n;
  await requireCurrent(store, pipeline, next);
  return { version: next, value, document };
}

/** Claim the next writer epoch. A concurrent owner must reacquire before it can write again. */
export function openWriter<const Sink extends string>(
  store: CheckpointStore,
  options: WriterOptions<Sink>,
): Promise<Writer<Sink>>;
export async function openWriter(store: CheckpointStore, options: WriterOptions): Promise<Writer> {
  const { pipeline, source, sinks, start, retention } = config(options);
  const explicitStart = options.start !== undefined;
  const entry = await store.read(pipeline);
  const doc: Document = entry
    ? decode(entry.value, pipeline)
    : {
        pipeline,
        source,
        sinks,
        epoch: '0',
        start,
        offsets: start,
        state: null,
        pending: null,
        completed: [],
      };
  if (
    source !== doc.source ||
    sinks.length !== doc.sinks.length ||
    sinks.some((sink) => !doc.sinks.includes(sink)) ||
    (explicitStart && JSON.stringify(start) !== JSON.stringify(doc.start))
  ) {
    throw new CheckpointError('CONFLICT', 'Pipeline source, sink set or initial positions changed');
  }
  const epoch = BigInt(doc.epoch) + 1n;
  doc.epoch = String(epoch);
  let saved: Saved | undefined = await persist(store, doc, entry?.version);

  async function current(known?: Saved) {
    const row = await store.read(pipeline);
    if (!row) {
      fenced();
    }
    // Keep the store read and compare the exact bytes, even at the same version.
    if (known && known.version === row.version && known.value === row.value) {
      return known;
    }
    const document = decode(row.value, pipeline);
    if (BigInt(document.epoch) !== epoch) {
      fenced();
    }
    return { version: row.version, document };
  }

  let busy = false;
  return Object.freeze<Writer>({
    epoch,
    async snapshot() {
      return snapshot((await current()).document);
    },
    async run(batch, deliver, { signal } = {}): Promise<Commit> {
      if (busy) {
        throw new CheckpointError('BUSY', 'Finish the current batch before starting another');
      }
      busy = true;
      try {
        signal?.throwIfAborted();
        requireInput(typeof deliver === 'function', 'Provide a sink delivery function');
        const proposed = normalize(batch);
        const active = await current(saved);
        const checkpoint = active.document;
        let version = active.version;
        const already = match(checkpoint, proposed);
        // A resumed or completed batch skips the initial write that checks ownership.
        if (already || checkpoint.pending) {
          await requireCurrent(store, pipeline, version);
        }
        if (already) {
          return { ...receipts(already), replayed: true, offsets: offsets(checkpoint.offsets) };
        }
        // Only the exclusive run path can reuse a document. Discard it before
        // mutation so a failed write or lost reply must reload durable state.
        saved = undefined;
        if (checkpoint.pending === null) {
          checkpoint.pending = proposed;
          version = (await persist(store, checkpoint, version)).version;
        }
        const pending = checkpoint.pending;
        const confirmed = new Map(pending.receipts);
        for (const sink of checkpoint.sinks) {
          if (confirmed.has(sink)) {
            continue;
          }
          signal?.throwIfAborted();
          const token = deliveryToken(pipeline, source, sink, pending.signature);
          const owner = version;
          const receipt = await withFence(
            () => requireCurrent(store, pipeline, owner),
            () => deliver({ pipeline, source, sink, token, epoch, batch: input(pending) }),
          );
          name(receipt, 'Receipt');
          pending.receipts.push([sink, receipt]);
          if (pending.receipts.length === checkpoint.sinks.length) {
            // The last receipt, all next offsets and operator state share a single durable write.
            const next = offsets(checkpoint.offsets);
            for (const [partition, , to] of pending.ranges) {
              next.set(partition, BigInt(to));
            }
            checkpoint.offsets = positions(next);
            const { state, ...completed } = pending;
            if (state !== undefined) {
              checkpoint.state = state;
            }
            checkpoint.completed.push(completed);
            if (checkpoint.completed.length > retention) {
              checkpoint.completed.splice(0, checkpoint.completed.length - retention);
            }
            checkpoint.pending = null;
          }
          const result = await persist(store, checkpoint, version);
          version = result.version;
          if (checkpoint.pending === null) {
            saved = result;
          }
        }
        return { ...receipts(pending), replayed: false, offsets: offsets(checkpoint.offsets) };
      } finally {
        busy = false;
      }
    },
  });
}
