import { hash } from 'node:crypto';
import { checkOffset, checkPartition } from './offsets.js';
import {
  CheckpointError,
  name,
  requireInput,
  type Checkpoint,
  type InputBatch,
  type ReceiptSet,
  type OffsetRange,
  type WriterOptions,
} from './types.js';

type Positions = [number, string][];
type Range = [number, string, string];

export interface Entry {
  id: string;
  digest: string;
  ranges: Range[];
  signature: string;
  receipts: [string, string][];
}

export interface Pending extends Entry {
  state?: string | null;
}

export interface Document {
  pipeline: string;
  source: string;
  sinks: string[];
  epoch: string;
  start: Positions;
  offsets: Positions;
  state: string | null;
  pending: Pending | null;
  completed: Entry[];
}

/** Fingerprint exact source bytes. Use stable encoding for structured data. */
export function fingerprint(data: string | Uint8Array): string {
  return hash('sha256', data, 'hex');
}

export function deliveryToken(pipeline: string, source: string, sink: string, signature: string): string {
  return fingerprint(JSON.stringify([pipeline, source, sink, signature]));
}

export function config(options: WriterOptions) {
  name(options.pipeline, 'Pipeline');
  name(options.source, 'Source');
  requireInput(Array.isArray(options.sinks) && options.sinks.length > 0, 'At least one sink is required');
  const sinks = [...options.sinks];
  for (const sink of sinks) {
    name(sink, 'Sink');
  }
  requireInput(new Set(sinks).size === sinks.length, 'Sink names must be distinct');
  const retention = options.retention ?? 16;
  requireInput(Number.isSafeInteger(retention) && retention >= 1, 'Expected positive receipt retention');
  const start = positions(options.start ?? new Map());
  return { pipeline: options.pipeline, source: options.source, sinks, retention, start };
}

export function positions(offsets: ReadonlyMap<number, bigint>): Positions {
  return [...offsets]
    .sort(([a], [b]) => a - b)
    .map(([partition, offset]) => {
      checkPartition(partition);
      checkOffset(offset);
      return [partition, String(offset)];
    });
}

export function offsets(entries: Positions) {
  return new Map(entries.map(([partition, offset]) => [partition, BigInt(offset)]));
}

// Completed entries never change. Pending receipts and state must be encoded
// afresh at every durable boundary, even when the batch ID stays the same.
const completedJson = new WeakMap<Entry, string>();

function encodeCompleted(entry: Entry): string {
  let json = completedJson.get(entry);
  if (json === undefined) {
    json = JSON.stringify(entry);
    completedJson.set(entry, json);
  }
  return json;
}

export function encode(doc: Document): string {
  const { completed, ...active } = doc;
  const json =
    JSON.stringify(active).slice(0, -1) + ',"completed":[' + completed.map(encodeCompleted).join(',') + ']}';
  return 'v1:' + fingerprint(json) + ':' + json;
}

export function decode(value: string, pipeline: string): Document {
  try {
    const json = value.slice(68);
    if (!value.startsWith('v1:') || value[67] !== ':' || fingerprint(json) !== value.slice(3, 67)) {
      throw new Error('Invalid version or checksum');
    }
    const doc: Document = JSON.parse(json);
    if (doc.pipeline !== pipeline || !/^[1-9]\d*$/.test(doc.epoch)) {
      throw new Error('Wrong pipeline or epoch');
    }
    return doc;
  } catch (cause) {
    throw new CheckpointError('CORRUPT', 'Invalid checkpoint for ' + pipeline, { cause });
  }
}

export function normalize(batch: InputBatch): Pending {
  name(batch.id, 'Batch ID');
  name(batch.digest, 'Batch digest');
  requireInput(Array.isArray(batch.ranges) && batch.ranges.length, 'Batch needs a nonempty set of ranges');
  const seen = new Set<number>();
  const ranges: Range[] = batch.ranges.map(({ partition, from, to }) => {
    checkPartition(partition);
    checkOffset(from);
    checkOffset(to);
    requireInput(from < to, 'Expected a nonempty half-open range');
    requireInput(!seen.has(partition), 'Only one range per partition is allowed');
    seen.add(partition);
    return [partition, String(from), String(to)];
  });
  ranges.sort(([a], [b]) => a - b);
  const state = batch.state;
  requireInput(state == null || state instanceof Uint8Array, 'State must be bytes or null');
  const encoded = state == null ? state : Buffer.from(state).toString('base64');
  const signature = fingerprint(
    JSON.stringify([batch.id, batch.digest, ranges, encoded === undefined ? [] : [encoded]]),
  );
  return {
    id: batch.id,
    digest: batch.digest,
    ranges,
    signature,
    receipts: [],
    ...(encoded === undefined ? {} : { state: encoded }),
  };
}

export function input(pending: Pending): InputBatch {
  return {
    id: pending.id,
    digest: pending.digest,
    ranges: rangesOf(pending),
    ...(pending.state === undefined ? {} : { state: stateOf(pending.state) }),
  };
}

function rangesOf(entry: Entry): OffsetRange[] {
  return entry.ranges.map(([partition, from, to]) => ({ partition, from: BigInt(from), to: BigInt(to) }));
}

function stateOf(value: string | null): Uint8Array | null {
  return value === null ? null : new Uint8Array(Buffer.from(value, 'base64'));
}

export function receipts(entry: Entry): ReceiptSet {
  return { id: entry.id, digest: entry.digest, ranges: rangesOf(entry), receipts: new Map(entry.receipts) };
}

export function snapshot(doc: Document): Checkpoint {
  return {
    pipeline: doc.pipeline,
    source: doc.source,
    epoch: BigInt(doc.epoch),
    sinks: [...doc.sinks],
    offsets: offsets(doc.offsets),
    state: stateOf(doc.state),
    pending: doc.pending && { ...input(doc.pending), receipts: new Map(doc.pending.receipts) },
    completed: doc.completed.map(receipts),
  };
}
