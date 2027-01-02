export type Awaitable<T> = T | PromiseLike<T>;

export interface VersionedValue {
  readonly version: bigint;
  readonly value: string;
}

/** One atomic compare-and-swap per key. Versions start at one and advance by one on success. */
export interface CheckpointStore {
  read(key: string): Awaitable<VersionedValue | undefined>;
  /** Optional linearizable version check for stores that can skip loading the checkpoint bytes. */
  isCurrent?(key: string, version: bigint): Awaitable<boolean>;
  compareAndSwap(key: string, expected: bigint | undefined, value: string): Awaitable<boolean>;
}

export interface WriterOptions<Sink extends string = string> {
  readonly pipeline: string;
  /** Include a stable stream incarnation, e.g. cluster ID and topic ID. */
  readonly source: string;
  readonly sinks: readonly Sink[];
  /** Next offsets at bootstrap. Unspecified partitions start at zero. */
  readonly start?: ReadonlyMap<number, bigint>;
  /** Number of completed receipts available to answer exact retries. Default 16. */
  readonly retention?: number;
}

export interface OffsetRange {
  readonly partition: number;
  readonly from: bigint;
  /** Exclusive end, ready to commit to a consumer group. */
  readonly to: bigint;
}

export interface InputBatch {
  readonly id: string;
  /** Fingerprint of the immutable input and any transformation version. */
  readonly digest: string;
  readonly ranges: readonly OffsetRange[];
  /** Omit to retain the previous state, supply null to clear it. */
  readonly state?: Uint8Array | null;
}

export interface Delivery<Sink extends string = string> {
  readonly pipeline: string;
  readonly source: string;
  readonly sink: Sink;
  /** Stable across a retry or writer takeover. Persist this token atomically with the effect. */
  readonly token: string;
  /** Monotonic writer generation for sinks that support fencing. */
  readonly epoch: bigint;
  readonly batch: InputBatch;
}

export interface ReceiptSet {
  readonly id: string;
  readonly digest: string;
  readonly ranges: readonly OffsetRange[];
  readonly receipts: ReadonlyMap<string, string>;
}

export interface Checkpoint {
  readonly pipeline: string;
  readonly source: string;
  readonly epoch: bigint;
  readonly sinks: readonly string[];
  readonly offsets: ReadonlyMap<number, bigint>;
  readonly state: Uint8Array | null;
  readonly pending: (InputBatch & ReceiptSet) | null;
  /** Oldest to newest. */
  readonly completed: readonly ReceiptSet[];
}

export interface Commit extends ReceiptSet {
  readonly replayed: boolean;
  /** Current high-water marks, including any commits newer than this retry. */
  readonly offsets: ReadonlyMap<number, bigint>;
}

export interface Writer<Sink extends string = string> {
  readonly epoch: bigint;
  snapshot(): Promise<Checkpoint>;
  run(
    batch: InputBatch,
    deliver: (delivery: Delivery<Sink>) => Awaitable<string>,
    options?: { readonly signal?: AbortSignal },
  ): Promise<Commit>;
}

export type CheckpointCode = 'INVALID' | 'CONFLICT' | 'FENCED' | 'GAP' | 'BUSY' | 'CORRUPT';

export class CheckpointError extends Error {
  readonly code: CheckpointCode;
  constructor(code: CheckpointCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'CheckpointError';
    this.code = code;
  }
}

export function requireInput(condition: unknown, message: string): asserts condition {
  if (!condition) {
    throw new CheckpointError('INVALID', message);
  }
}

export function name(value: unknown, label: string): asserts value is string {
  requireInput(
    typeof value === 'string' && value.trim() && !value.includes('\0') && !/[\uD800-\uDFFF]/u.test(value),
    label + ' must be nonempty Unicode text without NUL',
  );
}
