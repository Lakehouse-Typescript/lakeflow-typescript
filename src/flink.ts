import type { Awaitable } from './connect.js';
import { checkName } from './graph.js';
import type { IncrementalView } from './incremental.js';

/** The value emitted by a Flink table's toChangelogStream(). */
export interface FlinkChange<T extends object> {
  readonly kind: 'insert' | 'update-before' | 'update-after' | 'delete';
  readonly row: T;
}

export interface FlinkChangelogOptions<T extends object> {
  /** Stable identity of the ordered log and its decoding rules. */
  id: string;
  /** Columns identifying one live row. Use [] for a singleton aggregate. */
  keys: readonly Extract<keyof T, string>[];
  /** Read committed changes in order. Keep each zero-based position stable across retries. */
  read(offset: bigint): Awaitable<{
    offset: bigint;
    changes: readonly FlinkChange<T>[];
    hasMore?: boolean;
  }>;
}

function keyPart(value: unknown, field: string) {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  // Flink groups integral numbers and bigints together. Tags distinguish them from text and dates.
  if (typeof value === 'bigint' || Number.isSafeInteger(value)) return ['integer', String(value)];
  if (typeof value === 'number' && Number.isFinite(value) && !Number.isInteger(value)) return value;
  if (value instanceof Date && Number.isFinite(value.getTime())) return ['date', value.getTime()];
  throw new Error(`Invalid Flink key: ${field}`);
}

/** Materialize an ordered, replayable Flink changelog as complete keyed replacements. */
export function fromFlinkChangelog<T extends object>(
  options: FlinkChangelogOptions<T>,
): IncrementalView<T, bigint> {
  checkName(options.id);
  if (!Array.isArray(options.keys) || new Set(options.keys).size !== options.keys.length)
    throw new Error('Expected distinct Flink key columns');
  const keys = [...options.keys];
  for (const key of keys) checkName(key);
  const read = options.read.bind(options);
  return {
    id: JSON.stringify(['flink-changelog', options.id, keys]),
    async poll(cursor = 0n) {
      if (typeof cursor !== 'bigint' || cursor < 0n) throw new Error('Expected a nonnegative Flink offset');
      const { offset, changes, hasMore } = await read(cursor);
      if (offset !== cursor) throw new Error(`Expected Flink page at offset ${cursor}, received ${offset}`);
      if (!Array.isArray(changes) || (hasMore !== undefined && typeof hasMore !== 'boolean'))
        throw new Error('Invalid Flink changelog page');
      if (hasMore && !changes.length) throw new Error('Expected a nonempty Flink page before more changes');
      const latest = new Map<string, T[]>();
      for (const change of changes) {
        const { kind, row } = change;
        if (!row || typeof row !== 'object' || Array.isArray(row)) throw new Error('Invalid Flink row');
        const image = { ...row };
        const key = JSON.stringify(
          keys.map((field) => keyPart(Object.hasOwn(image, field) ? image[field] : undefined, field)),
        );
        // A filtered update can emit just one side. Each side also carries its own key.
        switch (kind) {
          case 'insert':
          case 'update-after':
            latest.set(key, [image]);
            break;
          case 'delete':
          case 'update-before':
            latest.set(key, []);
            break;
          default:
            throw new Error('Invalid Flink change kind');
        }
      }
      return {
        cursor: cursor + BigInt(changes.length),
        updates: Array.from(latest, ([key, rows]) => ({ key, rows })),
        ...(hasMore && { hasMore }),
      };
    },
  };
}
