import { deltaFeed, type ChangeRow, type DeltaChangeOptions, type DeltaCursor } from './delta-feed.js';
import type { VersionedConnector } from './connect.js';

export type { ChangeRow } from './delta-feed.js';

export interface SharedTableName {
  share: string;
  schema: string;
  name: string;
}

/** The recipient API needed to read a shared Delta change feed. */
export interface SharedDeltaClient {
  getTable(
    table: SharedTableName,
    signal?: AbortSignal,
  ): Promise<{ id?: string; format?: readonly string[] }>;
  getTableVersion(table: SharedTableName, startingTimestamp?: string, signal?: AbortSignal): Promise<number>;
  changes(
    table: SharedTableName,
    bounds: { startingVersion: number; endingVersion: number; maxFiles?: number },
    signal?: AbortSignal,
  ): AsyncIterable<ChangeRow>;
}

export interface SharedDeltaOptions extends Omit<DeltaChangeOptions, 'initial'> {
  /** Maximum file actions per response. Checkpoints still advance by whole commits. */
  maxFiles?: number;
  signal?: AbortSignal;
}

/** Follow a shared table by registration ID and inclusive Delta commit version. */
export function sharedDeltaChanges(
  client: SharedDeltaClient,
  { share, schema, name }: SharedTableName,
  { signal, maxFiles, ...options }: SharedDeltaOptions,
): VersionedConnector<ChangeRow, DeltaCursor> {
  const table = { share, schema, name };
  if (maxFiles !== undefined && (!Number.isInteger(maxFiles) || maxFiles < 1 || maxFiles > 2_147_483_647))
    throw new RangeError('Use a positive 32-bit integer for maxFiles');
  if (options.start !== undefined && options.start > BigInt(Number.MAX_SAFE_INTEGER))
    throw new RangeError('Shared Delta versions must fit a safe integer');
  async function identity() {
    signal?.throwIfAborted();
    const { id, format } = await client.getTable(table, signal);
    signal?.throwIfAborted();
    if (typeof id !== 'string' || !id.trim() || (format && !format.includes('delta')))
      throw new Error('Expected a shared Delta table with a stable registration ID');
    return id;
  }

  const feed = deltaFeed(
    JSON.stringify(['sharedDeltaChanges', share, schema, name]),
    async () => {
      const id = await identity();
      const latest = await client.getTableVersion(table, undefined, signal);
      signal?.throwIfAborted();
      if (!Number.isSafeInteger(latest) || latest < 0) throw new RangeError('Invalid shared Delta version');
      return {
        id,
        version: BigInt(latest),
        async *changes(first, last) {
          const bounds = {
            startingVersion: Number(first),
            endingVersion: Number(last),
            ...(maxFiles !== undefined && { maxFiles }),
          };
          let previous = first;
          for await (const row of client.changes(table, bounds, signal)) {
            signal?.throwIfAborted();
            const version = row._commit_version;
            if (typeof version !== 'bigint' || version < previous || version > last)
              throw new Error('Expected ordered changes within the requested Delta versions');
            previous = version;
            yield row;
          }
          // A name can be registered again while a recipient is reading the feed.
          if (id !== (await identity())) throw new Error('Shared Delta source replaced during read');
        },
      };
    },
    options,
    signal,
  );
  if (!signal) return feed;
  return {
    ...feed,
    async read(cursor) {
      try {
        return await feed.read(cursor);
      } finally {
        // Transports may report a connection error when an in-flight request is cancelled.
        signal.throwIfAborted();
      }
    },
  };
}
