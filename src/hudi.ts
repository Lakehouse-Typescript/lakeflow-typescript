import type { VersionedConnector } from './connect.js';
import { validateCdc } from './cdc.js';
import { batchDigest } from './digest.js';
import { changeFeed, type ChangeRow } from './feed.js';
import { pageSize, positiveSize } from './tables.js';

export interface Commit {
  readonly instant: string;
  readonly completionTime: string;
  readonly completedAtMs: number | null;
}
export interface Position {
  readonly table: string;
  readonly commit: Commit | null;
}
export interface HudiReader<T extends object, C extends Position = Position> {
  readonly schema: { readonly fields: readonly { readonly name: string }[] };
  readonly instant: string | undefined;
  scan(options: { signal?: AbortSignal }): AsyncIterable<T>;
  changePage(options: { after?: C | 'latest'; maxCommits: number; signal?: AbortSignal }): Promise<{
    cursor: C;
    hasMore: boolean;
    commits: readonly Commit[];
    changes: AsyncIterable<{ instant: string; before: T | null; after: T | null }>;
  }>;
}

/** The subset of a Hudi table used by the change feed. */
export interface HudiSource<T extends object, C extends Position = Position> {
  readonly name: string;
  readonly location: string;
  latest(options: { signal?: AbortSignal }): Promise<HudiReader<T, C>>;
  asOf(instant: string, options: { signal?: AbortSignal }): Promise<HudiReader<T, C>>;
}

export interface HudiChangeOptions<T extends object> {
  keys: readonly Extract<keyof T, string>[];
  initial?: 'history' | 'snapshot';
  maxCommits?: number;
  batchSize?: number;
  signal?: AbortSignal;
}

export interface HudiCursor<C extends Position = Position> {
  tableId: string;
  schemaId: string;
  position: C;
  span: number;
  rangeId: string;
}

export type HudiChange<T extends object> = T &
  ChangeRow & {
    readonly _change_type: 'insert' | 'delete' | 'update_postimage';
  };

function validateFields(fields: readonly { readonly name: string }[], keys: readonly string[]) {
  const names = new Set(fields.map((f) => f.name));
  for (const name of ['_change_type', '_commit_timestamp', '_commit_version']) {
    if (names.has(name)) {
      throw new Error('Reserved Hudi change column: ' + name);
    }
  }
  for (const key of keys) {
    if (!names.has(key)) {
      throw new Error('Missing Hudi key: ' + key);
    }
  }
}

function version(commit: Commit) {
  const { instant, completedAtMs } = commit;
  if (
    !/^\d{14}(?:\d{3})?$/.test(instant) ||
    completedAtMs === null ||
    !Number.isFinite(new Date(completedAtMs).getTime())
  ) {
    throw new Error('Expected calendar instants for Hudi change capture');
  }
  return {
    // Hudi interprets legacy second-resolution instants at the end of that second.
    _commit_version: BigInt(instant.length === 14 ? instant + '999' : instant),
    _commit_timestamp: new Date(completedAtMs),
  };
}

interface TableShape {
  latest(options: { signal?: AbortSignal }): Promise<{
    scan(options: { signal?: AbortSignal }): AsyncIterable<object>;
    changePage(options: { maxCommits: number }): Promise<{ cursor: Position }>;
  }>;
}
type ReaderOf<S extends TableShape> = Awaited<ReturnType<S['latest']>>;
type RowOf<S extends TableShape> =
  ReturnType<ReaderOf<S>['scan']> extends AsyncIterable<infer T extends object> ? T : never;
type CursorOf<S extends TableShape> = Awaited<ReturnType<ReaderOf<S>['changePage']>>['cursor'];

/** Capture keyed Hudi changes in requested commit order, one complete page per update. */
export function hudiChanges<S extends TableShape>(
  handle: S & HudiSource<RowOf<S>, CursorOf<S>>,
  options: HudiChangeOptions<RowOf<S>>,
): VersionedConnector<HudiChange<RowOf<S>>, HudiCursor<CursorOf<S>>> {
  type T = RowOf<S>;
  type C = CursorOf<S>;
  const source: HudiSource<T, C> = handle;
  const keys = [...options.keys];
  validateCdc(keys, 1);
  const { initial = 'history', signal } = options;
  if (initial !== 'history' && initial !== 'snapshot') {
    throw new Error('Invalid Hudi bootstrap mode');
  }
  const maxCommits = positiveSize(options.maxCommits ?? 100);
  const batchSize = positiveSize(options.batchSize ?? pageSize);
  const tableId = batchDigest([{ name: source.name, location: source.location }]);
  const read = signal ? { signal } : {};
  return changeFeed<HudiChange<T>, HudiCursor<C>>(
    JSON.stringify(['hudiChanges', tableId, keys, initial]),
    ({ tableId, schemaId, position }) =>
      JSON.stringify(['hudi', tableId, schemaId, position.commit?.instant, position.commit?.completionTime]),
    async (cursor, pending) => {
      signal?.throwIfAborted();
      const current = await source.latest(read);
      // Writers choose their own Avro record name for identical projected fields.
      const schemaId = batchDigest([current.schema.fields]);
      if (cursor && (cursor.tableId !== tableId || cursor.schemaId !== schemaId)) {
        throw new Error('Hudi table or schema changed. Use a full refresh.');
      }
      validateFields(current.schema.fields, keys);
      const bootstrap = !cursor && initial === 'snapshot';
      const staged = pending?.tableId === tableId && pending.schemaId === schemaId ? pending : undefined;
      // A downstream retry may race newer commits. Reopen the original snapshot or cap the page at its old length.
      const target = bootstrap && staged?.position.commit?.instant;
      const table = target && target !== current.instant ? await source.asOf(target, read) : current;
      if (target && (table.instant !== target || batchDigest([table.schema.fields]) !== schemaId)) {
        throw new Error('Staged Hudi snapshot changed. Use a full refresh.');
      }
      const page = await table.changePage({
        ...(bootstrap ? { after: 'latest' as const } : cursor && { after: cursor.position }),
        maxCommits: staged?.span ? Math.min(maxCommits, staged.span) : maxCommits,
        ...read,
      });
      const position = page.cursor;
      const next = {
        tableId,
        schemaId,
        position,
        span: page.commits.length,
        rangeId: batchDigest(bootstrap ? [position] : page.commits),
      };
      const versions = new Map(page.commits.map((commit) => [commit.instant, version(commit)]));
      async function* rows(): AsyncIterable<ChangeRow> {
        if (bootstrap) {
          if (!position.commit) {
            return;
          }
          const metadata = version(position.commit);
          for await (const item of table.scan(read)) {
            signal?.throwIfAborted();
            yield { ...item, ...metadata, _change_type: 'insert' };
          }
        } else {
          for await (const { instant, before, after } of page.changes) {
            signal?.throwIfAborted();
            const metadata = versions.get(instant);
            if (!metadata) {
              throw new Error('Change outside the Hudi page');
            }
            // Pair by the user key in the shared engine, so key moves and partition moves keep both images.
            if (before) {
              yield { ...before, ...metadata, _change_type: 'delete' };
            }
            if (after) {
              yield { ...after, ...metadata, _change_type: 'insert' };
            }
          }
        }
        signal?.throwIfAborted();
      }
      return {
        format: 'Hudi',
        keys,
        batchSize,
        rows: rows(),
        cursor: next,
        hasMore: page.hasMore || table.instant !== current.instant,
        signal,
      };
    },
  );
}
