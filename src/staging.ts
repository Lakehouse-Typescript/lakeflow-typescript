import { createRequire } from 'node:module';
import type { DatabaseSync } from 'node:sqlite';
import { isDeepStrictEqual } from 'node:util';
import { deserialize, serialize } from 'node:v8';
import { keyOf, type KeyGroup } from './cdc.js';
import { combine, sideOf, type ChangeRow, type Feed } from './feed.js';
import { pageSize, type Tables } from './tables.js';
import { validateRows, type Expectation, type Metrics } from './quality.js';

type Page = { key: string; side: number; data: Uint8Array };

// Only raw source images survive a failed update. Derived pages and keyed
// histories belong to this attempt and stay private until the atomic swap.
export class Staging {
  readonly db: DatabaseSync;
  constructor(
    path: string,
    private readonly pipeline: string,
    private readonly version: number,
  ) {
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
    const db = (this.db = new DatabaseSync(path));
    try {
      db.exec(`
        PRAGMA busy_timeout = 5000;
        PRAGMA temp_store = FILE;
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS feed_ranges (
          id INTEGER PRIMARY KEY AUTOINCREMENT, pipeline TEXT, dataset TEXT, scope BLOB, received INTEGER,
          complete INTEGER, UNIQUE(pipeline,dataset)
        );
        CREATE TABLE IF NOT EXISTS feed_images (
          feed INTEGER REFERENCES feed_ranges(id) ON DELETE CASCADE,
          pos INTEGER, key TEXT, side INTEGER, data BLOB NOT NULL,
          PRIMARY KEY(feed,pos), UNIQUE(feed,key,side)
        );
        CREATE TEMP TABLE new_pages(dataset TEXT, end_row INTEGER, data BLOB, PRIMARY KEY(dataset,end_row));
        CREATE TEMP TABLE new_groups(dataset TEXT, key TEXT, ordinal INTEGER, data BLOB,
          PRIMARY KEY(dataset,key), UNIQUE(dataset,ordinal));
      `);
    } catch (error) {
      db.close();
      throw error;
    }
  }

  private transaction<T>(fn: () => T): T {
    const db = this.db;
    db.exec('BEGIN IMMEDIATE');
    try {
      const current = db.prepare('SELECT version FROM pipelines WHERE name=?').get(this.pipeline);
      if (Number(current?.version ?? 0) !== this.version) throw new Error('Checkpoint changed during update');
      const result = fn();
      db.exec('COMMIT');
      return result;
    } catch (error) {
      db.exec('ROLLBACK');
      throw error;
    }
  }

  // A retry may run after the source has moved on. Give the connector the
  // old endpoint so it can retain the staged range if it is still reachable.
  pendingEnd<C>(
    name: string,
    definition: string,
    previous: C | undefined,
    fullRefresh: boolean,
  ): C | undefined {
    const saved = this.db
      .prepare('SELECT scope FROM feed_ranges WHERE pipeline=? AND dataset=? AND (received>0 OR complete=1)')
      .get(this.pipeline, name);
    if (!saved) return;
    const [version, identity, start, end, refresh] = deserialize(saved.scope as Uint8Array);
    if (
      version === this.version &&
      identity === definition &&
      refresh === fullRefresh &&
      isDeepStrictEqual(start, previous)
    )
      return end;
  }

  private async receive(name: string, scope: Uint8Array, feed: Feed<unknown>) {
    const db = this.db;
    feed.signal?.throwIfAborted();
    const range = this.transaction(() => {
      db.prepare('DELETE FROM feed_ranges WHERE pipeline=? AND dataset=? AND scope<>?').run(
        this.pipeline,
        name,
        scope,
      );
      db.prepare(
        'INSERT OR IGNORE INTO feed_ranges(pipeline,dataset,scope,received,complete) VALUES(?,?,?,0,0)',
      ).run(this.pipeline, name, scope);
      return db
        .prepare('SELECT id,received,complete FROM feed_ranges WHERE pipeline=? AND dataset=?')
        .get(this.pipeline, name)!;
    });
    const id = Number(range.id);
    if (range.complete) return { id, received: Number(range.received) };
    const prefix = Number(range.received);
    const lookup = db.prepare('SELECT data FROM feed_images WHERE feed=? AND pos=?');
    const insert = db.prepare(
      'INSERT INTO feed_images VALUES(?,?,?,?,?) ON CONFLICT(feed,key,side) DO NOTHING',
    );
    const advance = db.prepare(
      'UPDATE feed_ranges SET received=?,complete=? WHERE id=? AND received=? AND complete=0',
    );
    let received = 0;
    const buffer: Page[] = [];
    const flush = (done: boolean) =>
      this.transaction(() => {
        const start = received - buffer.length;
        if (!advance.run(received, Number(done), id, start).changes)
          throw new Error('Checkpoint changed during ingestion');
        for (const [index, { key, side, data }] of buffer.entries()) {
          if (!insert.run(id, start + index, key, side, data).changes)
            throw new Error(`Duplicate ${feed.format} key in one commit`);
        }
        buffer.length = 0;
      });
    // A feed reader may have no seek operation inside a commit. Reopen the
    // immutable range and verify its saved prefix before extending it.
    for await (const row of feed.rows) {
      feed.signal?.throwIfAborted();
      if (received < prefix) {
        const saved = lookup.get(id, received++);
        if (!saved || !isDeepStrictEqual(deserialize(saved.data as Uint8Array), row))
          throw new Error('Staged feed prefix changed. Use a full refresh.');
        continue;
      }
      const key = feed.keys ? String(row._commit_version) + ':' + keyOf(row, feed.keys) : String(received);
      buffer.push({ key, side: sideOf(row), data: serialize(row) });
      received++;
      if (buffer.length === feed.batchSize) flush(false);
    }
    feed.signal?.throwIfAborted();
    if (received < prefix) throw new Error('Incomplete staged feed prefix');
    flush(true);
    return { id, received };
  }

  async ingest(
    name: string,
    definition: string,
    previous: unknown,
    feed: Feed<unknown>,
    tables: Tables,
    checks: readonly Expectation<object>[],
    metrics: Metrics,
    fullRefresh: boolean,
  ) {
    const { id, received } = await this.receive(
      name,
      serialize([this.version, definition, previous, feed.cursor, fullRefresh]),
      feed,
    );
    const pairs = this.db.prepare(`SELECT a.side,a.data,b.data AS other FROM feed_images a
      LEFT JOIN feed_images b ON b.feed=a.feed AND b.key=a.key AND b.side=1-a.side
      WHERE a.feed=? AND (b.pos IS NULL OR a.pos<b.pos) ORDER BY a.pos`);
    const rows: object[] = [];
    const offset = tables.lengths.get(name) ?? 0;
    let end = offset;
    const put = this.db.prepare('INSERT INTO new_pages VALUES(?,?,?)');
    const flush = () => {
      const accepted = validateRows(rows, checks, metrics);
      rows.length = 0;
      if (!accepted.length) return;
      end += accepted.length;
      put.run(name, end, serialize(accepted));
    };
    let images = 0;
    for (const row of pairs.iterate(id)) {
      images += row.other === null ? 1 : 2;
      feed.signal?.throwIfAborted();
      const first: ChangeRow = deserialize(row.data as Uint8Array);
      const other: ChangeRow | undefined =
        row.other === null ? undefined : deserialize(row.other as Uint8Array);
      const output = feed.keys
        ? row.side === 0
          ? combine(first, other)
          : combine(other, first)
        : first._change_type === 'update_preimage'
          ? undefined
          : first;
      if (output) rows.push(output);
      if (rows.length === Math.min(pageSize, feed.batchSize)) flush();
    }
    if (images !== received) throw new Error('Checkpoint changed during staged read');
    if (rows.length) flush();
    feed.signal?.throwIfAborted();
    metrics.written = end - offset;
    metrics.total = end;
    tables.lengths.set(name, end);
    tables.staged.set(name, { offset, read: (from, to) => this.read(name, from, to) });
  }

  private read(name: string, from: number, to: number) {
    const query = this.db.prepare(
      'SELECT data,end_row FROM new_pages WHERE dataset=? AND end_row>? ORDER BY end_row',
    );
    const rows: object[] = [];
    for (const record of query.iterate(name, from)) {
      const page: object[] = deserialize(record.data as Uint8Array);
      const end = Number(record.end_row);
      const start = end - page.length;
      rows.push(...page.slice(Math.max(0, from - start), to - start));
      if (end >= to) break;
    }
    if (rows.length !== to - from) throw new Error('Missing staged rows for ' + name);
    return rows;
  }

  groups(name: string) {
    const find = this.db.prepare('SELECT data FROM new_groups WHERE dataset=? AND key=?');
    const put = this.db.prepare(`INSERT INTO new_groups VALUES(?,?,?,?)
      ON CONFLICT(dataset,key) DO UPDATE SET data=excluded.data`);
    const scan = this.db.prepare('SELECT key,data FROM new_groups WHERE dataset=? ORDER BY ordinal');
    function* entries(): Generator<[string, KeyGroup]> {
      for (const row of scan.iterate(name)) yield [String(row.key), deserialize(row.data as Uint8Array)];
    }
    return {
      get(key: string): KeyGroup | undefined {
        const group = find.get(name, key);
        return group && deserialize(group.data as Uint8Array);
      },
      set(key: string, group: KeyGroup) {
        put.run(name, key, group.ordinal, serialize(group));
      },
      *values() {
        for (const [, group] of entries()) yield group;
      },
      [Symbol.iterator]: entries,
    };
  }

  publish() {
    this.db.prepare('INSERT INTO row_pages SELECT ?,dataset,end_row,data FROM new_pages').run(this.pipeline);
    this.db.prepare('DELETE FROM feed_ranges WHERE pipeline=?').run(this.pipeline);
  }
}
