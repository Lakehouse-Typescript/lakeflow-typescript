import { mkdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import type { Metrics } from './quality.js';
import { pageSize, Tables } from './tables.js';

interface Metadata {
  version: number;
  definitions: Map<string, string>;
  cursors: Map<string, unknown>;
  offsets: Map<string, number>;
}
interface Stored extends Metadata {
  layout: 2;
  lengths: Map<string, number>;
}
interface Legacy extends Metadata {
  rows: Map<string, object[]>;
}

export interface State extends Metadata {
  tables: Tables;
  hasMore?: boolean;
}

function empty(version = 0): Stored {
  return {
    layout: 2,
    version,
    lengths: new Map(),
    definitions: new Map(),
    cursors: new Map(),
    offsets: new Map(),
  };
}

export interface Update {
  id: string;
  pipeline: string;
  status: 'completed' | 'failed';
  version: number;
  fullRefresh: boolean;
  hasMore?: boolean;
  startedAt: string;
  finishedAt: string;
  metrics: Metrics[];
  error?: string;
}

function checkVersion(actual: number, expected: number) {
  if (actual !== expected)
    throw new Error('Checkpoint changed during update. Retry against the latest version.');
}

function transaction<T>(db: DatabaseSync, write: boolean, action: () => T): T {
  db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN');
  try {
    const result = action();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}

/** Keep user callbacks outside the transaction. Compare versions under a write lock at commit. */
export class Checkpoint {
  private state = empty();
  private rows = new Map<string, object[]>();
  private updates: Update[] = [];
  private deliveries = new Map<string, number>();
  private path: string | undefined;
  private name: string;

  constructor(name: string, path?: string) {
    this.name = name;
    if (path) this.path = resolve(path);
  }

  private withDb<T>(operation: (db: DatabaseSync) => T): T {
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
    mkdirSync(dirname(this.path!), { recursive: true });
    const db = new DatabaseSync(this.path!);
    try {
      db.exec(`
        PRAGMA busy_timeout = 5000;
        CREATE TABLE IF NOT EXISTS pipelines (name TEXT PRIMARY KEY, version INTEGER, state BLOB);
        CREATE TABLE IF NOT EXISTS row_pages (
          pipeline TEXT, dataset TEXT, end_row INTEGER, data BLOB NOT NULL,
          PRIMARY KEY(pipeline, dataset, end_row)
        );
        CREATE TABLE IF NOT EXISTS deliveries (
          pipeline TEXT, sink TEXT, position INTEGER, PRIMARY KEY (pipeline, sink)
        );
        CREATE TABLE IF NOT EXISTS updates (id INTEGER PRIMARY KEY, name TEXT, event TEXT);
        CREATE INDEX IF NOT EXISTS pipeline_updates ON updates(name, id);
      `);
      return operation(db);
    } finally {
      db.close();
    }
  }

  private version(db: DatabaseSync) {
    return Number(db.prepare('SELECT version FROM pipelines WHERE name = ?').get(this.name)?.version ?? 0);
  }

  load(fullRefresh = false): State {
    const stored: Stored | Legacy = this.path
      ? this.withDb((db) => {
          if (fullRefresh) return empty(this.version(db));
          const row = db.prepare('SELECT state FROM pipelines WHERE name = ?').get(this.name);
          return row ? deserialize(row.state as Uint8Array) : empty();
        })
      : fullRefresh
        ? empty(this.state.version)
        : structuredClone(this.state);
    if ('layout' in stored && stored.layout !== 2) throw new Error('Unknown checkpoint layout');
    const { version, definitions, cursors, offsets } = stored;
    const tables = new Tables('lengths' in stored ? stored.lengths : new Map(), (name, from, to) =>
      this.range(version, name, from, to),
    );
    if ('rows' in stored) {
      for (const [name, rows] of stored.rows) tables.write(name, rows);
    }
    return { version, definitions, cursors, offsets, tables };
  }

  private range(version: number, name: string, from: number, to: number): object[] {
    if (!this.path) {
      checkVersion(this.state.version, version);
      return structuredClone(this.rows.get(name)!.slice(from, to));
    }
    // Pin the version and pages in the same read transaction. Release it before yielding to the caller.
    return this.withDb((db) =>
      transaction(db, false, () => {
        checkVersion(this.version(db), version);
        const pages = db.prepare(`SELECT end_row,data FROM row_pages
        WHERE pipeline = ? AND dataset = ? AND end_row > ? ORDER BY end_row`);
        const result: object[] = [];
        for (const page of pages.iterate(this.name, name, from)) {
          const rows: object[] = deserialize(page.data as Uint8Array);
          const end = Number(page.end_row);
          const start = end - rows.length;
          const position = from + result.length;
          if (start > position || (position > from && start !== position))
            throw new Error(`Invalid page boundary for ${name}`);
          for (let i = position; i < Math.min(to, end); i++) result.push(rows[i - start]!);
          if (end >= to) break;
        }
        if (result.length !== to - from) throw new Error(`Missing checkpoint rows for ${name}`);
        return result;
      }),
    );
  }

  position(sink: string): number {
    if (!this.path) return this.deliveries.get(sink) ?? 0;
    return this.withDb((db) =>
      Number(
        db.prepare('SELECT position FROM deliveries WHERE pipeline = ? AND sink = ?').get(this.name, sink)
          ?.position ?? 0,
      ),
    );
  }

  acknowledge(sink: string, from: number, position: number, version: number) {
    if (!this.path) {
      checkVersion(this.state.version, version);
      if (this.position(sink) !== from) throw new Error('Delivery position changed');
      this.deliveries.set(sink, position);
      return;
    }
    this.withDb((db) =>
      transaction(db, true, () => {
        if (this.version(db) !== version)
          throw new Error('Checkpoint changed during delivery. Retry the batch.');
        const result = db
          .prepare(
            `
        INSERT INTO deliveries(pipeline,sink,position) VALUES (?,?,?)
        ON CONFLICT(pipeline,sink) DO UPDATE SET position=excluded.position WHERE position = ?
      `,
          )
          .run(this.name, sink, position, from);
        if (!result.changes) throw new Error('Delivery position changed. Retry the batch.');
      }),
    );
  }

  history(limit: number): Update[] {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new Error('Expected a positive history limit');
    if (!this.path) return structuredClone(this.updates.slice(-limit).reverse());
    return this.withDb((db) =>
      db
        .prepare('SELECT event FROM updates WHERE name = ? ORDER BY id DESC LIMIT ?')
        .all(this.name, limit)
        .map((row) => JSON.parse(String(row.event)) as Update),
    );
  }

  private writePages(db: DatabaseSync, tables: Tables, refresh: boolean) {
    if (refresh) {
      db.prepare('DELETE FROM deliveries WHERE pipeline = ?').run(this.name);
      db.prepare('DELETE FROM row_pages WHERE pipeline = ?').run(this.name);
    }
    const clear = db.prepare('DELETE FROM row_pages WHERE pipeline = ? AND dataset = ?');
    const insert = db.prepare('INSERT INTO row_pages(pipeline,dataset,end_row,data) VALUES (?,?,?,?)');
    for (const [name, { offset, rows }] of tables.pending) {
      if (!offset && !refresh) clear.run(this.name, name);
      for (let i = 0; i < rows.length; i += pageSize) {
        const page = rows.slice(i, i + pageSize);
        insert.run(this.name, name, offset + i + page.length, serialize(page));
      }
    }
  }

  save(event: Update, next?: State) {
    const stored: Stored | undefined = next && {
      layout: 2,
      version: next.version,
      definitions: next.definitions,
      lengths: next.tables.lengths,
      cursors: next.cursors,
      offsets: next.offsets,
    };
    if (!this.path) {
      if (next && stored) {
        checkVersion(this.state.version, next.version - 1);
        const committed = structuredClone(stored);
        const updated = event.fullRefresh ? new Map<string, object[]>() : new Map(this.rows);
        for (const [name, { offset, rows }] of next.tables.pending) {
          const copy = structuredClone(rows);
          updated.set(name, offset ? updated.get(name)!.concat(copy) : copy);
        }
        this.state = committed;
        this.rows = updated;
        if (event.fullRefresh) this.deliveries.clear();
      }
      this.updates.push(structuredClone(event));
      return;
    }
    const data = stored && serialize(stored);
    this.withDb((db) =>
      transaction(db, true, () => {
        if (next && data) {
          checkVersion(this.version(db), next.version - 1);
          this.writePages(db, next.tables, event.fullRefresh);
          db.prepare('INSERT OR REPLACE INTO pipelines(name,version,state) VALUES (?,?,?)').run(
            this.name,
            next.version,
            data,
          );
        }
        db.prepare('INSERT INTO updates(name,event) VALUES (?,?)').run(this.name, JSON.stringify(event));
      }),
    );
  }
}
