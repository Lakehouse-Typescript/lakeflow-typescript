import { Staging } from './staging.js';
import { existsSync, mkdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import type { DatabaseSync, SQLInputValue, StatementSync } from 'node:sqlite';
import { deserialize, serialize } from 'node:v8';
import type { KeyGroup } from './cdc.js';
import { KeyedTables, type VisitGroup } from './keyed.js';
import type { Metrics } from './quality.js';
import { pageSize, Tables } from './tables.js';

interface Metadata {
  incarnation?: string;
  version: number;
  definitions: Map<string, string>;
  cursors: Map<string, unknown>;
  offsets: Map<string, number>;
}
interface Stored extends Metadata {
  layout: 2 | 3;
  keyed?: Set<string>;
  lengths: Map<string, number>;
}
interface Legacy extends Metadata {
  rows: Map<string, object[]>;
}

export interface State extends Metadata {
  tables: Tables;
  stage?: Staging;
  fullRefresh?: boolean;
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

// Keep each statement below SQLite's traditional 999-parameter limit and
// avoid retaining many large histories while advancing a staged iterator.
function writeGroups(
  db: DatabaseSync,
  pipeline: string,
  dataset: string,
  groups: Iterable<[string, KeyGroup]>,
) {
  const maxGroups = 64;
  const maxBytes = 1024 * 1024;
  let full: StatementSync | undefined;
  let single: StatementSync | undefined;
  const prepare = (count: number) =>
    db.prepare(`INSERT INTO cdc_groups(pipeline,dataset,group_key,ordinal,events,row_count,output)
      VALUES ${Array(count).fill('(?,?,?,?,?,?,?)').join(',')} ON CONFLICT(pipeline,dataset,group_key) DO UPDATE SET
      events=excluded.events, row_count=excluded.row_count, output=excluded.output`);
  const params: SQLInputValue[] = [];
  let bytes = 0;
  function flush() {
    if (!params.length) return;
    const count = params.length / 7;
    const statement =
      count === maxGroups
        ? (full ??= prepare(count))
        : count === 1
          ? (single ??= prepare(1))
          : prepare(count);
    statement.run(...params);
    params.length = 0;
    bytes = 0;
  }
  for (const [key, group] of groups) {
    const events = serialize(group.events);
    const output = serialize(group.rows);
    const size = events.length + output.length + Buffer.byteLength(key);
    if (bytes + size > maxBytes) flush();
    params.push(pipeline, dataset, key, group.ordinal, events, group.count, output);
    bytes += size;
    if (params.length === maxGroups * 7 || bytes >= maxBytes) flush();
  }
  flush();
}

/** Keep user callbacks outside the transaction. Compare versions under a write lock at commit. */
export class Checkpoint {
  private state = empty();
  private rows = new Map<string, object[]>();
  private groups = new Map<string, Map<string, KeyGroup>>();
  private updates: Update[] = [];
  private deliveries = new Map<string, number>();
  private path: string | undefined;
  private name: string;

  constructor(name: string, path?: string) {
    this.name = name;
    if (path) this.path = resolve(path);
  }

  private withDb<T>(mode: 'read' | 'write', operation: (db: DatabaseSync) => T): T {
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite');
    const readOnly = mode === 'read';
    if (!readOnly) mkdirSync(dirname(this.path!), { recursive: true });
    const db = new DatabaseSync(this.path!, { readOnly });
    try {
      db.exec('PRAGMA busy_timeout = 5000');
      if (!readOnly)
        db.exec(`
        CREATE TABLE IF NOT EXISTS pipelines (name TEXT PRIMARY KEY, version INTEGER, state BLOB);
        CREATE TABLE IF NOT EXISTS row_pages (
          pipeline TEXT, dataset TEXT, end_row INTEGER, data BLOB NOT NULL,
          PRIMARY KEY(pipeline, dataset, end_row)
        );
        CREATE TABLE IF NOT EXISTS cdc_groups (
          pipeline TEXT, dataset TEXT, group_key TEXT, ordinal INTEGER, events BLOB NOT NULL,
          row_count INTEGER NOT NULL, output BLOB NOT NULL,
          PRIMARY KEY(pipeline, dataset, group_key), UNIQUE(pipeline, dataset, ordinal)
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

  load(mode: 'read' | 'run' | 'refresh' = 'read'): State {
    const fullRefresh = mode === 'refresh';
    const stored: Stored | Legacy =
      this.path && (mode !== 'read' || existsSync(this.path))
        ? this.withDb(mode === 'read' ? 'read' : 'write', (db) => {
            if (fullRefresh) return empty(this.version(db));
            const row = db.prepare('SELECT state FROM pipelines WHERE name = ?').get(this.name);
            return row ? deserialize(row.state as Uint8Array) : empty();
          })
        : fullRefresh
          ? empty(this.state.version)
          : structuredClone(this.state);
    if ('layout' in stored && stored.layout !== 2 && stored.layout !== 3)
      throw new Error('Unknown checkpoint layout');
    const { version, definitions, cursors, offsets } = stored;
    const keyed = new KeyedTables(
      ('keyed' in stored && stored.keyed) || new Set(),
      (name, keys, part) => this.keyGroups(version, name, keys, part),
      (name, ordinal, visit) => this.scanGroups(version, name, ordinal, visit),
    );
    const tables = new Tables(
      'lengths' in stored ? stored.lengths : new Map(),
      (name, from, to) => this.range(version, name, from, to),
      keyed,
    );
    if ('rows' in stored) {
      for (const [name, rows] of stored.rows) tables.write(name, rows);
    }
    return {
      version,
      definitions,
      cursors,
      offsets,
      tables,
      fullRefresh,
      ...(stored.incarnation && { incarnation: stored.incarnation }),
    };
  }

  staging(state: State) {
    if (this.path) return (state.stage ??= new Staging(this.path, this.name, state.version));
  }

  private keyGroups(version: number, name: string, keys: Iterable<string>, part: 'events' | 'output') {
    const result = new Map<string, KeyGroup>();
    if (!this.path) {
      checkVersion(this.state.version, version);
      const stored = this.groups.get(name);
      for (const key of keys) {
        const group = stored?.get(key);
        if (group)
          result.set(key, {
            ordinal: group.ordinal,
            count: group.count,
            events: part === 'events' ? structuredClone(group.events) : [],
            rows: part === 'output' ? structuredClone(group.rows) : [],
          });
      }
      return result;
    }
    return this.withDb('read', (db) =>
      transaction(db, false, () => {
        checkVersion(this.version(db), version);
        const find = db.prepare(
          `SELECT ordinal,${part} AS data,row_count FROM cdc_groups WHERE pipeline=? AND dataset=? AND group_key=?`,
        );
        for (const key of keys) {
          const group = find.get(this.name, name, key);
          if (group)
            result.set(key, {
              ordinal: Number(group.ordinal),
              count: Number(group.row_count),
              events: part === 'events' ? deserialize(group.data as Uint8Array) : [],
              rows: part === 'output' ? deserialize(group.data as Uint8Array) : [],
            });
        }
        return result;
      }),
    );
  }

  private scanGroups(version: number, name: string, ordinal: number, visit: VisitGroup) {
    if (!this.path) {
      checkVersion(this.state.version, version);
      for (const [key, group] of this.groups.get(name) ?? []) {
        if (group.ordinal >= ordinal && !visit(key, group.ordinal, group.count, () => group.rows)) break;
      }
      return;
    }
    this.withDb('read', (db) =>
      transaction(db, false, () => {
        checkVersion(this.version(db), version);
        // Older node:sqlite readers truncate TEXT at NUL. Quote only on read
        // so existing checkpoints and indexed lookups keep their original keys.
        const scan =
          db.prepare(`SELECT json_quote(group_key) AS key_json,ordinal,row_count,output FROM cdc_groups
          WHERE pipeline=? AND dataset=? AND ordinal>=? ORDER BY ordinal`);
        for (const row of scan.iterate(this.name, name, ordinal)) {
          const key: string = JSON.parse(String(row.key_json));
          if (
            !visit(key, Number(row.ordinal), Number(row.row_count), () =>
              deserialize(row.output as Uint8Array),
            )
          )
            break;
        }
      }),
    );
  }

  private range(version: number, name: string, from: number, to: number): object[] {
    if (!this.path) {
      checkVersion(this.state.version, version);
      return structuredClone(this.rows.get(name)!.slice(from, to));
    }
    // Pin the version and pages in the same read transaction. Release it before yielding to the caller.
    return this.withDb('read', (db) =>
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
    return this.withDb('read', (db) =>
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
    this.withDb('write', (db) =>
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
    if (!existsSync(this.path)) return [];
    return this.withDb('read', (db) =>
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
      db.prepare('DELETE FROM cdc_groups WHERE pipeline = ?').run(this.name);
    }
    const clear = db.prepare('DELETE FROM row_pages WHERE pipeline = ? AND dataset = ?');
    for (const [name, batch] of tables.keyed.pending) {
      if (!batch.start && !refresh) clear.run(this.name, name);
      writeGroups(db, this.name, name, batch.groups);
    }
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
      layout: next.tables.keyed.names.size ? 3 : 2,
      keyed: next.tables.keyed.names,
      version: next.version,
      incarnation: event.fullRefresh ? event.id : (next.incarnation ?? event.id),
      definitions: next.definitions,
      lengths: next.tables.lengths,
      cursors: next.cursors,
      offsets: next.offsets,
    };
    if (!this.path) {
      if (next && stored) {
        checkVersion(this.state.version, next.version - 1);
        const committed = structuredClone(stored);
        // Detach every pending value before publishing any part of the update.
        const pending = structuredClone(next.tables.pending);
        const deltas = structuredClone(next.tables.keyed.pending);
        if (event.fullRefresh) {
          this.rows.clear();
          this.groups.clear();
        }
        for (const [name, { offset, rows }] of pending) {
          if (offset) {
            const existing = this.rows.get(name)!;
            for (const row of rows) existing.push(row);
          } else this.rows.set(name, rows);
        }
        for (const [name, batch] of deltas) {
          this.rows.delete(name);
          const storedGroups = this.groups.get(name) ?? new Map<string, KeyGroup>();
          for (const [key, group] of batch.groups) storedGroups.set(key, group);
          this.groups.set(name, storedGroups);
        }
        this.state = committed;
        if (event.fullRefresh) this.deliveries.clear();
      }
      this.updates.push(structuredClone(event));
      return;
    }
    const data = stored && serialize(stored);
    const commit = (db: DatabaseSync) =>
      transaction(db, true, () => {
        if (next && data) {
          checkVersion(this.version(db), next.version - 1);
          this.writePages(db, next.tables, event.fullRefresh);
          next.stage?.publish();
          db.prepare('INSERT OR REPLACE INTO pipelines(name,version,state) VALUES (?,?,?)').run(
            this.name,
            next.version,
            data,
          );
        }
        db.prepare('INSERT INTO updates(name,event) VALUES (?,?)').run(this.name, JSON.stringify(event));
      });
    if (next?.stage) commit(next.stage.db);
    else this.withDb('write', commit);
  }
}
