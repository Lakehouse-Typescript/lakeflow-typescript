import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { CheckpointError, type CheckpointStore, type VersionedValue } from './types.js';

/** File-backed CAS. Each write is a single SQLite transaction with FULL synchronization. */
export class SqliteStore implements CheckpointStore {
  readonly #db: DatabaseSync;
  readonly #select: StatementSync;
  readonly #current: StatementSync;
  readonly #insert?: StatementSync;
  readonly #update?: StatementSync;
  #closed = false;

  constructor(path: string, options: { readOnly?: boolean } = {}) {
    this.#db = new DatabaseSync(path, { readOnly: options.readOnly ?? false });
    try {
      this.#db.exec('PRAGMA busy_timeout = 5000');
      if (!options.readOnly) {
        this.#db.exec(`
          PRAGMA journal_mode = WAL;
          PRAGMA synchronous = FULL;
          CREATE TABLE IF NOT EXISTS lakehouse_checkpoints_v1 (
            pipeline TEXT PRIMARY KEY, version TEXT NOT NULL, value TEXT NOT NULL
          ) WITHOUT ROWID;
        `);
        this.#insert = this.#db.prepare(`
          INSERT INTO lakehouse_checkpoints_v1 (pipeline, version, value)
          VALUES (?, '1', ?) ON CONFLICT(pipeline) DO NOTHING
        `);
        this.#update = this.#db.prepare(`
          UPDATE lakehouse_checkpoints_v1 SET version = ?, value = ?
          WHERE pipeline = ? AND version = ?
        `);
      }
      this.#select = this.#db.prepare(
        'SELECT version, value FROM lakehouse_checkpoints_v1 WHERE pipeline = ?',
      );
      this.#current = this.#db.prepare(
        'SELECT 1 FROM lakehouse_checkpoints_v1 WHERE pipeline = ? AND version = ?',
      );
    } catch (error) {
      this.#db.close();
      throw error;
    }
  }

  read(key: string): VersionedValue | undefined {
    const row = this.#select.get(key);
    if (!row) {
      return;
    }
    if (typeof row.version !== 'string' || !/^[1-9]\d*$/.test(row.version) || typeof row.value !== 'string') {
      throw new CheckpointError('CORRUPT', 'Invalid checkpoint row');
    }
    return { version: BigInt(row.version), value: row.value };
  }

  isCurrent(key: string, version: bigint): boolean {
    return this.#current.get(key, String(version)) !== undefined;
  }

  compareAndSwap(key: string, expected: bigint | undefined, value: string): boolean {
    if (!this.#insert || !this.#update) {
      throw new CheckpointError('INVALID', 'Store is read-only');
    }
    const result =
      expected === undefined
        ? this.#insert.run(key, value)
        : this.#update.run(String(expected + 1n), value, key, String(expected));
    return result.changes === 1;
  }

  close(): void {
    if (!this.#closed) {
      this.#db.close();
      this.#closed = true;
    }
  }

  [Symbol.dispose](): void {
    this.close();
  }
}
