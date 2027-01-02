import { existsSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { serialize, deserialize } from 'node:v8';
import { BranchError, type State } from './model.js';

function find(db: DatabaseSync, name: string): State | undefined {
  const data = db.prepare('SELECT body FROM branches WHERE name=?').get(name);
  return data && deserialize(data.body as Uint8Array);
}

function workspaceError(error: unknown): never {
  if ((error as { errcode?: number }).errcode === 5) {
    throw new BranchError('BUSY', 'Workspace is in use. Retry after the current operation finishes.', {
      cause: error,
    });
  }
  throw error;
}

// Bind a handle to the committed identity without taking the operation lease.
// A regular connection lets SQLite recover a hot journal after a process exit.
export function branchId(directory: string, name: string): string | null {
  const path = join(directory, 'branches.sqlite');
  if (!existsSync(path)) {
    return null;
  }
  const db = new DatabaseSync(path);
  try {
    try {
      const row = db.prepare('SELECT id FROM branch_ids WHERE name=?').get(name);
      if (row) {
        return String(row.id);
      }
    } catch (error) {
      // An earlier workspace can have only the original two-column table.
      if ((error as { errcode?: number }).errcode !== 1) {
        throw error;
      }
      if (!db.prepare("SELECT 1 FROM sqlite_schema WHERE name='branches'").get()) {
        return null;
      }
    }
    return find(db, name)?.id ?? null;
  } catch (error) {
    workspaceError(error);
  } finally {
    db.close();
  }
}

export class Journal {
  constructor(readonly db: DatabaseSync) {
    db.exec('PRAGMA synchronous = FULL');
    if (db.prepare("SELECT 1 FROM sqlite_schema WHERE name='branch_ids'").get()) {
      return;
    }
    // Older writers replace the serialized state directly. Invalidate the
    // compact lookup on every change, including a same-name replacement.
    db.exec(`BEGIN IMMEDIATE;
      CREATE TABLE IF NOT EXISTS branches(name TEXT PRIMARY KEY, body BLOB NOT NULL);
      CREATE TABLE IF NOT EXISTS files(
        ref TEXT NOT NULL, key TEXT NOT NULL, modified INTEGER NOT NULL, body BLOB NOT NULL,
        PRIMARY KEY(ref,key)
      ) WITHOUT ROWID;
      CREATE TABLE branch_ids(name TEXT PRIMARY KEY, id TEXT NOT NULL) WITHOUT ROWID;
      CREATE TRIGGER forget_insert AFTER INSERT ON branches BEGIN
        DELETE FROM branch_ids WHERE name=NEW.name;
      END;
      CREATE TRIGGER forget_update AFTER UPDATE ON branches BEGIN
        DELETE FROM branch_ids WHERE name IN (OLD.name,NEW.name);
      END;
      CREATE TRIGGER forget_delete AFTER DELETE ON branches BEGIN
        DELETE FROM branch_ids WHERE name=OLD.name;
      END;
      COMMIT;`);
  }

  find(name: string): State | undefined {
    return find(this.db, name);
  }
  list(): State[] {
    return this.db
      .prepare('SELECT body FROM branches ORDER BY name')
      .all()
      .map((row) => deserialize(row.body as Uint8Array));
  }
  save(state: State) {
    // A savepoint also works inside the transaction staging Delta files.
    const bytes = serialize(state);
    this.db.exec('SAVEPOINT save_branch');
    try {
      this.db.prepare('INSERT OR REPLACE INTO branches VALUES (?,?)').run(state.name, bytes);
      this.db.prepare('INSERT INTO branch_ids VALUES (?,?)').run(state.name, state.id);
      this.db.exec('RELEASE save_branch');
    } catch (error) {
      this.db.exec('ROLLBACK TO save_branch; RELEASE save_branch');
      throw error;
    }
  }
  async transaction<T>(work: () => Promise<T>): Promise<T> {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = await work();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }
  async remove(state: State) {
    await this.transaction(async () => {
      const del = this.db.prepare('DELETE FROM files WHERE ref=?');
      for (const entry of state.entries) {
        del.run(entry.ref);
      }
      this.db.prepare('DELETE FROM branches WHERE name=?').run(state.name);
    });
  }
}

// A second SQLite connection holds the workspace lease while the journal
// commits progress before and after each external publication. Process exit
// releases the lease automatically, including after a hard kill.
export function lease(directory: string) {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const lock = new DatabaseSync(join(directory, 'lease.sqlite'));
  try {
    try {
      lock.exec('BEGIN IMMEDIATE');
    } catch (error) {
      workspaceError(error);
    }
    const db = new DatabaseSync(join(directory, 'branches.sqlite'));
    try {
      return {
        journal: new Journal(db),
        close() {
          try {
            db.close();
          } finally {
            lock.close();
          }
        },
      };
    } catch (error) {
      db.close();
      throw error;
    }
  } catch (error) {
    lock.close();
    throw error;
  }
}

export async function locked<T>(directory: string, fn: (journal: Journal) => Promise<T>): Promise<T> {
  const session = lease(directory);
  try {
    return await fn(session.journal);
  } finally {
    session.close();
  }
}
