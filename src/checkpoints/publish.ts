import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { deliveryToken, fingerprint, normalize } from './document.js';
import { CheckpointError, name, requireInput, type Awaitable, type Delivery } from './types.js';

export interface Publication {
  /** Pass this value back to writer.run for both first delivery and recovery. */
  readonly receipt: string;
  /** True if this call committed the effect, false if an earlier call already did. */
  readonly written: boolean;
}

export function identity({ pipeline, source, sink, batch, token }: Delivery) {
  name(pipeline, 'Pipeline');
  name(source, 'Source');
  name(sink, 'Sink');
  const { signature } = normalize(batch);
  const receipt = deliveryToken(pipeline, source, sink, signature);
  if (token !== receipt) {
    throw new CheckpointError('CONFLICT', 'The delivery token and batch disagree');
  }
  return { receipt, key: fingerprint(JSON.stringify([pipeline, source, sink, batch.id])) };
}

/** The SQLite subset used by the ADBC adapter. The callback retains the concrete connection type. */
export interface AdbcSqliteConnection {
  readonly autoCommit: boolean;
  setAutoCommit(enabled: boolean): Awaitable<void>;
  execute(sql: string): Awaitable<bigint>;
  query(sql: string): Awaitable<{ readonly numRows: number }>;
  commit(): Awaitable<void>;
  rollback(): Awaitable<void>;
}

export const receiptTable = 'lakehouse_receipts_v1';
export const receiptSchema = `CREATE TABLE IF NOT EXISTS ${receiptTable} (
  batch_key TEXT PRIMARY KEY, token TEXT NOT NULL
)`;
const schema = receiptSchema + ' WITHOUT ROWID';

interface SqliteStatements {
  setup: StatementSync;
  reserve: StatementSync;
  verify: StatementSync;
}

const statements = new WeakMap<DatabaseSync, SqliteStatements>();

function sqliteStatements(db: DatabaseSync): SqliteStatements {
  const cached = statements.get(db);
  if (cached) {
    try {
      // The first transaction may have rolled back the table creation.
      cached.setup.run();
      return cached;
    } catch (error) {
      // close() finalizes statements even when the same DatabaseSync is reopened.
      if ((error as NodeJS.ErrnoException).code !== 'ERR_INVALID_STATE') {
        throw error;
      }
    }
  }
  const setup = db.prepare(schema);
  setup.run();
  const prepared = {
    setup,
    reserve: db.prepare(
      `INSERT INTO ${receiptTable} (batch_key, token) VALUES (?, ?) ON CONFLICT(batch_key) DO NOTHING`,
    ),
    verify: db.prepare(`SELECT 1 FROM ${receiptTable} WHERE batch_key = ? AND token = ?`),
  };
  statements.set(db, prepared);
  return prepared;
}

// Reserve the key with a write before any read. A concurrent owner must either see
// the committed token or retry a busy transaction, even with SQLite deferred BEGIN.
export async function apply(
  tx: Pick<AdbcSqliteConnection, 'execute' | 'query'>,
  { key, receipt }: ReturnType<typeof identity>,
  write: () => Awaitable<unknown>,
  database = 'SQLite',
): Promise<Publication> {
  // Both values are fixed-length hexadecimal strings computed locally by identity().
  const count = await tx.execute(
    `INSERT INTO ${receiptTable} (batch_key, token) VALUES ('${key}', '${receipt}') ON CONFLICT(batch_key) DO NOTHING`,
  );
  requireInput(count === 0n || count === 1n, database + ' must report an exact affected row count');
  if (count === 1n) {
    await write();
  }
  const found = await tx.query(
    `SELECT token FROM ${receiptTable} WHERE batch_key = '${key}' AND token = '${receipt}'`,
  );
  if (found.numRows !== 1) {
    throw new CheckpointError('CONFLICT', 'Expected the original ' + database + ' receipt for this batch');
  }
  return { receipt, written: count === 1n };
}

/** Own one transaction on a dedicated node:sqlite connection. Keep all writes inside the callback. */
export async function publishSqlite(
  db: DatabaseSync,
  delivery: Delivery,
  write: (tx: DatabaseSync) => Awaitable<unknown>,
): Promise<Publication> {
  const { key, receipt } = identity(delivery);
  db.exec('BEGIN IMMEDIATE');
  try {
    const { reserve, verify } = sqliteStatements(db);
    const count = BigInt(reserve.run(key, receipt).changes);
    requireInput(count === 0n || count === 1n, 'SQLite must report an exact affected row count');
    if (count === 1n) {
      await write(db);
    }
    if (!verify.get(key, receipt)) {
      throw new CheckpointError('CONFLICT', 'Expected the original SQLite receipt for this batch');
    }
    db.exec('COMMIT');
    return { receipt, written: count === 1n };
  } catch (cause) {
    // SQLite may have rolled back on its own. Older runtimes omit isTransaction.
    if (db.isTransaction !== false) {
      db.exec('ROLLBACK');
    }
    throw cause;
  }
}

const activeAdbc = new WeakSet<AdbcSqliteConnection>();

/** Own one transaction on a dedicated ADBC SQLite connection initially in autocommit mode. */
export async function publishAdbcSqlite<T extends AdbcSqliteConnection>(
  connection: T,
  delivery: Delivery,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication> {
  const id = identity(delivery);
  if (activeAdbc.has(connection)) {
    throw new CheckpointError('BUSY', 'Finish the current ADBC SQLite publication first');
  }
  requireInput(connection.autoCommit, 'Provide a dedicated SQLite connection in autocommit mode');
  // Two callers can both see autocommit until the schema statement finishes.
  activeAdbc.add(connection);
  try {
    await connection.execute(schema);
    await connection.setAutoCommit(false);
    return await commitAdbc(connection, id, () => write(connection));
  } finally {
    activeAdbc.delete(connection);
  }
}

async function commitAdbc(
  connection: AdbcSqliteConnection,
  id: ReturnType<typeof identity>,
  write: () => Awaitable<unknown>,
): Promise<Publication> {
  let result: Publication;
  try {
    result = await apply(connection, id, write);
    await connection.commit();
  } catch (cause) {
    // Enabling autocommit can commit an open transaction. Leave the connection
    // in manual mode for disposal if rollback itself failed.
    try {
      await connection.rollback();
    } catch (rollback) {
      throw new AggregateError([cause, rollback], 'SQLite rollback failed. Close the connection.', { cause });
    }
    await connection.setAutoCommit(true);
    throw cause;
  }
  await connection.setAutoCommit(true);
  return result;
}
