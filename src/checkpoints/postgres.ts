import { apply, identity, receiptSchema, receiptTable, type Publication } from './publish.js';
import { CheckpointError, requireInput, type Awaitable, type Delivery } from './types.js';

interface Result {
  readonly rows: readonly unknown[];
  readonly command?: string;
  readonly commandTag?: string;
}

/** A single checked-out PostgreSQL session, including pg and postgres-protocol. */
export interface PostgresClient {
  query(sql: string): Awaitable<Result | readonly Result[]>;
}

/** A checked-out client exposes the backend's current transaction state. */
export type PostgresSession = PostgresClient &
  ({ readonly readyStatus: string } | { getTransactionStatus(): string | null | undefined });

const active = new WeakSet<PostgresSession>();

/** The managed transaction interface of postgres-database. */
export interface PostgresDatabase<T extends PostgresClient> {
  transaction<R>(work: (transaction: T) => Promise<R>): Promise<R>;
}

async function query(tx: PostgresClient, sql: string): Promise<Result> {
  const result = await tx.query(sql);
  if ('rows' in result) {
    return result;
  }
  requireInput(result.length === 1 && result[0], 'Expected a single PostgreSQL result');
  return result[0];
}

async function publish<T extends PostgresClient>(
  tx: T,
  id: ReturnType<typeof identity>,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication> {
  // Concurrent CREATE TABLE IF NOT EXISTS can race on the new row type.
  // Lock only the initial creation, then use the receipt key to serialize retries.
  const setup = await query(
    tx,
    `SELECT pg_advisory_xact_lock(hashtext(current_schema), hashtext('${receiptTable}'))
    WHERE to_regclass('${receiptTable}') IS NULL`,
  );
  if (setup.rows.length) {
    await query(tx, receiptSchema);
  }
  return apply(
    {
      execute: async (sql) => BigInt((await query(tx, sql + ' RETURNING 1')).rows.length),
      query: async (sql) => ({ numRows: (await query(tx, sql)).rows.length }),
    },
    id,
    () => write(tx),
    'PostgreSQL',
  );
}

/** Commit a receipt and its effect together in a dedicated PostgreSQL session. */
export function publishPostgres<T extends PostgresClient>(
  connection: PostgresDatabase<T>,
  delivery: Delivery,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication>;
export function publishPostgres<T extends PostgresSession>(
  connection: T,
  delivery: Delivery,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication>;
export async function publishPostgres<T extends PostgresClient>(
  connection: (T & PostgresSession) | PostgresDatabase<T>,
  delivery: Delivery,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication> {
  const id = identity(delivery);
  if ('transaction' in connection) {
    requireInput(!('rollback' in connection), 'Provide the database outside a transaction');
    return connection.transaction((tx) => publish(tx, id, write));
  }
  if (active.has(connection)) {
    throw new CheckpointError('BUSY', 'Finish the current PostgreSQL publication first');
  }
  const status = 'readyStatus' in connection ? connection.readyStatus : connection.getTransactionStatus?.();
  requireInput(status === 'I', 'Provide an idle PostgreSQL client');
  active.add(connection);
  try {
    await query(connection, 'BEGIN');
    return await commit(connection, id, write);
  } finally {
    active.delete(connection);
  }
}

async function commit<T extends PostgresSession>(
  connection: T,
  id: ReturnType<typeof identity>,
  write: (tx: T) => Awaitable<unknown>,
): Promise<Publication> {
  try {
    const result = await publish(connection, id, write);
    const resultTag = await query(connection, 'COMMIT');
    requireInput(
      (resultTag.commandTag ?? resultTag.command) === 'COMMIT',
      'Expected a PostgreSQL commit acknowledgement',
    );
    return result;
  } catch (cause) {
    try {
      await query(connection, 'ROLLBACK');
    } catch (rollback) {
      throw new AggregateError([cause, rollback], 'PostgreSQL rollback failed. Close the connection.', {
        cause,
      });
    }
    throw cause;
  }
}
