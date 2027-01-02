import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { MemoryStore, openWriter, publishPostgres } from 'lakeflow/checkpoints';

async function delivery(digest = 'v1') {
  const writer = await openWriter(new MemoryStore(), {
    pipeline: 'orders',
    source: 'input',
    sinks: ['ledger'],
  });
  let result;
  await writer.run({ id: 'one', digest, ranges: [{ partition: 0, from: 0n, to: 1n }] }, (d) => {
    result = d;
    return d.token;
  });
  return result;
}

// Run the shared receipt SQL on a real transactional store. Exercise both
// command-result shapes without requiring a PostgreSQL service in the suite.
function session(t, wire = false) {
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec('CREATE TABLE orders (id TEXT)');
  // Node 22.15 lacks DatabaseSync.isTransaction. Track successful commands
  // in this PostgreSQL test session when SQLite cannot report its status.
  let inTransaction = false;
  const query = (sql) => {
    const rows = sql.startsWith('SELECT pg_advisory_xact_lock')
      ? db
          .prepare(
            "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM sqlite_master WHERE name='lakehouse_receipts_v1')",
          )
          .all()
      : db.prepare(sql).all();
    const command = sql.split(' ')[0];
    if (command === 'BEGIN') {
      inTransaction = true;
    } else if (command === 'COMMIT' || command === 'ROLLBACK') {
      inTransaction = false;
    }
    return wire ? [{ commandTag: command, rows }] : { command, rows };
  };
  const status = () => ((db.isTransaction ?? inTransaction) ? 'T' : 'I');
  return wire
    ? {
        query,
        get readyStatus() {
          return status();
        },
      }
    : { query, getTransactionStatus: status };
}

test('PostgreSQL publication reserves the batch, rolls back effects and reuses receipts across epochs', async (t) => {
  const item = await delivery();
  for (const wire of [true, false]) {
    const db = session(t, wire);
    const add = (tx) => tx.query("INSERT INTO orders VALUES ('a')");
    const rows = () => {
      const result = db.query('SELECT * FROM orders');
      return (wire ? result[0] : result).rows;
    };
    await assert.rejects(
      publishPostgres(db, item, (tx) => {
        add(tx);
        throw new Error('downstream error');
      }),
      /downstream error/,
    );
    assert.equal(rows().length, 0);
    const result = await publishPostgres(db, item, async (tx) => {
      await assert.rejects(publishPostgres(db, item, assert.fail), { code: 'BUSY' });
      return add(tx);
    });
    assert.deepEqual(result, { written: true, receipt: item.token });
    assert.deepEqual(await publishPostgres(db, { ...item, epoch: 2n }, assert.fail), {
      written: false,
      receipt: item.token,
    });
    await assert.rejects(publishPostgres(db, await delivery('changed'), assert.fail), { code: 'CONFLICT' });
    assert.equal(rows().length, 1);
    db.query('BEGIN');
    await assert.rejects(publishPostgres(db, item, assert.fail), { code: 'INVALID' });
    db.query('ROLLBACK');
  }
});

test('managed PostgreSQL sessions keep all work inside the transaction callback', async (t) => {
  const item = await delivery();
  const tx = session(t);
  const database = {
    query: assert.fail,
    async transaction(work) {
      tx.query('BEGIN');
      const result = await work(tx);
      tx.query('COMMIT');
      return result;
    },
  };
  await publishPostgres(database, item, (current) => {
    assert.equal(current, tx);
    return current.query("INSERT INTO orders VALUES ('one')");
  });
  assert.equal((await publishPostgres(database, item, assert.fail)).written, false);
  assert.equal(tx.query('SELECT * FROM orders').rows.length, 1);
  await assert.rejects(publishPostgres({ ...database, rollback: assert.fail }, item, assert.fail), {
    code: 'INVALID',
  });
});

test('a lost commit reply is retried against the durable receipt and rollback failures retain both causes', async (t) => {
  const item = await delivery();
  const db = session(t);
  const client = {
    ...db,
    async query(sql) {
      if (sql === 'ROLLBACK') {
        throw new Error('connection closed');
      }
      const result = db.query(sql);
      if (sql === 'COMMIT') {
        throw new Error('lost reply');
      }
      return result;
    },
  };
  await assert.rejects(
    publishPostgres(client, item, (tx) => tx.query("INSERT INTO orders VALUES ('x')")),
    (error) =>
      error instanceof AggregateError &&
      error.errors[0].message === 'lost reply' &&
      error.errors[1].message === 'connection closed',
  );
  assert.equal((await publishPostgres(db, item, assert.fail)).written, false);
  assert.equal(db.query('SELECT * FROM orders').rows.length, 1);
  await assert.rejects(publishPostgres({ query: assert.fail }, item, assert.fail), { code: 'INVALID' });
  await assert.rejects(publishPostgres(db, { ...item, token: 'changed' }, assert.fail), { code: 'CONFLICT' });
});
