// Run with postgres-database installed alongside LakeFlow.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Postgres } from 'postgres-database';
import { createPlan, runCheckpointReplay } from 'lakeflow/replay';
import { openWriter, publishFile, publishPostgres } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const dir = await mkdtemp(join(tmpdir(), 'order-replay-'));
const plan = createPlan(
  [
    { id: '42', revision: 2, cents: 1250 },
    { id: '42', revision: 1, cents: 900 },
    { id: '75', revision: 1, cents: 700 },
  ],
  { lostAckRate: 1, restartRate: 1, duplicateRate: 1 },
);
let db, store, writer;
try {
  const result = await runCheckpointReplay(
    plan,
    {
      version: 'orders/v1',
      loseAckAt: 'balances',
      async open(source, restart) {
        if (restart) {
          const { pending } = await writer.snapshot();
          assert.deepEqual([...pending.receipts.keys()], ['archive']);
          store.close();
          await db.close();
        }
        db = await Postgres.open(join(dir, 'pg'));
        await db.exec('CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, revision INT, cents INT)');
        store = new SqliteStore(join(dir, 'progress.sqlite'));
        writer = await openWriter(store, { pipeline: 'orders', source, sinks: ['archive', 'balances'] });
        return writer;
      },
      publish(row, delivery, step) {
        if (delivery.sink === 'archive') {
          return publishFile(join(dir, step.index + '.json'), delivery, JSON.stringify(row));
        }
        return publishPostgres(db, delivery, (tx) =>
          tx.query(
            `
        INSERT INTO orders VALUES ($1, $2, $3) ON CONFLICT (id) DO UPDATE
        SET revision = excluded.revision, cents = excluded.cents
        WHERE excluded.revision > orders.revision
      `,
            [row.id, row.revision, row.cents],
          ),
        );
      },
      async read() {
        return (await db.query('SELECT * FROM orders ORDER BY id')).rows;
      },
    },
    { key: (row) => row.id, revision: (row) => row.revision },
  );
  assert(result.ok);
  assert.equal(result.publications, 9);
  assert.equal((await db.query('SELECT * FROM lakehouse_receipts_v1')).rows.length, 3);
  console.log('Recovered', result.actualRows, 'balances after', result.restarts, 'restarts.');
} finally {
  store?.close();
  await db?.close();
  await rm(dir, { recursive: true, force: true });
}
