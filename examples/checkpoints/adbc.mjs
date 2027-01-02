import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { openDatabase, transfer } from 'adbc-typescript';
import { sqlite } from 'adbc-typescript/sqlite';
import { fingerprint, openWriter, publishAdbcSqlite, publishFile } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const dir = await mkdtemp(join(tmpdir(), 'publish-stations-'));
const sourceDb = await openDatabase(sqlite({ filename: ':memory:' }));
const targetDb = await openDatabase(sqlite({ filename: join(dir, 'output.db') }));
const store = new SqliteStore(join(dir, 'checkpoint.db'));
try {
  const source = await sourceDb.connect();
  await source.execute('CREATE TABLE stations (id INTEGER)');
  await source.execute('INSERT INTO stations VALUES (9007199254740993)');
  const settings = { pipeline: 'stations', source: 'eu/v1', sinks: ['database', 'archive'] };
  const csv = 'id\n9007199254740993\n';
  const batch = {
    id: 'stations-1',
    digest: fingerprint(csv),
    ranges: [{ partition: 0, from: 0n, to: 1n }],
  };
  const lost = new Set(settings.sinks);
  const writes = [];
  async function run() {
    const writer = await openWriter(store, settings);
    const connection = await targetDb.connect();
    try {
      return await writer.run(batch, async (delivery) => {
        const result =
          delivery.sink === 'database'
            ? await publishAdbcSqlite(connection, delivery, (tx) =>
                transfer(source, 'SELECT * FROM stations', tx, 'stations'),
              )
            : await publishFile(join(dir, 'stations-1.csv'), delivery, csv);
        if (result.written) {
          writes.push(delivery.sink);
        }
        if (lost.delete(delivery.sink)) {
          throw new Error('reply lost');
        }
        return result.receipt;
      });
    } finally {
      await connection.close();
    }
  }
  await assert.rejects(run(), /reply lost/);
  await assert.rejects(run(), /reply lost/);
  const result = await run();
  assert.equal(result.offsets.get(0), 1n);
  assert.deepEqual(writes, settings.sinks);
  const target = await targetDb.connect();
  const rows = await target.query('SELECT id FROM stations');
  assert.equal(rows.numRows, 1);
  assert.equal(rows.toArray()[0].id, 9007199254740993n);
  console.log('Reopened twice, published one SQL row and one CSV file.');
} finally {
  store.close();
  await sourceDb.close();
  await targetDb.close();
  await rm(dir, { recursive: true, force: true });
}
