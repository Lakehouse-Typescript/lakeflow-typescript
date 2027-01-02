import { DatabaseSync } from 'node:sqlite';
import { join } from 'node:path';
import { openWriter, publishFile, publishSqlite } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const [dir, crash] = process.argv.slice(2);
const store = new SqliteStore(join(dir, 'positions.db'));
const db = new DatabaseSync(join(dir, 'output.db'));
const writer = await openWriter(store, { pipeline: 'stations', source: 'eu', sinks: ['db', 'map'] });
const batch = { id: 'stations-v1', digest: 'revision-2', ranges: [{ partition: 0, from: 0n, to: 2n }] };
try {
  await writer.run(batch, async (delivery) => {
    const { sink } = delivery;
    const result =
      sink === 'db'
        ? await publishSqlite(db, delivery, (tx) => {
            tx.exec('CREATE TABLE stations (id TEXT)');
            tx.prepare('INSERT INTO stations VALUES (?)').run('9007199254740993');
          })
        : await publishFile(join(dir, 'map.bin'), delivery, Uint8Array.of(2, 3, 5));
    console.log(sink, result.written);
    if (crash === sink) {
      process.kill(process.pid, 'SIGKILL');
    }
    return result.receipt;
  });
} finally {
  db.close();
  store.close();
}
