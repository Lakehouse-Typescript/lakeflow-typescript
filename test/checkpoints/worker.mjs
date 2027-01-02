import { DatabaseSync } from 'node:sqlite';
import { join } from 'node:path';
import { openWriter } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';

const [, , dir, mode] = process.argv;
const store = new SqliteStore(join(dir, 'positions.sqlite'));
const db = new DatabaseSync(join(dir, 'effects.sqlite'));
db.exec(`
  PRAGMA journal_mode=WAL;
  PRAGMA synchronous=FULL;
  CREATE TABLE IF NOT EXISTS attempts (sink TEXT, token TEXT);
  CREATE TABLE IF NOT EXISTS effects (token TEXT PRIMARY KEY, sink TEXT, value TEXT);
`);
const write = db.prepare('INSERT INTO effects VALUES (?,?,?) ON CONFLICT(token) DO NOTHING');
const log = db.prepare('INSERT INTO attempts VALUES (?,?)');
const writer = await openWriter(store, {
  pipeline: 'orders',
  source: 'us/orders@2',
  sinks: ['stock', 'ledger'],
});
const input = {
  id: '1',
  digest: 'data-v1',
  state: Uint8Array.of(55),
  ranges: [{ partition: 0, from: 0n, to: 3n }],
};
await writer.run(input, ({ token, sink }) => {
  log.run(sink, token);
  write.run(token, sink, '9007199254740993');
  if (mode === 'kill' && sink === 'ledger') {
    process.kill(process.pid, 'SIGKILL');
  }
  return sink + '/receipt';
});
db.close();
store.close();
