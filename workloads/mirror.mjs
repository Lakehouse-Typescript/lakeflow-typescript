import assert from 'node:assert/strict';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SparkSession } from 'spark-typescript/sql';
import { syncDeltaToIceberg } from 'xtable-typescript';

const byId = (a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);

export function prepare(size) {
  const orders = Array.from({ length: size }, (_, i) => ({
    id: 9007199254740993n + BigInt(i),
    channel: ['shop', 'web', 'kiosk'][i % 3],
    cents: i % 13 === 0 ? -500 : 100 + ((i * 43) % 9000),
    note: i % 7 === 0 ? '配送' : null,
  }));
  const original = structuredClone(orders);
  const current = original
    .filter((row) => row.cents >= 0)
    .map((row) => (row.channel === 'web' ? { ...row, note: 'reconciled' } : row));
  return {
    async run({ stage, dir }) {
      const path = join(dir, 'orders');
      const spark = new SparkSession();
      try {
        const first = await stage('write Delta', () =>
          createTable(
            path,
            s.struct({
              id: s.long(),
              channel: s.string(),
              cents: s.integer(),
              note: s.string().nullable(),
            }),
            { rows: orders },
          ),
        );
        const initial = await stage('create mirror', () => syncDeltaToIceberg(path));
        await stage('correct and delete', async () => {
          const updated = await first.update({ where: "channel = 'web'", values: { note: 'reconciled' } });
          await updated.delete({ where: 'cents < 0' });
        });
        const next = await stage('sync changes', () => syncDeltaToIceberg(path));
        const repeat = await stage('repeat sync', () => syncDeltaToIceberg(path));
        const web = await stage('Spark projection', () =>
          spark.read.delta(path).filter("channel = 'web'").select('id', 'note').collect(),
        );
        const mirror = await LocalTable.open(join(path, '_iceberg'));
        const rows = await stage('scan current', () => Array.fromAsync(mirror.scan()));
        const prior = await stage('scan historical', () =>
          Array.fromAsync(mirror.scan({ snapshotId: initial.snapshotId })),
        );
        return { initial, next, repeat, web, rows, prior };
      } finally {
        await spark.stop();
      }
    },
    verify({ initial, next, repeat, web, rows, prior }) {
      assert.deepEqual([initial.status, next.status, repeat.status], ['created', 'updated', 'up-to-date']);
      assert.notEqual(initial.snapshotId, next.snapshotId);
      assert.equal(next.snapshotId, repeat.snapshotId);
      assert.deepEqual(prior.sort(byId), original);
      assert.deepEqual(rows.sort(byId), current);
      assert.deepEqual(
        web.map(([id, note]) => ({ id, note })).sort(byId),
        current.filter((row) => row.channel === 'web').map(({ id, note }) => ({ id, note })),
      );
      return { historical: prior.length, current: rows.length, projected: web.length, resync: repeat.status };
    },
  };
}
