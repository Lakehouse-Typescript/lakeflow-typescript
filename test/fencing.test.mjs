import assert from 'node:assert/strict';
import test from 'node:test';
import { join } from 'node:path';
import { temporary } from './temp.mjs';
import { Pipeline, fromRows } from 'lakeflow';
import { mergeIceberg } from 'lakeflow/iceberg';
import { mergeDelta } from 'lakeflow/delta';
import { openWriter, readCheckpoint } from 'lakeflow/checkpoints';
import { SqliteStore } from 'lakeflow/checkpoints/sqlite';
import { LocalTable } from 'iceberg-typescript/table';
import { defineSchema, required } from 'iceberg-typescript';
import { s, createTable, openTable } from 'delta-typescript';

for (const sink of ['delta', 'iceberg']) {
  for (const timing of ['before opening the table', 'after the ownership check']) {
    test(sink + ' rejects a late delivery paused ' + timing, async (t) => {
      const root = temporary(t);
      const path = join(root, 'orders');
      const ledger = join(root, 'ledger');
      const a = new SqliteStore(ledger);
      const b = new SqliteStore(ledger);
      t.after(() => {
        a.close();
        b.close();
      });
      if (sink === 'delta') {
        await createTable(path, s.struct({ id: s.long(), cents: s.integer() }));
      } else {
        await LocalTable.create(path, defineSchema([required('id', 'long'), required('cents', 'int')]), {
          formatVersion: 2,
        });
      }
      const read = async () =>
        sink === 'delta'
          ? (await openTable(path)).read()
          : Array.fromAsync((await LocalTable.open(path)).scan());
      const merge = async (rows, delivery) => {
        if (sink === 'delta') {
          await mergeDelta(await openTable(path), rows, ['id']);
        } else {
          await mergeIceberg(await LocalTable.open(path), rows, ['id']);
        }
        return delivery.token;
      };
      const data = [
        { id: 1n, cents: 100, _change_type: 'insert', _commit_version: 1n },
        { id: 1n, cents: 200, _change_type: 'update_postimage', _commit_version: 2n },
      ];
      function open() {
        const job = new Pipeline('orders', { checkpoint: join(root, 'flow') });
        return { job, feed: job.connect('in', fromRows(data)) };
      }
      const x = open();
      await x.job.run();
      const config = { pipeline: 'out', source: x.job.publicationSource(x.feed), sinks: [sink] };
      const wait = Promise.withResolvers();
      const resume = Promise.withResolvers();
      const first = x.job.publish(
        x.feed,
        await openWriter(a, config),
        async (rows, d) => {
          if (timing === 'before opening the table') {
            wait.resolve();
            await resume.promise;
            return merge(rows, d);
          }
          const table = sink === 'delta' ? await openTable(path) : await LocalTable.open(path);
          const method = sink === 'delta' ? 'merge' : 'mergeInto';
          const delayed = new Proxy(table, {
            get(target, prop) {
              if (prop === method) {
                return async (...args) => {
                  wait.resolve();
                  await resume.promise;
                  return target[method](...args);
                };
              }
              const value = Reflect.get(target, prop);
              return typeof value === 'function' ? value.bind(target) : value;
            },
          });
          if (sink === 'delta') {
            await mergeDelta(delayed, rows, ['id']);
          } else {
            await mergeIceberg(delayed, rows, ['id']);
          }
          return d.token;
        },
        { batchSize: 1 },
      );
      await wait.promise;
      const y = open();
      const next = await openWriter(b, config);
      assert.equal(await y.job.publish(y.feed, next, merge, { batchSize: 1 }), 2);
      assert.equal((await read())[0].cents, 200);
      resume.resolve();
      await assert.rejects(
        first,
        timing === 'before opening the table'
          ? { code: 'FENCED' }
          : /concurrent|conflict|changed|stale|version|snapshot|exist/i,
      );
      assert.equal((await readCheckpoint(b, 'out')).offsets.get(0), 2n);
      assert.equal(await y.job.publish(y.feed, next, merge), 0);
      assert.equal((await read())[0].cents, 200);
    });
  }
}

test('custom sinks can require a live delivery and reject detached work', async () => {
  const { MemoryStore, assertDeliveryCurrent } = await import('lakeflow/checkpoints');
  const db = new MemoryStore();
  const writer = await openWriter(db, { pipeline: 'job', source: 'v1', sinks: ['sink'] });
  const go = Promise.withResolvers();
  let detached;
  await assert.rejects(assertDeliveryCurrent(), { code: 'FENCED' });
  await writer.run({ id: 'a', digest: '1', ranges: [{ partition: 0, from: 0n, to: 1n }] }, async (d) => {
    await assertDeliveryCurrent();
    detached = go.promise.then(assertDeliveryCurrent);
    return d.token;
  });
  go.resolve();
  await assert.rejects(detached, { code: 'FENCED' });
});
