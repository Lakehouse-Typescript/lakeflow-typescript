import assert from 'node:assert/strict';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { Pipeline, fromRows } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

for (const mode of ['memory', 'sqlite']) {
  test(`grouped totals read just the latest rows and roll back together in ${mode}`, async (t) => {
    const options = mode === 'sqlite' ? { checkpoint: join(temporary(t), 'groups.sqlite') } : {};
    const input = [
      { shop: 'a', product: 1n, amount: 10 },
      { shop: 'b', product: 2n, amount: 7 },
      { shop: 'a', product: 1n, amount: 5 },
      { shop: 'a', product: '1', amount: 4 },
    ];
    let fail = false;
    let calls = 0;
    function open() {
      const p = new Pipeline('orders', options);
      const feed = p.connect('feed', fromRows(input));
      const grouped = p.aggregateByKey(
        'totals',
        feed,
        ['shop', 'product'],
        { sum: 0, labels: [] },
        (acc, row) => {
          calls++;
          assert.deepEqual(Object.keys(acc), ['sum', 'labels']);
          acc.labels.push(row.shop);
          return { ...acc, sum: acc.sum + row.amount };
        },
        { batchSize: 2 },
      );
      p.materializedView('report', [grouped], (rows) => {
        if (fail) throw new Error('report failed');
        return rows.map(({ sum }) => ({ sum }));
      });
      return p;
    }
    let p = open();
    const first = await p.run();
    assert.deepEqual(first.metrics[1], {
      dataset: 'totals',
      evaluated: 4,
      written: 3,
      total: 3,
      dropped: 0,
      expectations: [],
    });
    assert.deepEqual(p.read('totals'), [
      { shop: 'a', product: 1n, sum: 15, labels: ['a', 'a'] },
      { shop: 'b', product: 2n, sum: 7, labels: ['b'] },
      { shop: 'a', product: '1', sum: 4, labels: ['a'] },
    ]);
    input.push({ shop: 'b', product: 2n, amount: 11 });
    if (mode === 'sqlite') p = open();
    fail = true;
    await assert.rejects(p.run(), /report failed/);
    assert.equal(p.read('totals')[1].sum, 7);
    fail = false;
    const next = await p.run();
    assert.equal(next.metrics[1].written, 1);
    assert.equal(next.metrics[1].evaluated, 1);
    assert.deepEqual(p.read('report'), [{ sum: 15 }, { sum: 18 }, { sum: 4 }]);
    assert.equal(calls, 6);
    assert.equal((await p.run()).metrics[1].written, 0);
    assert.equal(calls, 6);
    await p.run({ fullRefresh: true });
    assert.equal(calls, 11);
    assert.deepEqual(p.read('report'), [{ sum: 15 }, { sum: 18 }, { sum: 4 }]);
  });
}

test('one new row touches just its group after a SQLite restart', async (t) => {
  const checkpoint = join(temporary(t), 'groups.sqlite');
  let count = 10000;
  function open() {
    const p = new Pipeline('incremental', { checkpoint });
    const rows = p.connect('orders', {
      id: 'test',
      read(offset = 0) {
        return {
          rows: Array.from({ length: count - offset }, (_, i) => ({ id: (offset + i) % 10000 })),
          cursor: count,
        };
      },
    });
    p.aggregateByKey('totals', rows, ['id'], { n: 0 }, (a) => ({ n: a.n + 1 }));
    return p;
  }
  await open().run();
  const db = new DatabaseSync(checkpoint);
  t.after(() => db.close());
  db.exec(`UPDATE cdc_groups SET output=x'00' WHERE ordinal=1;
    UPDATE row_pages SET data=x'00' WHERE dataset='orders' AND end_row=1024;
    CREATE TABLE touched(ordinal INTEGER);
    CREATE TRIGGER track AFTER UPDATE ON cdc_groups BEGIN INSERT INTO touched VALUES(NEW.ordinal); END;`);
  count++;
  const p = open();
  const change = await p.run();
  assert.equal(change.metrics[1].total, 10000);
  assert.equal(change.metrics[1].written, 1);
  assert.deepEqual([...p.rows('totals', { limit: 1 })], [{ id: 0, n: 2 }]);
  assert.equal((await p.run()).metrics[1].evaluated, 0);
  assert.deepEqual(
    db
      .prepare('SELECT ordinal FROM touched')
      .all()
      .map((r) => r.ordinal),
    [0],
  );
});

test('grouped aggregates validate keys, row shape and grouping revisions', async (t) => {
  const opts = { checkpoint: join(temporary(t), 'checks.sqlite') };
  const p = new Pipeline('validation', opts);
  const feed = p.connect('feed', fromRows([{ id: 2, other: 'x' }]));
  const identity = (a) => a;
  assert.throws(() => p.aggregateByKey('a', feed, [], {}, identity), /distinct keys/);
  assert.throws(() => p.aggregateByKey('a', feed, ['id', 'id'], {}, identity), /distinct keys/);
  assert.throws(() => p.aggregateByKey('a', feed, ['id'], { id: 0 }, identity), /distinct from/);
  assert.throws(() => p.aggregateByKey('a', feed, ['id'], {}, identity, { batchSize: 0 }), /positive/);
  let output = { n: 1 };
  p.aggregateByKey('a', feed, ['id'], {}, () => output);
  await p.run();
  output = null;
  await assert.rejects(p.run({ fullRefresh: true }), /accumulator record/);
  output = { id: 3 };
  await assert.rejects(p.run({ fullRefresh: true }), /distinct from/);
  const changed = new Pipeline('validation', opts);
  changed.aggregateByKey(
    'a',
    changed.connect('feed', fromRows([{ id: 2, other: 'x' }])),
    ['other'],
    {},
    identity,
  );
  await assert.rejects(changed.run(), /Definition changed/);
  await changed.run({ fullRefresh: true });
  assert.deepEqual(changed.read('a'), [{ other: 'x' }]);
});
