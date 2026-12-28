import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, expect } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

for (const durable of [false, true]) {
  test('replay an incremental view after a failed update, durable=' + durable, async (t) => {
    const checkpoint = durable ? join(temporary(t), 'sales.sqlite') : undefined;
    let latest = 1;
    let blocked = false;
    const versions = [
      { a: [1], b: [2] },
      { a: [], b: [4, 5], c: [7] },
      { a: [8], b: [4, 5], c: [7] },
    ];
    const cursors = [];
    const source = {
      id: 'sales',
      poll(cursor) {
        cursors.push(cursor);
        const next = versions[latest - 1];
        const prior = versions[cursor - 1] ?? {};
        return {
          cursor: latest,
          updates: Object.entries(next)
            .filter(([key, values]) => String(prior[key]) !== String(values))
            .map(([key, values]) => ({ key, rows: values.map((n) => ({ n })) })),
        };
      },
    };
    function open() {
      const p = new Pipeline('totals', { checkpoint });
      const sales = p.incrementalView('sales', source, {
        expectations: [expect('positive', ({ n }) => n > 0, 'fail')],
      });
      p.materializedView('copy', [sales], (rows) => {
        if (blocked) throw new Error('blocked');
        return rows;
      });
      return p;
    }
    let pipeline = open();
    await pipeline.run();
    latest++;
    blocked = true;
    await assert.rejects(pipeline.run(), /blocked/);
    if (durable) pipeline = open();
    assert.deepEqual(pipeline.read('sales'), [{ n: 1 }, { n: 2 }]);
    blocked = false;
    await pipeline.run();
    assert.deepEqual(pipeline.read('copy'), [{ n: 4 }, { n: 5 }, { n: 7 }]);
    latest++;
    const update = await pipeline.run();
    assert.equal(update.metrics[0].written, 1);
    assert.equal(update.metrics[0].total, 4);
    assert.deepEqual(pipeline.read('copy'), [{ n: 8 }, { n: 4 }, { n: 5 }, { n: 7 }]);
    assert.equal((await pipeline.run()).metrics[0].written, 0);
    await pipeline.run({ fullRefresh: true });
    assert.deepEqual(cursors, [undefined, 1, 1, 2, 3, undefined]);
  });
}
test('a repeated replacement key fails before publication', async () => {
  const p = new Pipeline('repeated');
  const change = { key: 'a', rows: [{ amount: 5 }] };
  p.incrementalView('sales', { id: 'v', poll: () => ({ cursor: 1, updates: [change, change] }) });
  await assert.rejects(p.run(), /distinct view keys/);
  assert.throws(() => p.read('sales'), /No committed/);
});

for (const durable of [false, true]) {
  test('a malformed view key leaves the cursor and downstream rows intact, durable=' + durable, async (t) => {
    const checkpoint = durable ? join(temporary(t), 'keys.sqlite') : undefined;
    const cursors = [];
    let updates = [
      { key: 'shop-\ufffd', rows: [{ amount: 10 }] },
      { key: 'shop-🚚', rows: [{ amount: 20 }] },
    ];
    function open() {
      const p = new Pipeline('orders', { checkpoint });
      const sales = p.incrementalView('sales', {
        id: 'sales',
        poll(cursor) {
          cursors.push(cursor);
          return { cursor: (cursor ?? 0) + 1, updates };
        },
      });
      p.materializedView('copy', [sales], (rows) => rows);
      return p;
    }
    let p = open();
    await p.run();
    for (const key of ['shop-\ud880', 'shop-\udfff']) {
      updates = [
        { key: 'shop-🚚', rows: [] },
        { key, rows: [{ amount: 99 }] },
      ];
      await assert.rejects(p.run(), /well-formed Unicode/);
      if (durable) p = open();
      assert.deepEqual(p.read('sales'), [{ amount: 10 }, { amount: 20 }]);
      assert.deepEqual(p.read('copy'), p.read('sales'));
    }
    updates = [{ key: 'shop-🚚', rows: [{ amount: 21 }] }];
    await p.run();
    assert.deepEqual(p.read('copy'), [{ amount: 10 }, { amount: 21 }]);
    assert.deepEqual(cursors, [undefined, 1, 1, 1]);
  });
}

test('pipeline and dataset names identify distinct SQLite records', () => {
  assert.throws(() => new Pipeline('sales-\ud800'), /well-formed Unicode/);
  const p = new Pipeline('sales-🚚');
  assert.throws(() => p.createStreamingTable('jobs-\udfff'), /well-formed Unicode/);
});

test('SQLite scans keep a view key distinct from its prefix across replacements and deletes', async (t) => {
  const checkpoint = join(temporary(t), 'keys.sqlite');
  const prefix = 'shop-🚚';
  const suffix = prefix + '\0west';
  const batches = [
    [
      [prefix, 10],
      [suffix, 20],
    ],
    [
      [suffix, 21],
      [prefix, 11],
    ],
    [[prefix, null]],
    [
      [prefix, 12],
      [suffix, null],
    ],
  ];
  function open() {
    const p = new Pipeline('orders', { checkpoint });
    const sales = p.incrementalView('sales', {
      id: 'sales',
      poll(cursor = 0) {
        const updates = batches[cursor].map(([key, amount]) => ({
          key,
          rows: amount === null ? [] : [{ amount }],
        }));
        return { cursor: cursor + 1, updates };
      },
    });
    p.materializedView('copy', [sales], (rows) => rows);
    return p;
  }
  for (const amounts of [[10, 20], [11, 21], [21], [12]]) {
    await open().run();
    const p = open();
    assert.deepEqual(
      p.read('sales'),
      amounts.map((amount) => ({ amount })),
    );
    assert.deepEqual(p.read('copy'), p.read('sales'));
  }
});

test('a view captures each key once before checking rows', async () => {
  const p = new Pipeline('orders');
  let reads = 0;
  const row = {
    get key() {
      return ++reads === 1 ? 'order' : 'other';
    },
    rows: [{ amount: 4 }],
  };
  p.incrementalView('sales', { id: 'v', poll: () => ({ cursor: 1, updates: [row] }) });
  await p.run();
  assert.equal(reads, 1);
  assert.deepEqual(p.read('sales'), [{ amount: 4 }]);
});
