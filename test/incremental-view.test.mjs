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
