import { createTable, s } from 'delta-typescript';
import { deltaChanges } from 'lakeflow/delta';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, fromRows } from 'lakeflow';
import { temporary } from './temp.mjs';

for (const mode of ['memory', 'sqlite']) {
  test(`grouped dates retain exact instants, key types and amounts in ${mode}`, async (t) => {
    const options = mode === 'sqlite' ? { checkpoint: join(temporary(t), 'groups.sqlite') } : {};
    const text = '2028-02-29T00:00:00.001Z';
    const epoch = Date.parse(text);
    const large = 9007199254740993n;
    const items = [
      { currency: 'USD', due: new Date(text), paid: large },
      { currency: 'USD', due: new Date('2028-02-28T19:00:00.001-05:00'), paid: 1n },
      { currency: 'JPY', due: new Date(text), paid: 0n },
      { currency: 'USD', due: new Date(epoch + 1), paid: 2n },
      { currency: 'USD', due: text, paid: 3n },
      { currency: 'USD', due: epoch, paid: 4n },
      { currency: 'USD', due: new Date(text), paid: 5n },
    ];
    function open() {
      const p = new Pipeline('installments', options);
      const feed = p.connect('feed', fromRows(items));
      p.aggregateByKey(
        'totals',
        feed,
        ['currency', 'due'],
        { sum: 0n },
        (acc, row) => {
          assert.deepEqual(Object.keys(acc), ['sum']);
          acc.sum += row.paid;
          return acc;
        },
        { batchSize: 2 },
      );
      return p;
    }
    const first = open();
    const update = await first.run();
    assert.equal(update.metrics[1].written, 5);
    assert.equal(update.metrics[1].total, 5);
    const expected = [
      { currency: 'USD', due: new Date(text), sum: large + 6n },
      { currency: 'JPY', due: new Date(text), sum: 0n },
      { currency: 'USD', due: new Date(epoch + 1), sum: 2n },
      { currency: 'USD', due: text, sum: 3n },
      { currency: 'USD', due: epoch, sum: 4n },
    ];
    assert.deepEqual(first.read('totals'), expected);
    first.read('totals')[0].due.setTime(0);
    const again = mode === 'sqlite' ? open() : first;
    items.push({ currency: 'USD', due: new Date(text), paid: 2n });
    items.push({ currency: 'USD', due: new Date(NaN), paid: 3n });
    await assert.rejects(again.run(), /Invalid.*due/);
    assert.deepEqual(again.read('totals'), expected);
    items.at(-1).due = new Date(text);
    const retry = mode === 'sqlite' ? open() : again;
    const resumed = await retry.run();
    assert.equal(resumed.metrics[1].evaluated, 2);
    assert.equal(resumed.metrics[1].written, 1);
    expected[0].sum += 5n;
    assert.deepEqual(retry.read('totals'), expected);
    assert.equal((await retry.run()).metrics[1].written, 0);
  });

  test(`hot and evicted groups keep independent nested accumulators in ${mode}`, async (t) => {
    const checkpoint = join(temporary(t), 'groups.sqlite');
    const items = [];
    const scratch = { count: 0, ids: [] };
    function open() {
      const p = new Pipeline('groups', mode === 'sqlite' ? { checkpoint } : {});
      const feed = p.connect('feed', fromRows(items));
      const totals = p.aggregateByKey(
        'totals',
        feed,
        ['id'],
        { count: 0, ids: [] },
        (acc, row) => {
          // A reducer may reuse a scratch record across different keys.
          scratch.count = acc.count + 1;
          acc.ids.push(row.seq);
          scratch.ids = acc.ids;
          return scratch;
        },
        { batchSize: 3 },
      );
      p.materializedView('report', [totals], (rows) => rows);
      return p;
    }
    const groups = new Map();
    let pipeline = open();
    for (const keys of ['abaabbbaaabba', 'bcacbcbdcdeeffagababaaabbb']) {
      const counts = new Set(keys);
      for (const id of keys) {
        const seq = items.length;
        items.push({ id, seq });
        if (!groups.has(id)) groups.set(id, { id, ids: [], count: 0 });
        groups.get(id).count++;
        groups.get(id).ids.push(seq);
      }
      const update = await pipeline.run();
      assert.equal(update.metrics[1].written, counts.size);
      assert.equal(update.metrics[1].total, groups.size);
      assert.deepEqual(pipeline.read('totals'), [...groups.values()]);
      assert.deepEqual(pipeline.read('report'), [...groups.values()]);
      if (mode === 'sqlite') pipeline = open();
    }
  });
}

test('group keys reflect the latest signed zero across page boundaries', async () => {
  const data = [{ ['__proto__']: 0 }, { ['__proto__']: 0 }, { ['__proto__']: -0 }];
  const p = new Pipeline('zero');
  const feed = p.connect('feed', fromRows(data));
  p.aggregateByKey('totals', feed, ['__proto__'], { count: 0 }, (a) => ({ count: a.count + 1 }), {
    batchSize: 2,
  });
  await p.run();
  assert.deepEqual(p.read('totals'), [{ ['__proto__']: -0, count: 3 }]);
});

test('group a Delta change feed directly by commit timestamp and version', async (t) => {
  const root = temporary(t);
  const path = join(root, 'ledger');
  const checkpoint = join(root, 'groups.sqlite');
  const amount = 9007199254740993n;
  const table = await createTable(path, s.struct({ minor: s.long() }), {
    changeDataFeed: true,
    rows: [{ minor: amount }, { minor: 2n }],
  });
  const open = () => {
    const p = new Pipeline('ledger', { checkpoint });
    const feed = p.connect('feed', deltaChanges(path, { keys: ['minor'], batchSize: 1 }));
    p.aggregateByKey(
      'totals',
      feed,
      ['_commit_timestamp', '_commit_version'],
      { paid: 0n },
      (a, row) => ({ paid: a.paid + row.minor }),
      { batchSize: 1 },
    );
    return p;
  };
  await open().run();
  await table.append([{ minor: 4n }]);
  const next = await open().run();
  assert.equal(next.metrics[1].evaluated, 1);
  const flow = open();
  const feed = flow.read('feed');
  assert.ok(feed.every((r) => r._commit_timestamp instanceof Date));
  assert.deepEqual(flow.read('totals'), [
    { _commit_timestamp: feed[0]._commit_timestamp, _commit_version: 0n, paid: amount + 2n },
    { _commit_timestamp: feed[2]._commit_timestamp, _commit_version: 1n, paid: 4n },
  ]);
});
