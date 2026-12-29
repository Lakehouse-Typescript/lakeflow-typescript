import assert from 'node:assert/strict';
import { join } from 'node:path';
import test from 'node:test';
import { Pipeline, expect, fromFlinkChangelog } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

const change = (kind, row) => ({ kind, row });

for (const durable of [false, true]) {
  test('Flink pages and downstream results resume together, durable=' + durable, async (t) => {
    const checkpoint = durable ? join(temporary(t), 'report.db') : undefined;
    const west = { region: 'west', total: 5n, detail: 'old' };
    const east = { region: 'east', total: 2n };
    const updated = { region: 'west', total: 13n };
    const moved = { region: 'north', total: 13n };
    const log = [
      change('insert', west),
      change('insert', east),
      change('update-before', west),
      change('update-after', updated),
      change('update-before', updated),
      change('update-after', moved),
      change('delete', east),
    ];
    let size = 2;
    let blocked = false;
    const reads = [];
    function open() {
      const pipeline = new Pipeline('report', { checkpoint });
      const source = fromFlinkChangelog({
        id: 'sales-v1',
        keys: ['region'],
        async read(offset) {
          reads.push(offset);
          const start = Number(offset);
          return { offset, changes: log.slice(start, start + size), hasMore: start + size < log.length };
        },
      });
      const totals = pipeline.incrementalView('totals', source);
      pipeline.materializedView('copy', [totals], (rows) => {
        if (blocked) throw new Error('downstream failure');
        return rows;
      });
      return pipeline;
    }
    let pipeline = open();
    assert.equal((await pipeline.run()).hasMore, true);
    assert.deepEqual(pipeline.read('totals'), [west, east]);
    blocked = true;
    await assert.rejects(pipeline.run(), /downstream failure/);
    if (durable) pipeline = open();
    assert.deepEqual(pipeline.read('totals'), [west, east]);
    assert.deepEqual(pipeline.read('copy'), [west, east]);
    blocked = false;
    const retry = await pipeline.run();
    assert.equal(retry.hasMore, true);
    assert.equal(retry.metrics[0].written, 1);
    assert.deepEqual(pipeline.read('copy'), [updated, east]);
    // Separate the two halves of a key move across commits and restarts.
    size = 1;
    assert.equal((await pipeline.run()).hasMore, true);
    assert.deepEqual(pipeline.read('totals'), [east]);
    if (durable) pipeline = open();
    size = 2;
    assert.equal((await pipeline.run()).hasMore, undefined);
    assert.deepEqual(pipeline.read('copy'), [moved]);
    if (durable) pipeline = open();
    assert.equal((await pipeline.run()).metrics[0].written, 0);
    assert.deepEqual(pipeline.read('totals'), [moved]);
    size = 20;
    await pipeline.run({ fullRefresh: true });
    assert.deepEqual(pipeline.read('copy'), [moved]);
    assert.deepEqual(reads, [0n, 2n, 2n, 4n, 5n, 7n, 0n]);
  });
}

test('Flink changes coalesce by the full typed key and keep payload columns intact', async (t) => {
  const checkpoint = join(temporary(t), 'keys.db');
  const a = { id: 1, date: null, _change_type: 'actual', kind: 'user' };
  const b = { id: '1', date: null, total: 22n };
  const c = { id: 1, date: new Date(0), total: 33n };
  const d = { id: 1n, date: 0, total: 44n };
  const e = { id: false, date: 'x\0y', total: 55n };
  const f = { id: 'false', date: 'x\0y', total: 66n };
  const last = { id: 1n, date: null, _commit_version: 123n, nested: { active: false } };
  const log = [a, b, c, d, e, f].map((row) => change('insert', row));
  const keys = ['id', 'date'];
  const source = fromFlinkChangelog({
    id: 'typed',
    keys,
    read: (offset) => ({ offset, changes: log.slice(Number(offset)) }),
  });
  keys.length = 0;
  function open() {
    const pipeline = new Pipeline('typed', { checkpoint });
    pipeline.incrementalView('events', source);
    return pipeline;
  }
  await open().run();
  assert.deepEqual(open().read('events'), [a, b, c, d, e, f]);
  log.push(
    change('update-before', a),
    change('update-after', last),
    change('delete', c),
    change('delete', e),
  );
  assert.equal((await open().run()).metrics[0].written, 3);
  assert.deepEqual(open().read('events'), [last, b, d, f]);
});

test('Flink pages fail atomically on gaps, stale offsets, malformed inputs and expectations', async () => {
  let page = { offset: 0n, changes: [change('insert', { k: 'a', n: 1 })] };
  const pipeline = new Pipeline('typed');
  const calls = [];
  const source = fromFlinkChangelog({
    id: 'sales',
    keys: ['k'],
    read(offset) {
      calls.push(offset);
      return page;
    },
  });
  pipeline.incrementalView('sales', source, {
    expectations: [expect('positive', ({ n }) => n > 0, 'fail')],
  });
  await pipeline.run();
  const remove = change('delete', { k: 'a' });
  for (const [bad, message] of [
    [{ offset: 2n }, /offset 1/],
    [{ offset: 0n }, /offset 1/],
    [{ offset: 1 }, /offset 1/],
    [{ hasMore: true, changes: [] }, /nonempty/],
    [{ hasMore: 'yes' }, /page/],
    [{ changes: {} }, /page/],
    [{ changes: [remove, change('bogus', { k: 'b' })] }, /change kind/],
    [{ changes: [remove, change('delete', null)] }, /row/],
    [{ changes: [remove, change('insert', { n: 1 })] }, /key/],
    [{ changes: [remove, change('insert', { k: 2 ** 53 })] }, /key/],
    [{ changes: [remove, change('insert', { k: 'b', n: -1 })] }, /positive/],
  ]) {
    page = { offset: 1n, changes: [remove], ...bad };
    await assert.rejects(pipeline.run(), message);
    assert.deepEqual(pipeline.read('sales'), [{ k: 'a', n: 1 }]);
  }
  page = { offset: 1n, changes: [remove, change('insert', { k: 'b', n: 2 })] };
  await pipeline.run();
  assert.equal(calls[0], 0n);
  assert.ok(calls.slice(1).every((cursor) => cursor === 1n));
  assert.deepEqual(pipeline.read('sales'), [{ k: 'b', n: 2 }]);
});

test('Flink source and key definitions are part of the checkpoint identity', async (t) => {
  const checkpoint = join(temporary(t), 'ids.db');
  const read = (offset) => ({ offset, changes: [] });
  function open(id, keys) {
    const pipeline = new Pipeline('report', { checkpoint });
    pipeline.incrementalView('totals', fromFlinkChangelog({ id, keys, read }));
    return pipeline;
  }
  await open('regions', ['country', 'region']).run();
  await assert.rejects(open('regions', ['region', 'country']).run(), /Definition changed/);
  await assert.rejects(open('other', ['country', 'region']).run(), /Definition changed/);
  assert.throws(() => open('regions', ['region', 'region']), /distinct/);
  assert.throws(() => open('', []), /name/);
});

test('singleton Flink aggregates retain exact offsets beyond the safe integer range', async () => {
  const offset = 9007199254740997n;
  const source = fromFlinkChangelog({
    id: 'aggregate',
    keys: [],
    read(start) {
      assert.equal(start, offset);
      return {
        offset,
        changes: [
          change('insert', { count: 1n }),
          change('update-before', { count: 1n }),
          change('update-after', { count: 2n }),
        ],
      };
    },
  });
  const page = await source.poll(offset);
  assert.equal(page.cursor, offset + 3n);
  assert.deepEqual(
    page.updates.map((u) => u.rows),
    [[{ count: 2n }]],
  );
  await assert.rejects(source.poll(-1n), /nonnegative/);
  await assert.rejects(source.poll(1), /nonnegative/);
});
