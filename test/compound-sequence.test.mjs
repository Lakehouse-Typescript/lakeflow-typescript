import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline, fromRows } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

test('a source position breaks timestamp ties through late changes, duplicates and restarts', async (t) => {
  const checkpoint = join(temporary(t), 'orders.sqlite');
  const ts = 1730080012000;
  const position = 9007199254740992n;
  const feed = [
    { id: 1, ts, pos: position + 1n, status: 'paid' },
    { id: 1, ts, pos: position, status: 'new' },
  ];
  function open() {
    const p = new Pipeline('orders', { checkpoint });
    const src = p.connect('feed', fromRows(feed));
    const options = {
      keys: ['id'],
      sequenceBy: (r) => [r.ts, r.pos],
      except: ['ts', 'pos'],
      applyAsDeletes: (r) => r.status === 'delete',
    };
    p.autoCdc('current', src, options);
    p.autoCdc('history', src, { ...options, storedAs: 2 });
    return p;
  }

  await open().run();
  assert.deepEqual(open().read('current'), [{ id: 1, status: 'paid' }]);
  feed.push({ ...feed[0] }, { id: 1, ts, pos: position + 3n, status: 'delete' });
  await open().run();
  feed.push({ id: 1, ts, pos: position + 2n, status: 'sent' });
  await open().run();
  assert.deepEqual(open().read('current'), []);
  feed.push({ id: 1, ts: ts + 1, pos: 0n, status: 'reopened' });
  await open().run();
  const intervals = ['new', 'paid', 'sent'].map((status, i) => ({
    id: 1,
    status,
    __START_AT: [ts, position + BigInt(i)],
    __END_AT: [ts, position + BigInt(i + 1)],
  }));
  intervals.push({ id: 1, status: 'reopened', __START_AT: [ts + 1, 0n], __END_AT: null });
  assert.deepEqual(open().read('history'), intervals);
  feed.push({ ...feed[0], status: 'conflict' });
  await assert.rejects(open().run(), /Conflicting CDC events/);
  assert.deepEqual(open().read('history'), intervals);
  feed.pop();
  assert.equal((await open().run()).metrics[2].written, 0);
});

test('three-part sequences sort by each component and own the callback output', async () => {
  const p = new Pipeline('reuse');
  const rows = [
    ['b', 0, 1n],
    ['a', 10, 0n],
    ['a', 2, 11n],
    ['a', 2, 3n],
  ];
  const feed = p.connect('feed', fromRows(rows.map((order) => ({ id: 1, order }))));
  const shared = [];
  p.autoCdc('history', feed, {
    keys: ['id'],
    storedAs: 2,
    sequenceBy(row) {
      shared.splice(0, shared.length, ...row.order);
      return shared;
    },
  });
  await p.run();
  shared.length = 0;
  assert.deepEqual(
    p.read('history').map((r) => r.__START_AT),
    [...rows].reverse(),
  );
});

test('each component is checked even when an earlier component decides the order', async (t) => {
  const checkpoint = join(temporary(t), 'types.sqlite');
  const events = [{ id: 1, seq: [1, 2n] }];
  function open() {
    const p = new Pipeline('types', { checkpoint });
    p.autoCdc('current', p.connect('feed', fromRows(events)), { keys: ['id'], sequenceBy: (r) => r.seq });
    return p;
  }
  await open().run();
  for (const seq of [2, [2], [2, 1n, 0], [2, '1'], [2, Number.MAX_SAFE_INTEGER + 1]]) {
    events[1] = { id: 2, seq };
    await assert.rejects(open().run(), /CDC sequence/);
    assert.deepEqual(open().read('current'), events.slice(0, 1));
  }
  events[1] = { id: 2, seq: [2, 1n] };
  await open().run();
  assert.deepEqual(open().read('current'), events);
});

test('a first sequence must be a scalar or a dense nonempty tuple of exact scalars', async () => {
  for (const seq of [
    [],
    Array(2),
    [1, , 3],
    [1, undefined],
    [1, null],
    [1, []],
    [true],
    [NaN],
    [Infinity],
    [1, Number.MIN_SAFE_INTEGER - 1],
  ]) {
    const p = new Pipeline('invalid');
    const feed = p.connect('feed', fromRows([{ id: 1 }]));
    p.autoCdc('current', feed, { keys: ['id'], sequenceBy: () => seq });
    await assert.rejects(p.run(), /CDC sequence/);
  }
});

test('snapshot versions compare by tuple value across SQLite restarts', async (t) => {
  const checkpoint = join(temporary(t), 'snapshots.sqlite');
  let version = [42, 2n];
  let rows = [{ id: 1, name: 'A' }];
  function open() {
    const p = new Pipeline('snapshots', { checkpoint });
    const input = p.temporaryView('input', [], () => rows);
    p.autoCdcFromSnapshot('history', input, { keys: ['id'], version: () => version, storedAs: 2 });
    return p;
  }
  await open().run();
  version = [42, 2n];
  await open().run();
  rows = [{ id: 1, name: 'B' }];
  await assert.rejects(open().run(), /same version/);
  version = [42, 1n];
  await assert.rejects(open().run(), /backwards/);
  version = [43, 1];
  await assert.rejects(open().run(), /CDC sequence/);
  version = [42, 10n];
  await open().run();
  assert.deepEqual(open().read('history'), [
    { id: 1, name: 'A', __START_AT: [42, 2n], __END_AT: [42, 10n] },
    { id: 1, name: 'B', __START_AT: [42, 10n], __END_AT: null },
  ]);
});
