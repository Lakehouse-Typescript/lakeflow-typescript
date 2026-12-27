import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { Pipeline, fromRows } from 'lakeflow-typescript';
import { temporary } from './temp.mjs';

const options = {
  keys: ['id'],
  sequenceBy: (r) => r.seq,
  applyAsDeletes: (r) => r.op === 'delete',
  except: ['op', 'seq'],
};

test('out-of-order changes split closed SCD2 intervals and preserve SCD1 deletes after restart', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  const feed = [
    { id: 1, seq: 1, city: 'A' },
    { id: 2, seq: 2, city: 'B' },
    { id: 1, seq: 6, op: 'delete' },
    { id: 2, seq: 6, city: 'C' },
  ];
  function open() {
    const p = new Pipeline('cdc', { checkpoint });
    const src = p.connect('feed', fromRows(feed));
    p.autoCdc('current', src, options);
    p.autoCdc('history', src, { ...options, storedAs: 2 });
    return p;
  }
  await open().run();
  feed.push({ id: 1, seq: 5, city: 'D' }, { id: 2, seq: 5, city: 'E' }, { id: 2, seq: 5, city: 'E' });
  const p = open();
  await p.run();
  assert.deepEqual(p.read('current'), [{ id: 2, city: 'C' }]);
  assert.deepEqual(p.read('history'), [
    { id: 1, city: 'A', __START_AT: 1, __END_AT: 5 },
    { id: 1, city: 'D', __START_AT: 5, __END_AT: 6 },
    { id: 2, city: 'B', __START_AT: 2, __END_AT: 5 },
    { id: 2, city: 'E', __START_AT: 5, __END_AT: 6 },
    { id: 2, city: 'C', __START_AT: 6, __END_AT: null },
  ]);
  feed.push({ id: 1, seq: 7, city: 'F' });
  await p.run();
  assert.deepEqual(p.read('current')[0], { id: 1, city: 'F' });
  feed.push({ id: 1, seq: 7, city: 'G' });
  await assert.rejects(p.run(), /Conflicting/);
  assert.deepEqual(p.read('current')[0], { id: 1, city: 'F' });
});

test('composite keys, bigint sequences, partial updates and null behavior', async () => {
  const p = new Pipeline('keys');
  const src = p.connect(
    'feed',
    fromRows([
      { id: 1, region: 'a', seq: 1n, name: 'A', score: 2 },
      { id: '1', region: 'a', seq: 2n, name: 'B', score: 3 },
      { id: 1, region: 'a', seq: 3n, name: null, score: 4 },
    ]),
  );
  const composite = { ...options, keys: ['id', 'region'] };
  p.autoCdc('ignore', src, { ...composite, ignoreNullUpdates: true });
  p.autoCdc('replace', src, composite);
  await p.run();
  assert.deepEqual(
    p.read('ignore').map((r) => r.name),
    ['A', 'B'],
  );
  assert.deepEqual(
    p.read('replace').map((r) => r.name),
    [null, 'B'],
  );
  assert.throws(() => p.autoCdc('bad', src, { ...options, except: ['id'] }), /retained/);
});

test('CDC rejects invalid keys, sequences and reserved history columns', async () => {
  for (const row of [
    { id: null, seq: 1 },
    { id: 1, seq: null },
    { id: 1, seq: NaN },
    { id: 1, seq: 2, __END_AT: 4 },
  ]) {
    const p = new Pipeline('invalid');
    p.autoCdc('out', p.connect('in', fromRows([row])), { ...options, storedAs: 2 });
    await assert.rejects(p.run(), /CDC/);
  }
});

test('snapshot diffs track changes, deletes, unchanged rows and reappearance across restarts', async (t) => {
  const checkpoint = join(temporary(t), 'db');
  let version = 1;
  let input = [
    { id: 1, v: 'x' },
    { id: 2, v: 'y' },
  ];
  function open() {
    const p = new Pipeline('snapshots', { checkpoint });
    const source = p.temporaryView('snapshot', [], () => input);
    p.autoCdcFromSnapshot('out', source, { keys: ['id'], version: () => version, storedAs: 2 });
    p.autoCdcFromSnapshot('latest', source, { keys: ['id'], version: () => version });
    return p;
  }
  await open().run();
  version = 2;
  input = [
    { id: 1, v: 'z' },
    { id: 2, v: 'y' },
  ];
  await open().run();
  await open().run();
  input = [];
  await assert.rejects(open().run(), /same version/);
  version = 3;
  await open().run();
  assert.deepEqual(open().read('latest'), []);
  version = 4;
  input = [{ id: 2, v: 'r' }];
  await open().run();
  assert.deepEqual(open().read('out'), [
    { id: 1, v: 'x', __START_AT: 1, __END_AT: 2 },
    { id: 1, v: 'z', __START_AT: 2, __END_AT: 3 },
    { id: 2, v: 'y', __START_AT: 1, __END_AT: 3 },
    { id: 2, v: 'r', __START_AT: 4, __END_AT: null },
  ]);
  version = 2;
  await assert.rejects(open().run(), /backwards/);
  version = 5;
  input.push({ id: 2, v: 's' });
  await assert.rejects(open().run(), /Duplicate key/);
});

test('incremental CDC keeps untouched key slices stable across late changes and deletes', async (t) => {
  const checkpoint = join(temporary(t), 'changes');
  let calls = 0;
  const events = [];
  const open = () => {
    const p = new Pipeline('offset', { checkpoint });
    p.autoCdc('h', p.connect('events', fromRows(events)), {
      ...options,
      storedAs: 2,
      sequenceBy: (row) => {
        calls++;
        return row.seq;
      },
    });
    return p;
  };
  for (let i = 0; i < 10; i++) events.push({ id: i, seq: 1 });
  await open().run();
  events.push({ id: 1, seq: 4 }, { id: 4, seq: 5, op: 'delete' });
  await open().run();
  events.push({ id: 1, seq: 2 }, { id: 5, seq: 5 }, { id: 9, seq: 3 });
  await open().run();
  await open().run();
  assert.equal(calls, events.length);
  assert.deepEqual(
    open()
      .read('h')
      .map((r) => r.id),
    [0, 1, 1, 1, 2, 3, 4, 5, 5, 6, 7, 8, 9, 9],
  );
  assert.deepEqual(
    open()
      .read('h')
      .filter((r) => r.id === 1)
      .map((r) => r.__END_AT),
    [2, 4, null],
  );
});
