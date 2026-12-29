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

for (const sqlite of [false, true]) {
  test(`CDC owns its declared options across updates, sqlite=${sqlite}`, async (t) => {
    const settings = sqlite ? { checkpoint: join(temporary(t), 'cdc.db') } : {};
    const feed = [{ id: 1, customer: 9, seq: 1, city: 'Lima' }];
    let version = 1;
    const open = () => {
      const p = new Pipeline('owned', settings);
      const source = p.connect('feed', fromRows(feed));
      // Stage large updates in SQLite before the CDC step.
      if (sqlite)
        p.aggregateByKey('counts', source, ['id'], { n: 0 }, (a) => ({ n: a.n + 1 }), { batchSize: 50 });
      const config = { ...options, keys: ['id'], except: ['op', 'seq'], ignoreNullUpdates: true };
      const snapshot = { keys: ['id'], version: () => version, storedAs: 2 };
      const current = p.autoCdc('current', source, config);
      p.autoCdcFromSnapshot('history', current, snapshot);
      return { p, config, snapshot };
    };
    const { p, config, snapshot } = open();
    await p.run();
    config.keys[0] = snapshot.keys[0] = 'customer';
    config.except.splice(0, 2, 'city');
    config.keys = ['customer'];
    config.sequenceBy = () => 1;
    config.applyAsDeletes = () => true;
    config.storedAs = 2;
    config.ignoreNullUpdates = false;
    snapshot.version = () => 1;
    version++;
    const count = sqlite ? 1025 : 1;
    for (let seq = 2; seq <= count + 1; seq++) feed.push({ id: 1, customer: 10, seq, city: null });
    await p.run();
    const check = (pipeline) => {
      assert.deepEqual(pipeline.read('current'), [{ id: 1, customer: 10, city: 'Lima' }]);
      assert.deepEqual(pipeline.read('history'), [
        { id: 1, customer: 9, city: 'Lima', __START_AT: 1, __END_AT: 2 },
        { id: 1, customer: 10, city: 'Lima', __START_AT: 2, __END_AT: null },
      ]);
    };
    check(p);
    if (sqlite) {
      const resumed = open().p;
      await resumed.run();
      check(resumed);
    }
  });
}

test('reassigning CDC keys after declaration keeps a single current row per original key', async () => {
  const p = new Pipeline('orders');
  const feed = [{ id: 1, customer: 9, seq: 1 }];
  const config = { ...options };
  p.autoCdc('current', p.connect('feed', fromRows(feed)), config);
  await p.run();
  config.keys = ['customer'];
  feed.push({ id: 1, customer: 10, seq: 2 });
  await p.run();
  assert.deepEqual(p.read('current'), [{ id: 1, customer: 10 }]);
});

test('CDC methods read the declared fields while class callbacks keep their private state', async () => {
  const feed = [{ id: 1, seq: 1, cents: 10 }];
  const p = new Pipeline('method-options');
  const config = {
    keys: ['id'],
    except: ['seq'],
    sequenceBy(row) {
      return row[this.except[0]];
    },
  };
  class Versions {
    keys = ['id'];
    #version = 0;
    version() {
      return ++this.#version;
    }
  }
  const current = p.autoCdc('current', p.connect('source', fromRows(feed)), config);
  p.autoCdcFromSnapshot('snapshot', current, new Versions());
  await p.run();
  config.except[0] = 'cents';
  feed.push({ id: 1, seq: 2, cents: 0 });
  await p.run();
  assert.deepEqual(p.read('snapshot'), [{ id: 1, cents: 0 }]);
});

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

test('partial updates preserve nested fields through late events, restarts and deletes', async (t) => {
  const checkpoint = join(temporary(t), 'nested');
  const first = { address: { city: 'Paris', zip: '75000' }, name: 'Ada' };
  const last = { address: { city: null, zip: '69001' }, name: null };
  const feed = [
    { id: 1, seq: 1, profile: first },
    { id: 1, seq: 3, profile: last },
  ];
  function open() {
    const p = new Pipeline('nested', { checkpoint });
    const src = p.connect('feed', fromRows(feed));
    const partial = { ...options, ignoreNullUpdates: true };
    p.autoCdc('current', src, partial);
    p.autoCdc('history', src, { ...partial, storedAs: 2 });
    p.autoCdc('replace', src, options);
    return p;
  }
  await open().run();
  assert.deepEqual(open().read('replace'), [{ id: 1, profile: last }]);
  assert.deepEqual(open().read('current'), [
    { id: 1, profile: { address: { city: 'Paris', zip: '69001' }, name: 'Ada' } },
  ]);

  feed.push({ id: 1, seq: 2, profile: { address: { city: 'Lyon' } } });
  await open().run();
  const second = { address: { city: 'Lyon', zip: '75000' }, name: 'Ada' };
  const third = { address: { city: 'Lyon', zip: '69001' }, name: 'Ada' };
  assert.deepEqual(open().read('current'), [{ id: 1, profile: third }]);
  feed.push({ id: 1, seq: 4, op: 'delete' }, { id: 1, seq: 5, profile: { name: null } });
  await open().run();
  assert.deepEqual(open().read('current'), [{ id: 1, profile: { name: null } }]);
  assert.deepEqual(open().read('history'), [
    { id: 1, profile: first, __START_AT: 1, __END_AT: 2 },
    { id: 1, profile: second, __START_AT: 2, __END_AT: 3 },
    { id: 1, profile: third, __START_AT: 3, __END_AT: 4 },
    { id: 1, profile: { name: null }, __START_AT: 5, __END_AT: null },
  ]);
});

test('partial updates replace arrays, dates and bytes and treat special names as data', async () => {
  const p = new Pipeline('values');
  const before = {
    ['__proto__']: { city: 'Paris', zip: '75000' },
    constructor: 'original',
    op: 'nested',
    tags: ['one', 'two'],
    modified: new Date(0),
    bytes: new Uint8Array([1, 2]),
  };
  const patch = {
    ['__proto__']: { city: null, zip: '75001' },
    constructor: undefined,
    tags: [null],
    modified: new Date(1000),
    bytes: new Uint8Array([3]),
    seq: 10,
  };
  const feed = [
    { id: 1, seq: 1, profile: before },
    { id: 1, seq: 2, profile: patch },
    { id: 1, seq: 3, profile: null },
  ];
  const src = p.connect('feed', fromRows(feed));
  p.autoCdc('current', src, { ...options, ignoreNullUpdates: true });
  await p.run();
  assert.deepEqual(p.read('current'), [
    {
      id: 1,
      profile: {
        ...patch,
        ['__proto__']: { city: 'Paris', zip: '75001' },
        constructor: 'original',
        op: 'nested',
      },
    },
  ]);
  assert.deepEqual(p.read(src), feed);
});

test('shared nested patches preserve each previous value and circular references', async () => {
  const p = new Pipeline('shared');
  const left = { city: 'Paris' };
  left.self = left;
  const patch = { city: null, active: true };
  patch.self = patch;
  const events = [
    { id: 1, seq: 1, left, alias: left, right: { city: 'Lyon' } },
    { id: 1, seq: 2, left: patch, alias: patch, right: patch },
  ];
  const src = p.connect('feed', fromRows(events));
  p.autoCdc('out', src, { ...options, ignoreNullUpdates: true, storedAs: 2 });
  await p.run();
  const [prior, current] = p.read('out');
  assert.equal(prior.left.active, undefined);
  assert.equal(current.left.city, 'Paris');
  assert.equal(current.right.city, 'Lyon');
  assert.equal(current.left.active, true);
  assert.equal(current.left.self, current.left);
  assert.equal(current.alias, current.left);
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
