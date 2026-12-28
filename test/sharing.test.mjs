import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { Pipeline } from 'lakeflow-typescript';
import { sharedDeltaChanges } from 'lakeflow-typescript/sharing';
import { temporary } from './temp.mjs';

const table = { share: 'demo', schema: 'sales', name: 'orders' };
const keys = ['id'];
const id = 9007199254740993n;
const change = (version, type = 'insert', label = null) => ({
  id,
  label,
  _change_type: type,
  _commit_version: version,
  _commit_timestamp: new Date(Number(version)),
});

function recipient(commits) {
  return {
    registration: 'original',
    reads: [],
    async getTable(name) {
      assert.deepEqual(name, table);
      return { id: this.registration, format: ['delta'] };
    },
    async getTableVersion() {
      return commits.length - 1;
    },
    async *changes(name, bounds) {
      assert.deepEqual(name, table);
      this.reads.push(bounds);
      for (let i = bounds.startingVersion; i <= bounds.endingVersion; i++) yield* commits[i];
    },
  };
}

test('shared Delta resumes on whole commits including empty versions and reconciles overwrites', async (t) => {
  const client = recipient([
    [change(0n)],
    [],
    [change(2n, 'delete'), change(2n, 'insert', 'paid')],
    [change(3n, 'delete', 'paid')],
  ]);
  const checkpoint = join(temporary(t), 'state.sqlite');
  function open(maxCommits) {
    const flow = new Pipeline('shared', { checkpoint });
    const feed = flow.connect('feed', sharedDeltaChanges(client, table, { keys, maxCommits }));
    flow.autoCdc('orders', feed, {
      keys,
      sequenceBy: (row) => row._commit_version,
      applyAsDeletes: (row) => row._change_type === 'delete',
      except: ['_change_type', '_commit_version', '_commit_timestamp'],
    });
    return flow;
  }
  assert.equal((await open(2).run()).hasMore, true);
  assert.deepEqual(open(1).read('orders'), [{ id, label: null }]);
  assert.equal((await open(1).run()).hasMore, true);
  assert.deepEqual(open(1).read('orders'), [{ id, label: 'paid' }]);
  assert.equal((await open(1).run()).hasMore, undefined);
  assert.deepEqual(open(1).read('orders'), []);
  assert.equal((await open(1).run()).metrics[0].written, 0);
  assert.deepEqual(client.reads, [
    { startingVersion: 0, endingVersion: 1 },
    { startingVersion: 2, endingVersion: 2 },
    { startingVersion: 3, endingVersion: 3 },
  ]);
  assert.deepEqual(open(1).read('feed'), [
    change(0n),
    change(2n, 'update_postimage', 'paid'),
    change(3n, 'delete', 'paid'),
  ]);
  client.registration = 'new';
  await assert.rejects(open(1).run(), /replaced/);
  assert.equal((await open(4).run({ fullRefresh: true })).metrics[0].written, 3);
});

test('shared Delta page sizes can change between reads of the same source', async () => {
  const client = recipient([
    [change(0n)],
    [change(1n, 'update_preimage'), change(1n, 'update_postimage', 'paid')],
  ]);
  const open = (maxFiles) => sharedDeltaChanges(client, table, { keys, maxCommits: 1, maxFiles });
  for (const size of [0, -1, 0.5, NaN, 2 ** 31]) assert.throws(() => open(size), /maxFiles/);
  const first = open(1);
  const second = open(4);
  assert.equal(first.id, second.id);
  assert.equal(first.id, open().id);
  const { cursor } = await first.read();
  assert.equal(cursor.version, 0n);
  const batch = await second.read(cursor);
  assert.equal(batch.cursor.version, 1n);
  assert.deepEqual(batch.rows, [change(1n, 'update_postimage', 'paid')]);
  assert.deepEqual(client.reads, [
    { startingVersion: 0, endingVersion: 0, maxFiles: 1 },
    { startingVersion: 1, endingVersion: 1, maxFiles: 4 },
  ]);
});

test('a partial response or replaced registration leaves the committed cursor intact', async () => {
  const commits = [[change(0n)]];
  const client = recipient(commits);
  const source = sharedDeltaChanges(client, table, { keys });
  const { cursor } = await source.read();
  commits.push([change(1n, 'delete')]);
  const changes = client.changes;
  client.changes = async function* (...args) {
    yield* changes.apply(this, args);
    throw new Error('interrupted');
  };
  await assert.rejects(source.read(cursor), /interrupted/);
  client.changes = async function* (...args) {
    yield* changes.apply(this, args);
    this.registration = 'replacement';
  };
  await assert.rejects(source.read(cursor), /replaced/);
  client.registration = 'original';
  client.changes = changes;
  const batch = await source.read(cursor);
  assert.deepEqual(batch.rows, [change(1n, 'delete')]);
  commits.pop();
  await assert.rejects(source.read(batch.cursor), /rewound/);
});

test('shared Delta checks registration, version bounds, ordering and duplicate keys', async () => {
  const client = recipient([[change(0n)]]);
  const read = () => sharedDeltaChanges(client, table, { keys }).read();
  assert.throws(() => sharedDeltaChanges(client, table, { keys, start: 2n ** 53n }), /safe integer/);
  assert.throws(() => sharedDeltaChanges(client, table, { keys, maxCommits: 0 }), /batch size/);
  for (const name of ['_change_type', '_commit_version', '_commit_timestamp'])
    assert.throws(() => sharedDeltaChanges(client, table, { keys: ['id', name] }), /retained keys/);
  client.registration = '';
  await assert.rejects(read(), /registration ID/);
  client.registration = 'valid';
  client.getTableVersion = async () => Number.MAX_SAFE_INTEGER + 1;
  await assert.rejects(read(), /Invalid shared Delta version/);
  client.getTableVersion = async () => 1;
  for (const versions of [[1n, 0n], [2n], [-1n], [1]]) {
    client.changes = async function* () {
      for (const v of versions) yield change(v);
    };
    await assert.rejects(read(), /ordered changes/);
  }
  client.changes = async function* () {
    yield change(0n);
    yield change(0n);
  };
  await assert.rejects(read(), /Duplicate Delta key/);
  client.changes = async function* () {
    yield change(0n, 'unknown');
  };
  await assert.rejects(read(), /Unknown Delta change type/);
});

test('the cancellation reason wins over a secondary transport failure', async () => {
  const client = recipient([[]]);
  const controller = new AbortController();
  const reason = new Error('stop reading');
  client.getTableVersion = async (_table, _timestamp, signal) => {
    assert.equal(signal, controller.signal);
    controller.abort(reason);
    throw new Error('transport closed');
  };
  const source = sharedDeltaChanges(client, table, { keys, signal: controller.signal });
  await assert.rejects(source.read(), (error) => error === reason);
});

test('cancellation closes the change iterator and preserves the caller reason', async () => {
  const client = recipient([[change(0n)]]);
  const controller = new AbortController();
  const reason = new Error('stop');
  let closed = false;
  client.changes = async function* (_name, _bounds, signal) {
    assert.equal(signal, controller.signal);
    try {
      controller.abort(reason);
      yield change(0n);
    } finally {
      closed = true;
    }
  };
  const source = sharedDeltaChanges(client, table, { keys, signal: controller.signal });
  await assert.rejects(source.read(), (error) => error === reason);
  assert.ok(closed);
  client.getTable = () => assert.fail('already cancelled');
  await assert.rejects(source.read(), (error) => error === reason);
});
