import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, s } from 'delta-typescript';
import { Pipeline, expect } from 'lakeflow-typescript';
import { deltaChanges } from 'lakeflow-typescript/delta';
import { temporary } from './temp.mjs';

const keys = ['id'];
const oslo = { id: 1, city: 'Oslo' };
const kyoto = { id: 2, town: 'Kyoto' };
const byId = (a, b) => a.id - b.id;
const refresh = /Delta schema changed.*snapshot.*full refresh/i;

async function fixture(t) {
  const root = temporary(t);
  const path = join(root, 'orders');
  const table = await createTable(path, s.struct({ id: s.integer(), city: s.string() }), {
    rows: [oslo],
    changeDataFeed: true,
    columnMapping: 'name',
  });
  function open(initial, fail = false) {
    const p = new Pipeline('mirror', { checkpoint: join(root, 'mirror.db') });
    const source = deltaChanges(path, { keys, initial, batchSize: 1 });
    const stream = p.connect('feed', source, {
      expectations: [expect('publish', () => !fail, 'fail')],
    });
    p.autoCdc('current', stream, {
      keys,
      sequenceBy: (r) => r._commit_version,
      applyAsDeletes: (r) => r._change_type === 'delete',
      except: ['_change_type', '_commit_version', '_commit_timestamp'],
    });
    return p;
  }
  return { path, table, open };
}

for (const initial of ['snapshot', 'history']) {
  test(initial + ' keeps a committed mirror consistent through a Delta rename and refresh', async (t) => {
    let { table, open } = await fixture(t);
    await open(initial).run();
    table = await table.setProperties({ owner: 'retail' });
    assert.equal((await open(initial).run()).metrics[0].written, 0);
    table = await table.renameColumn('city', 'town');
    await assert.rejects(open(initial).run(), refresh);
    table = await table.append([kyoto]);
    table = await table.update({ where: 'id = 1', values: { town: 'Berlin' } });
    await assert.rejects(open(initial).run(), refresh);
    assert.deepEqual(open(initial).read('current'), [oslo]);
    if (initial === 'history') await assert.rejects(open(initial).run({ fullRefresh: true }), refresh);
    await assert.rejects(open('snapshot', true).run({ fullRefresh: true }), /Expectation publish/);
    assert.deepEqual(open(initial).read('current'), [oslo]);
    await open('snapshot').run({ fullRefresh: true });
    assert.deepEqual(open('snapshot').read('current').sort(byId), (await table.read()).sort(byId));
    table = await table.append([{ id: 3, town: 'Lima' }]);
    assert.equal((await open('snapshot').run()).metrics[0].written, 1);
    assert.deepEqual(open('snapshot').read('current').sort(byId), (await table.read()).sort(byId));
    assert.equal((await open('snapshot').run()).metrics[0].written, 0);
  });
}

test('a staged initial snapshot follows a new projection before its first publication', async (t) => {
  let { table, open } = await fixture(t);
  await assert.rejects(open('snapshot', true).run(), /Expectation publish/);
  table = await table.renameColumn('city', 'town');
  table = await table.append([kyoto]);
  const retry = await open('snapshot').run();
  assert.equal(Boolean(retry.hasMore), false);
  assert.deepEqual(open('snapshot').read('current').sort(byId), (await table.read()).sort(byId));
});

test('keyed history checks intermediate schemas even when the last rename restores the first name', async (t) => {
  let { path, table } = await fixture(t);
  const feed = deltaChanges(path, { keys });
  const { cursor } = await feed.read();
  table = await table.renameColumn('city', 'town');
  table = await table.append([kyoto]);
  table = await table.renameColumn('town', 'city');
  await assert.rejects(feed.read(cursor), refresh);
  await assert.rejects(feed.read(), refresh);
  const raw = await deltaChanges(path, 0n).read();
  assert.deepEqual(
    raw.rows.map(({ city, town }) => city ?? town),
    ['Oslo', 'Kyoto'],
  );
  const tail = await deltaChanges(path, { keys, start: table.version }).read();
  assert.deepEqual(tail.rows, []);
});

test('bounded history checks the requested range and leaves later versions for the next read', async (t) => {
  let { path, table } = await fixture(t);
  table = await table.append([{ id: 2, city: 'Lima' }]);
  table = await table.renameColumn('city', 'town');
  await table.append([{ id: 3, town: 'Kyoto' }]);
  const feed = deltaChanges(path, { keys, maxCommits: 2 });
  const first = await feed.read();
  assert.equal(first.hasMore, true);
  assert.deepEqual(
    first.rows.map((r) => r.city),
    ['Oslo', 'Lima'],
  );
  await assert.rejects(feed.read(first.cursor), refresh);
  const next = await deltaChanges(path, { keys, start: 2n }).read();
  assert.deepEqual(
    next.rows.map((r) => r.town),
    ['Kyoto'],
  );
});

test('a schema change before a future start version leaves that start available', async (t) => {
  let { path, table } = await fixture(t);
  const feed = deltaChanges(path, { keys, start: 2n });
  const { cursor } = await feed.read();
  table = await table.renameColumn('city', 'town');
  await table.append([kyoto]);
  assert.deepEqual(
    (await feed.read(cursor)).rows.map((r) => r.town),
    ['Kyoto'],
  );
});

test('keyed feeds validate column names even when the Delta table is empty', async (t) => {
  const path = temporary(t);
  await createTable(path, s.struct({ id: s.integer() }), { changeDataFeed: true });
  for (const initial of ['history', 'snapshot'])
    await assert.rejects(
      deltaChanges(path, { keys: ['missing'], initial }).read(),
      /Unknown Delta key: missing/,
    );
});
