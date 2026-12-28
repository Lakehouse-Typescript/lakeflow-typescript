import assert from 'node:assert/strict';
import { copyFile } from 'node:fs/promises';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline, expect } from 'lakeflow-typescript';
import { icebergChanges } from 'lakeflow-typescript/iceberg';
import { temporary } from './temp.mjs';

const mapping = (amount) => ({
  'schema.name-mapping.default': JSON.stringify([
    { 'field-id': 1, names: ['city'] },
    { 'field-id': 2, names: [amount] },
  ]),
});
const oslo = { city: 'Oslo', cents: 100n };
const net = { city: 'Oslo', cents: 75n };
const paris = { city: 'Paris', cents: 10n };
const byCity = (a, b) => a.city.localeCompare(b.city);

async function fixture(t, initial, mapped = true) {
  const root = temporary(t);
  const path = join(root, 'orders');
  const checkpoint = join(root, 'mirror.sqlite');
  const schema = defineSchema([required('city', 'string'), required('cents', 'long')]);
  let table = await LocalTable.create(path, schema, {
    formatVersion: 2,
    properties: mapped ? mapping('gross') : {},
  });
  if (mapped) {
    // One legacy Avro record: city=Oslo, gross=100, net=75. Fields have no IDs.
    const file = join(root, 'sales.avro');
    await copyFile(new URL('./fixtures/legacy-sales.avro', import.meta.url), file);
    table = await table.appendFiles([await table.describeDataFile(file)]);
  } else table = await table.append([oslo]);

  function open(failure) {
    const pipeline = new Pipeline('mirror', { checkpoint });
    const source = icebergChanges(path, { keys: ['city'], initial, batchSize: 1 });
    if (failure === 'partial') {
      const read = source.openChanges;
      source.openChanges = async (...args) => {
        const feed = await read(...args);
        async function* partial() {
          yield* feed.rows;
          throw new Error('Interrupted before completing the range');
        }
        return { ...feed, rows: partial() };
      };
    }
    const stream = pipeline.connect('feed', source, {
      expectations: [expect('gate', () => failure !== 'complete', 'fail')],
    });
    pipeline.autoCdc('current', stream, {
      keys: ['city'],
      sequenceBy: (r) => r._commit_version,
      applyAsDeletes: (r) => r._change_type === 'delete',
      except: ['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id'],
    });
    return pipeline;
  }
  return { table, open, checkpoint };
}

for (const initial of ['history', 'snapshot']) {
  test(initial + ' checks the mapping before resuming a committed Iceberg cursor', async (t) => {
    let { table, open } = await fixture(t, initial);
    await open().run();
    assert.deepEqual(open().read('current'), [oslo]);
    table = await table.updateProperties({ owner: 'retail' });
    assert.equal((await open().run()).metrics[0].written, 0);
    const snapshot = table.currentSnapshot()['snapshot-id'];
    table = await table.updateProperties(mapping('net'));
    assert.equal(table.currentSnapshot()['snapshot-id'], snapshot);
    assert.deepEqual(await Array.fromAsync(table.scan()), [net]);
    await assert.rejects(open().run(), /name mapping changed.*full refresh/i);
    assert.deepEqual(open().read('current'), [oslo]);
    await open().run({ fullRefresh: true });
    assert.deepEqual(open().read('current'), [net]);
    await table.append([paris]);
    assert.equal((await open().run()).metrics[0].written, 1);
    assert.deepEqual(open().read('current').sort(byCity), [net, paris]);
  });

  for (const failure of ['partial', 'complete']) {
    test(initial + ' replaces a ' + failure + ' staged Iceberg range after remapping', async (t) => {
      const { table, open, checkpoint } = await fixture(t, initial);
      await assert.rejects(open(failure).run(), /Interrupted|Expectation gate failed/);
      const db = new DatabaseSync(checkpoint);
      try {
        const saved = db.prepare('SELECT received, complete FROM feed_ranges').get();
        assert.deepEqual([saved.received, saved.complete], [1, Number(failure === 'complete')]);
      } finally {
        db.close();
      }
      const updated = await table.updateProperties(mapping('net'));
      if (failure === 'partial') await updated.append([paris]);
      const result = await open().run();
      assert.equal(Boolean(result.hasMore), false);
      const actual = open().read('current').sort(byCity);
      assert.deepEqual(actual, failure === 'complete' ? [net] : [net, paris]);
    });
  }
}

test('a pending or committed snapshot follows schema identity across a column rename', async (t) => {
  for (const staged of [true, false]) {
    let { table, open } = await fixture(t, 'snapshot', false);
    if (staged) await assert.rejects(open('complete').run(), /Expectation gate failed/);
    else await open().run();
    const snapshot = table.currentSnapshot()['snapshot-id'];
    table = await table.updateSchema((s) => s.renameColumn('cents', 'revenue'));
    assert.equal(table.currentSnapshot()['snapshot-id'], snapshot);
    if (!staged) {
      await assert.rejects(open().run(), /schema.*full refresh/i);
      assert.deepEqual(open().read('current'), [oslo]);
    }
    await open().run({ fullRefresh: !staged });
    assert.deepEqual(open().read('current'), [{ city: 'Oslo', revenue: 100n }]);
    table = await table.append([{ city: 'Paris', revenue: 10n }]);
    assert.equal((await open().run()).metrics[0].written, 1);
    assert.deepEqual(open().read('current').sort(byCity), (await Array.fromAsync(table.scan())).sort(byCity));
  }
});

test('older committed cursors require one explicit replay and an empty cursor can advance safely', async (t) => {
  for (const mapped of [false, true]) {
    const { open, checkpoint, table } = await fixture(t, 'snapshot', mapped);
    await open().run();
    const db = new DatabaseSync(checkpoint);
    try {
      const state = deserialize(db.prepare('SELECT state FROM pipelines').get().state);
      const { tableId, snapshotId } = state.cursors.get('feed');
      state.cursors.set('feed', { tableId, snapshotId });
      db.prepare('UPDATE pipelines SET state=?').run(serialize(state));
    } finally {
      db.close();
    }
    if (mapped) await table.updateProperties(mapping('net'));
    await assert.rejects(open().run(), /full refresh.*initialize/i);
    assert.deepEqual(open().read('current'), [oslo]);
    await open().run({ fullRefresh: true });
    assert.deepEqual(open().read('current'), [mapped ? net : oslo]);
    assert.equal((await open().run()).metrics[0].written, 0);
  }
  const path = temporary(t);
  const empty = await LocalTable.create(path, defineSchema([required('city', 'string')]));
  const source = icebergChanges(path, { keys: ['city'] });
  const { tableId, snapshotId } = (await source.read()).cursor;
  assert.equal(snapshotId, null);
  await empty.append([{ city: 'Oslo' }]);
  assert.deepEqual(
    (await source.read({ tableId, snapshotId })).rows.map((r) => r.city),
    ['Oslo'],
  );
});
