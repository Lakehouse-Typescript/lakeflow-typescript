import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { rename } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s } from 'delta-typescript';
import { defineSchema, required, optional, equal } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Pipeline, expect } from 'lakeflow-typescript';
import { deltaChanges, mergeDelta, publishDelta } from 'lakeflow-typescript/delta';
import { icebergChanges, mergeIceberg, publishIceberg } from 'lakeflow-typescript/iceberg';
import { temporary } from './temp.mjs';

const icebergSchema = defineSchema([
  required('id', 'long'),
  required('region', 'string'),
  optional('label', 'string'),
]);
const deltaSchema = s.struct({ id: s.long(), region: s.string(), label: s.string().nullable() });
const partitionSpec = {
  'spec-id': 0,
  fields: [{ 'field-id': 1000, 'source-id': 2, name: 'region', transform: 'identity' }],
};
const key = { keys: ['id'] };
const metadata = ['_change_type', '_commit_version', '_commit_timestamp', '_snapshot_id'];
const a = { id: 9007199254740993n, region: 'north', label: '初' };
const b = { id: 2n, region: 'west', label: null };
const c = { id: 3n, region: 'east', label: 'C' };
const changed = { ...a, label: 'new' };
const sort = (rows) => rows.slice().sort((x, y) => (x.id === y.id ? 0 : x.id < y.id ? -1 : 1));
const readIceberg = async (path) => sort(await Array.fromAsync((await LocalTable.open(path)).scan()));
const readDelta = async (path) => sort(await (await openTable(path)).read());

function openPipeline(root, connector, enabled = true) {
  const p = new Pipeline('replication', { checkpoint: join(root, 'lakeflow.sqlite') });
  const feed = p.connect('feed', connector, { expectations: [expect('gate', () => enabled, 'fail')] });
  const options = {
    ...key,
    sequenceBy: (row) => row._commit_version,
    applyAsDeletes: (row) => row._change_type === 'delete',
    except: metadata,
  };
  p.autoCdc('current', feed, options);
  p.autoCdc('history', feed, { ...options, storedAs: 2 });
  return p;
}

for (const formatVersion of [2, 3]) {
  test(`Iceberg v${formatVersion} → Delta handles updates, deletes, failed batches, restart and empty output`, async (t) => {
    const root = temporary(t);
    const source = join(root, 'source');
    const target = join(root, 'target');
    let table = await LocalTable.create(source, icebergSchema, { formatVersion, partitionSpec });
    await createTable(target, deltaSchema, { rows: [c], partitionBy: ['region'] });
    const open = (enabled) => openPipeline(root, icebergChanges(source, key), enabled);
    const publish = async () => publishDelta(await openTable(target), open().read('current'));
    assert.equal((await open().run()).metrics[0].written, 0);
    table = await table.append([a, b]);
    await open().run();
    await publish();
    assert.deepEqual(await readDelta(target), sort([a, b]));
    table = await table.updateWhere(equal('id', a.id), { label: 'new' });
    table = await table.deleteWhere(equal('id', b.id));
    table = await table.append([c]);
    await assert.rejects(open(false).run(), /gate/);
    assert.deepEqual(sort(open().read('current')), sort([a, b]));
    assert.equal((await open().run()).metrics[0].written, 3);
    assert.equal((await open().run()).metrics[0].written, 0);
    await publish();
    assert.deepEqual(await readDelta(target), sort([changed, c]));
    assert.deepEqual(await readDelta(target), await readIceberg(source));
    const feed = open().read('feed');
    assert.deepEqual(
      feed.map((row) => row._commit_version),
      [1n, 1n, 2n, 3n, 4n],
    );
    assert.equal(feed.at(-1)._snapshot_id, table.currentSnapshot()['snapshot-id']);
    assert.ok(feed[0]._commit_timestamp instanceof Date);
    assert.deepEqual(
      open()
        .read('history')
        .filter((r) => r.id === a.id)
        .map((r) => [r.__START_AT, r.__END_AT]),
      [
        [1n, 2n],
        [2n, null],
      ],
    );
    await publishIceberg(table, []);
    await open().run();
    await publish();
    assert.deepEqual(await readDelta(target), []);
    await open().run({ fullRefresh: true });
    assert.deepEqual(open().read('current'), []);
  });
}

test('Delta → partitioned Iceberg → Delta reconciles overwrites and unchanged keys', async (t) => {
  const root = temporary(t);
  const source = join(root, 'source');
  const target = join(root, 'target');
  const output = join(root, 'output');
  let delta = await createTable(source, deltaSchema, { changeDataFeed: true, rows: [a, b] });
  await createTable(output, deltaSchema);
  const initial = await LocalTable.create(target, icebergSchema, { formatVersion: 3, partitionSpec });
  await initial.append([c]);
  const open = () => openPipeline(root, deltaChanges(source, key));
  const back = () => openPipeline(join(root, 'back'), icebergChanges(target, key));
  async function transfer(expected) {
    await open().run();
    const handle = await LocalTable.open(target);
    await publishIceberg(handle, open().read('current'));
    assert.deepEqual(await readIceberg(target), sort(expected));
    await back().run();
    await publishDelta(await openTable(output), back().read('current'));
    assert.deepEqual(await readDelta(output), sort(expected));
    assert.deepEqual(await readDelta(output), await readDelta(source));
  }
  await transfer([a, b]);
  delta = await publishDelta(delta, [changed, b]);
  await transfer([changed, b]);
  assert.deepEqual(
    open()
      .read('feed')
      .map((row) => row._change_type),
    ['insert', 'insert', 'update_postimage'],
  );
  assert.equal(
    open()
      .read('history')
      .filter((row) => row.id === b.id).length,
    1,
  );
  delta = await publishDelta(delta, [changed, b]);
  assert.equal((await open().run()).metrics[0].written, 0);
  delta = await delta.delete({ where: 'id = 2' });
  delta = await delta.append([c]);
  await transfer([changed, c]);
  assert.equal((await open().run()).metrics[0].written, 0);
  await publishDelta(delta, []);
  await transfer([]);
  assert.equal((await back().run()).metrics[0].written, 0);
});

test('Delta pairs before and after images by key and handles primary key changes', async (t) => {
  const path = temporary(t);
  let table = await createTable(path, deltaSchema, { changeDataFeed: true, rows: [b] });
  table = await table.update({ where: 'id = 2', values: { label: 'updated' } });
  table = await table.update({ where: 'id = 2', values: { id: 3n } });
  const { rows } = await deltaChanges(path, { ...key, start: 1n }).read();
  assert.deepEqual(
    rows.map((r) => [r._commit_version, r.id, r._change_type]),
    [
      [1n, 2n, 'update_postimage'],
      [2n, 2n, 'delete'],
      [2n, 3n, 'insert'],
    ],
  );
  await table.append([b, b]);
  await assert.rejects(deltaChanges(path, key).read(), /Duplicate Delta key/);
});

test('Iceberg snapshot bootstrap works after expiration and refuses a divergent branch', async (t) => {
  const path = temporary(t);
  let table = await LocalTable.create(path, icebergSchema, { formatVersion: 2 });
  table = await table.append([a]);
  table = await table.append([b]);
  table = await table.expireSnapshots({ olderThan: Date.now() + 1000 });
  assert.equal(table.metadata.snapshots.length, 1);
  await assert.rejects(icebergChanges(path, key).read(), /retained parent/);
  const source = icebergChanges(path, { ...key, initial: 'snapshot' });
  const start = await source.read();
  assert.deepEqual(
    start.rows.map((row) => row._commit_version),
    [2n, 2n],
  );
  table = await table.append([c]);
  const next = await source.read(start.cursor);
  assert.deepEqual(
    next.rows.map((r) => r.id),
    [c.id],
  );
  await table.rollback(start.cursor.snapshotId);
  await assert.rejects(source.read(next.cursor), /ancestor/);
});

test('stale Iceberg publication preserves concurrent data', async (t) => {
  const path = temporary(t);
  const stale = await LocalTable.create(path, icebergSchema);
  await stale.append([a]);
  await assert.rejects(publishIceberg(stale, [b]), /snapshot|conflict/i);
  assert.deepEqual(await readIceberg(path), [a]);
});

for (const format of ['iceberg', 'delta']) {
  test(`${format} detects a replacement table at the same location`, async (t) => {
    const dir = temporary(t);
    const path = join(dir, 'source');
    const create = () =>
      format === 'iceberg'
        ? LocalTable.create(path, icebergSchema)
        : createTable(path, deltaSchema, { changeDataFeed: true });
    await create();
    const source = format === 'iceberg' ? icebergChanges(path, key) : deltaChanges(path, key);
    const { cursor } = await source.read();
    await rename(path, join(dir, 'old'));
    await create();
    await assert.rejects(source.read(cursor), /replaced/);
  });
}

test('a Delta table with the default settings can drive a full-snapshot Iceberg mirror', async (t) => {
  const root = temporary(t);
  const input = join(root, 'delta');
  const output = join(root, 'iceberg');
  const table = await createTable(input, deltaSchema, { rows: [a, b] });
  await LocalTable.create(output, icebergSchema);
  await assert.rejects(deltaChanges(input, key).read(), /change data feed was disabled/i);
  const p = new Pipeline('snapshot');
  const view = p.materializedView('orders', [], async () => (await openTable(input)).read());
  async function publish() {
    await p.run();
    await publishIceberg(await LocalTable.open(output), p.read(view));
    assert.deepEqual(await readIceberg(output), await readDelta(input));
  }
  await publish();
  await publishDelta(table, [changed]);
  await publish();
});

test('stale Delta publication preserves concurrent data', async (t) => {
  const path = temporary(t);
  const stale = await createTable(path, deltaSchema);
  await stale.append([a]);
  await assert.rejects(publishDelta(stale, [b]), { deltaCode: 'COMMIT_CONFLICT' });
  assert.deepEqual(await readDelta(path), [a]);
});

test('Iceberg guards reserved columns, invalid identifiers and duplicate feed keys', async (t) => {
  const root = temporary(t);
  const path = join(root, 'table');
  const table = await LocalTable.create(path, icebergSchema);
  await table.append([a, a]);
  await assert.rejects(icebergChanges(path, key).read(), /Duplicate Iceberg key/);
  await assert.rejects(icebergChanges(path, { keys: ['unknown'] }).read(), /Unknown Iceberg key/);
  const reserved = join(root, 'reserved');
  await LocalTable.create(reserved, defineSchema([required('id', 'long'), required('_snapshot_id', 'long')]));
  await assert.rejects(icebergChanges(reserved, key).read(), /Reserved Iceberg change column/);
});

for (const direction of ['Delta to Iceberg', 'Iceberg to Delta']) {
  test(`${direction} incremental merges resume after a lost acknowledgement`, async (t) => {
    const root = temporary(t);
    const source = join(root, 'events');
    const target = join(root, 'target');
    const deltaSource = direction.startsWith('Delta');
    const unrelated = { id: 9n, region: 'west', label: 'unrelated' };
    const delta = await createTable(deltaSource ? source : target, deltaSchema, {
      changeDataFeed: true,
      rows: deltaSource ? [a, b] : [unrelated],
      partitionBy: ['region'],
    });
    const ice = await (
      await LocalTable.create(deltaSource ? target : source, icebergSchema, {
        formatVersion: 3,
        partitionSpec,
      })
    ).append(deltaSource ? [unrelated] : [a, b]);
    function open() {
      const p = new Pipeline('incremental', { checkpoint: join(root, 'state.sqlite') });
      const stream = p.connect(
        'changes',
        deltaSource ? deltaChanges(source, key) : icebergChanges(source, key),
      );
      return { run: () => p.run(), deliver: (write) => p.deliver('replica', stream, write) };
    }
    const read = () => (deltaSource ? readIceberg(target) : readDelta(target));
    const write = async (rows) =>
      deltaSource
        ? mergeIceberg(await LocalTable.open(target), rows, ['id'])
        : mergeDelta(await openTable(target), rows, ['id']);
    await open().run();
    assert.equal(await open().deliver(write), 2);
    assert.deepEqual(await read(), sort([a, b, unrelated]));
    if (deltaSource) {
      const next = await publishDelta(delta, [changed, c]);
      await next.update({ where: 'id = 3', values: { label: 'C2' } });
    } else {
      const next = await publishIceberg(ice, [changed, c]);
      await next.updateWhere(equal('id', 3n), { label: 'C2' });
    }
    await open().run();
    await open().run();
    await assert.rejects(
      open().deliver(async (rows) => {
        assert.equal(rows.length, 4);
        await write(rows);
        throw new Error('lost acknowledgement');
      }),
      /lost acknowledgement/,
    );
    const expected = sort([changed, { ...c, label: 'C2' }, unrelated]);
    assert.deepEqual(await read(), expected);
    const version = async () =>
      deltaSource
        ? (await LocalTable.open(target)).currentSnapshot()['snapshot-id']
        : (await openTable(target)).version;
    const before = await version();
    assert.equal(await open().deliver(write), 4);
    assert.deepEqual(await read(), expected);
    assert.equal(await version(), before);
    assert.equal(await open().deliver(write), 0);
  });
}

for (const source of ['delta', 'iceberg']) {
  test(`${source} change delivery survives a process exit after the target commit`, async (t) => {
    const root = temporary(t);
    const input = join(root, 'source');
    const output = join(root, 'output');
    const fromDelta = source === 'delta';
    const delta = await createTable(fromDelta ? input : output, deltaSchema, {
      changeDataFeed: true,
      rows: [a, b],
    });
    const ice = await (
      await LocalTable.create(fromDelta ? output : input, icebergSchema, { formatVersion: 2 })
    ).append([a, b]);
    if (fromDelta) await publishDelta(delta, [changed, c]);
    else await publishIceberg(ice, [changed, c]);
    function run(phase) {
      const worker = fileURLToPath(new URL('./delivery-worker.mjs', import.meta.url));
      const child = spawnSync(process.execPath, [worker, root, source, phase], { encoding: 'utf8' });
      assert.equal(child.status, phase === 'interrupt' ? 42 : 0, child.stderr);
      return child.stdout.trim();
    }
    run('ingest');
    run('interrupt');
    const read = () => (fromDelta ? readIceberg(output) : readDelta(output));
    assert.deepEqual(await read(), sort([changed, c]));
    assert.equal(run('resume'), '5');
    assert.equal(run('resume'), '0');
    assert.deepEqual(await read(), sort([changed, c]));
  });
}

for (const format of ['delta', 'iceberg']) {
  test(`${format} catches up in whole commits and resumes at the next commit after restart`, async (t) => {
    const dir = temporary(t);
    const path = join(dir, 'input');
    const checkpoint = join(dir, 'db');
    const options = { keys: ['id'], maxCommits: 1 };
    if (format === 'delta') {
      let table = await createTable(path, deltaSchema, { rows: [a, b], changeDataFeed: true });
      table = await publishDelta(table, [changed, c]);
      await publishDelta(table, []);
    } else {
      let table = await (await LocalTable.create(path, icebergSchema, { formatVersion: 3 })).append([a, b]);
      table = await publishIceberg(table, [changed, c]);
      await publishIceberg(table, []);
    }
    const open = () => {
      const p = new Pipeline('bounded', { checkpoint });
      p.connect('feed', format === 'delta' ? deltaChanges(path, options) : icebergChanges(path, options));
      return p;
    };
    for (const [i, count] of [2, 3, 2, 0].entries()) {
      const update = await open().run();
      assert.equal(update.metrics[0].written, count);
      assert.equal(Boolean(update.hasMore), i < 2);
    }
    const rows = open().read('feed');
    assert.equal(rows.length, 7);
    assert.equal(new Set(rows.slice(2, 5).map((r) => r._commit_version)).size, 1);
    assert.equal(rows.filter((r) => r._change_type === 'delete').length, 3);
  });
}

test('REST Iceberg resumes whole commits and safely replays a merge after a lost acknowledgement', async (t) => {
  const { SQLiteCatalog } = await import('iceberg-typescript/catalog-sql');
  const { RestCatalog } = await import('iceberg-typescript/rest');
  const { createIcebergRestHandler } = await import('iceberg-typescript/server');
  const root = temporary(t);
  const store = await SQLiteCatalog.open(':memory:', { warehouse: root });
  t.after(() => store.close());
  const handler = createIcebergRestHandler(store, { allowUnauthenticated: true });
  const catalog = await RestCatalog.connect('http://catalog.invalid', {
    allowLocalFileIO: true,
    fetch: (url, options) => handler(new Request(url, options)),
  });
  const table = { namespace: ['sales'], name: 'orders' };
  const target = { ...table, name: 'replica' };
  await catalog.createNamespace(table.namespace);
  const input = { catalog, table, catalogId: 'sales-warehouse' };
  let source = await catalog.createTable(table, icebergSchema, { formatVersion: 2 });
  source = await source.append([a, b]);
  const destination = await catalog.createTable(target, icebergSchema, { formatVersion: 2 });
  const unrelated = { ...b, id: 41n };
  await destination.append([unrelated]);
  const open = (id = input.catalogId) => {
    const p = new Pipeline('rest_mirror', { checkpoint: join(root, 'pipeline.sqlite') });
    const stream = p.connect(
      'source',
      icebergChanges({ ...input, catalogId: id }, { ...key, maxCommits: 1 }),
    );
    return {
      run: () => p.run(),
      deliver: (write) => p.deliver('mirror', stream, write),
      rows: () => p.read(stream),
    };
  };
  const write = async (rows) => mergeIceberg(await catalog.loadTable(target), rows, key.keys);
  const read = async () => sort(await Array.fromAsync((await catalog.loadTable(target)).scan()));
  const snapshot = async () => (await catalog.loadTable(target)).currentSnapshot()['snapshot-id'];
  assert.equal((await open().run()).metrics[0].written, 2);
  await assert.rejects(mergeIceberg(destination, open().rows(), key.keys), /snapshot|conflict/i);
  assert.equal(await open().deliver(write), 2);
  assert.deepEqual(await read(), sort([a, b, unrelated]));
  const bootstrap = icebergChanges(input, { ...key, initial: 'snapshot' });
  const start = await bootstrap.read();
  source = await source.updateWhere(equal('id', a.id), { label: changed.label });
  source = await source.deleteWhere(equal('id', b.id));
  await source.append([c]);
  assert.deepEqual(
    (await bootstrap.read(start.cursor)).rows.map((row) => row._change_type),
    ['update_postimage', 'delete', 'insert'],
  );
  for (const more of [true, true, false]) {
    const result = await open().run();
    assert.equal(result.metrics[0].written, 1);
    assert.equal(Boolean(result.hasMore), more);
  }
  assert.equal(open().rows().length, 5);
  await assert.rejects(
    open().deliver(async (rows) => {
      await write(rows);
      throw new Error('lost acknowledgement');
    }),
    /lost acknowledgement/,
  );
  const before = await snapshot();
  assert.equal(await open().deliver(write), 3);
  assert.equal(await snapshot(), before);
  assert.equal(await open().deliver(write), 0);
  assert.deepEqual(await read(), sort([changed, c, unrelated]));
  await assert.rejects(open('other-warehouse').run(), /changed|identity|refresh/i);
  await assert.rejects(icebergChanges(input, { ...key, signal: AbortSignal.abort() }).read(), {
    name: 'AbortError',
  });
  assert.throws(() => icebergChanges({ ...input, catalogId: ' ' }, key), /catalogId/);
  await catalog.dropTable(table);
  await catalog.createTable(table, icebergSchema, { formatVersion: 2 });
  await assert.rejects(open().run(), /source replaced/);
});
