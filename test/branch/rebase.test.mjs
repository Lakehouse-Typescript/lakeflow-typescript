import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FileStorage, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { a, b, c, fixture } from './fixtures.mjs';

const keys = { orders: ['id'], stores: ['id'] };
const sorted = (rows) => [...rows].sort((x, y) => Number(x.id - y.id));
const conflict = { code: 'CONFLICT' };

for (const formatVersion of [2, 3]) {
  test(
    'rebase keeps concurrent orders and store corrections private across reopen, Iceberg v' + formatVersion,
    async (t) => {
      const { lake, sources, delta, ice, work, mainDelta, mainIce } = await fixture(t, { formatVersion });
      const original = await lake.create('review', sources);
      const corrected = { ...a, region: 'corrected' };
      await original.append('orders', [b]);
      await original.overwrite('stores', [corrected]);
      const { revision } = await original.check();
      await (await openTable(delta)).append([c]);
      await (await LocalTable.open(ice)).append([c]);
      const before = await original.check();
      assert.equal(before.ok, false);
      const inputs = structuredClone(keys);
      const pending = original.rebase('updated', { revision, keys: inputs });
      inputs.orders[0] = 'missing';
      inputs.stores.splice(0);
      const fresh = await pending;
      const reviewed = await fresh.check(async ({ read }) => {
        assert.deepEqual(sorted(await read('orders')), sorted([a, b, c]));
        assert.deepEqual(sorted(await read('stores')), sorted([corrected, c]));
      });
      assert.equal(reviewed.ok, true);
      assert.notEqual(reviewed.revision, revision);
      assert.deepEqual(
        reviewed.changes.map((x) => x.change),
        ['append', 'overwrite'],
      );
      assert.deepEqual(
        reviewed.changes.map((x) => x.base),
        before.changes.map((x) => x.current),
      );
      assert.deepEqual(await original.check(), before);
      assert.deepEqual(await original.read('stores'), [corrected]);
      assert.deepEqual(sorted(await mainDelta()), sorted([a, c]));
      assert.deepEqual(sorted(await mainIce()), sorted([a, c]));
      await assert.rejects(original.merge({ revision, allowPartial: true }), conflict);
      await assert.rejects(fresh.merge({ revision, allowPartial: true }), conflict);
      await assert.rejects(fresh.merge(), { code: 'PARTIAL' });
      await original.drop();
      const reopened = new Lakebranch(work).open('updated');
      assert.deepEqual(await reopened.check(), reviewed);
      await reopened.merge({ revision: reviewed.revision, allowPartial: true });
      assert.deepEqual(sorted(await mainDelta()), sorted([a, b, c]));
      assert.deepEqual(sorted(await mainIce()), sorted([corrected, c]));
      await assert.rejects(reopened.rebase('again', { revision: reviewed.revision, keys }), {
        code: 'STATE',
      });
      await reopened.drop();
    },
  );
}

for (const name of ['orders', 'stores']) {
  test(name + ' rebase from empty keeps identical inserts once and refreshes read-only inputs', async (t) => {
    const { lake, sources, delta, ice } = await fixture(t, { empty: true });
    const other = name === 'orders' ? 'stores' : 'orders';
    const original = await lake.create('original', sources);
    await original.append(name, [a, b]);
    await (await openTable(delta)).append([a, c]);
    await (await LocalTable.open(ice)).append([a, c]);
    const { revision } = await original.check();
    const fresh = await original.rebase('fresh', { revision, keys: { [name]: ['region', 'id'] } });
    assert.deepEqual(sorted(await fresh.readBase(other)), sorted([a, c]));
    assert.deepEqual(sorted(await fresh.read(name)), sorted([a, b, c]));
    assert.deepEqual(await fresh.changes(name, ['id']), [{ type: 'insert', after: b }]);
    assert.deepEqual((await fresh.merge()).published, [name]);
    const again = await original.rebase('again', { revision, keys: { [name]: ['id'] } });
    assert.deepEqual((await again.merge()).published, []);
    await again.drop();
    await fresh.drop();
    await original.drop();
  });

  test(name + ' rebase applies a deletion and keeps a concurrent insert', async (t) => {
    const { lake, sources, delta, ice, mainDelta, mainIce } = await fixture(t);
    const original = await lake.create('original', { [name]: sources[name] });
    await original.overwrite(name, []);
    const source = name === 'orders' ? await openTable(delta) : await LocalTable.open(ice);
    await source.append([b]);
    const { revision } = await original.check();
    const fresh = await original.rebase('fresh', { revision, keys: { [name]: ['id'] } });
    assert.deepEqual(await fresh.read(name), [b]);
    assert.deepEqual(await original.read(name), []);
    await fresh.merge();
    assert.deepEqual(await (name === 'orders' ? mainDelta : mainIce)(), [b]);
    await fresh.drop();
    await original.drop();
  });
}

test('a conflict on the second table cleans up the first private write and all fresh pins', async (t) => {
  const { lake, sources, delta, ice, mainDelta, mainIce } = await fixture(t);
  const branch = await lake.create('review', sources);
  await branch.append('orders', [b]);
  await branch.overwrite('stores', [{ ...a, region: 'staged' }]);
  const live = { ...a, region: 'current' };
  await (await LocalTable.open(ice)).replacePartitions([live], { overwriteByRowFilter: true });
  const before = await branch.check();
  const markers = async () => (await new FileStorage(delta).list('_lakebranch')).map((x) => x.name).sort();
  const refs = async () => Object.keys((await LocalTable.open(ice)).refs()).sort();
  const original = [await markers(), await refs()];
  await assert.rejects(branch.rebase('new', { keys, revision: before.revision }), {
    code: 'CONFLICT',
    message: /stores/,
  });
  assert.deepEqual(await branch.check(), before);
  assert.deepEqual(
    (await lake.list()).map((x) => x.name),
    ['review'],
  );
  assert.deepEqual([await markers(), await refs()], original);
  assert.deepEqual(await mainDelta(), [a]);
  assert.deepEqual(await mainIce(), [live]);
  assert.deepEqual(await branch.read('orders'), [a, b]);
  await branch.drop();
});

test('rebase validates the review, target, and keys before accepting a proposal', async (t) => {
  const { lake, sources, delta } = await fixture(t);
  const branch = await lake.create('audit', { orders: sources.orders });
  const stale = await branch.check();
  await branch.append('orders', [b]);
  const { revision } = await branch.check();
  const valid = { revision, keys: { orders: ['id'] } };
  await assert.rejects(branch.rebase('fresh', { ...valid, revision: stale.revision }), conflict);
  await assert.rejects(branch.rebase('audit', valid), conflict);
  await assert.rejects(branch.rebase('main', valid), { code: 'INVALID' });
  await assert.rejects(branch.rebase('fresh', { revision, keys }), { code: 'NOT_FOUND' });
  for (const fields of [
    null,
    {},
    [],
    { orders: [] },
    { orders: ['bad'] },
    { orders: ['id', 'id'] },
    { orders: new Array(1) },
  ]) {
    await assert.rejects(branch.rebase('fresh', { revision, keys: fields }), { code: 'INVALID' });
  }
  await (await openTable(delta)).append([{ ...a, region: 'different' }]);
  await assert.rejects(branch.rebase('fresh', valid), /unique/);
  assert.deepEqual(
    (await lake.list()).map((x) => x.name),
    ['audit'],
  );
  await branch.drop();
});

test('a malformed name cannot select another review after SQLite encoding', async (t) => {
  const { lake, sources } = await fixture(t);
  const branch = await lake.create('sales\ufffd', sources);
  assert.throws(() => lake.open('sales\ud800'), { code: 'INVALID' });
  await assert.rejects(lake.create('sales\udfff', sources), { code: 'INVALID' });
  await assert.rejects(
    branch.rebase('sales\ud800', { revision: (await branch.check()).revision, keys: {} }),
    { code: 'INVALID' },
  );
  assert.equal((await branch.check()).name, 'sales\ufffd');
  await branch.drop();
});

for (const formatVersion of [2, 3]) {
  test('shared Iceberg files are scanned once, with keys only, v' + formatVersion, async (t) => {
    const { ice, sources, work } = await fixture(t, { formatVersion });
    const lake = new Lakebranch(work, { comparisonRows: 0 });
    const review = await lake.create('review', { stores: sources.stores });
    await review.append('stores', [b]);
    const { revision } = await review.check();
    await (await LocalTable.open(ice)).append([c]);
    const scan = LocalTable.prototype.scan;
    const reads = [];
    t.mock.method(LocalTable.prototype, 'scan', function (options, tasks) {
      return scan.call(
        this,
        { ...options, dataFileObserver: (path) => reads.push([path, options.columns]) },
        tasks,
      );
    });
    assert.deepEqual(await review.changes('stores', ['id']), [{ type: 'insert', after: b }]);
    assert.equal(reads.length, 2);
    assert.deepEqual(reads[0][1], [['id']]);
    reads.length = 0;
    const fresh = await review.rebase('fresh', { revision, keys: { stores: ['id'] } });
    assert.equal(reads.length, 3);
    assert.equal(new Set(reads.map(([path]) => path)).size, 3);
    assert.deepEqual(reads[0][1], [['id']]);
    assert.deepEqual(sorted(await fresh.read('stores')), sorted([a, b, c]));
    assert.deepEqual(sorted((await review.preview('stores', ['id'])).rows), sorted([a, b, c]));
  });
  test(
    'Iceberg rebases include new equality deletes attached to existing files, v' + formatVersion,
    async (t) => {
      const { lake, ice, sources } = await fixture(t, { formatVersion });
      const review = await lake.create('review', { stores: sources.stores });
      await review.append('stores', [b]);
      const current = await (await LocalTable.open(ice)).deleteEqual(['id'], [{ id: a.id }]);
      const corrected = { ...a, region: 'updated' };
      await current.append([corrected]);
      const { revision } = await review.check();
      const fresh = await review.rebase('fresh', { revision, keys: { stores: ['id'] } });
      assert.deepEqual(sorted(await fresh.read('stores')), sorted([corrected, b]));
      assert.deepEqual(await review.changes('stores', ['id']), [{ type: 'insert', after: b }]);
    },
  );
}
for (const table of ['orders', 'stores']) {
  test(table + ' checks for duplicates against shared base keys and respects composite keys', async (t) => {
    const { work, sources } = await fixture(t);
    const lake = new Lakebranch(work, { comparisonRows: 0 });
    const review = await lake.create('review', { [table]: sources[table] });
    const duplicate = { ...a, region: 'duplicate' };
    await review.append(table, [duplicate]);
    await assert.rejects(review.changes(table, ['id']), { code: 'INVALID' });
    assert.deepEqual(await review.changes(table, ['region', 'id']), [{ type: 'insert', after: duplicate }]);
  });
}

for (const formatVersion of [2, 3]) {
  test(
    'Iceberg v' + formatVersion + ' preview scans shared files once and keeps the order on main',
    async (t) => {
      const { ice, sources, work, mainIce } = await fixture(t, { formatVersion });
      const lake = new Lakebranch(work);
      const branch = await lake.create('staged', { stores: sources.stores });
      await branch.append('stores', [b]);
      await (await LocalTable.open(ice)).append([c]);
      const expected = [...(await mainIce()), b];
      const scan = LocalTable.prototype.scan;
      const files = [];
      t.mock.method(LocalTable.prototype, 'scan', function (options, tasks) {
        return scan.call(this, { ...options, dataFileObserver: (file) => files.push(file) }, tasks);
      });
      for (const comparisonRows of [0, 1, 100]) {
        files.length = 0;
        const preview = await new Lakebranch(work, { comparisonRows })
          .open('staged')
          .preview('stores', ['id']);
        assert.deepEqual(preview.rows, expected);
        assert.equal(files.length, 3);
        assert.equal(new Set(files).size, 3);
      }
      await branch.drop();
    },
  );
}

test('Delta preview reads shared Parquet data once while preserving main order', async (t) => {
  const { lake, work, delta, sources, mainDelta } = await fixture(t);
  const branch = await lake.create('staged', { orders: sources.orders });
  await branch.append('orders', [b]);
  await (await openTable(delta)).append([c]);
  const [first] = (await openTable(delta)).files();
  const read = FileStorage.prototype.read;
  let reads = 0;
  t.mock.method(FileStorage.prototype, 'read', function (key, ...rest) {
    if (key === first.path) {
      reads++;
    }
    return read.call(this, key, ...rest);
  });
  const expected = [...(await mainDelta()), b];
  const once = reads;
  assert.ok(once > 0);
  for (const comparisonRows of [0, 1, 100]) {
    reads = 0;
    const { rows, conflicts } = await new Lakebranch(work, { comparisonRows })
      .open('staged')
      .preview('orders', ['id']);
    assert.deepEqual(rows, expected);
    assert.deepEqual(conflicts, []);
    assert.equal(reads, once);
  }
  await branch.drop();
});
