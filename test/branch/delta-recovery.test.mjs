import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DeltaTable, FileStorage, openTable } from 'delta-typescript';
import { Lakebranch } from 'lakeflow/branch';
import { locked } from '../../dist/branch/journal.js';
import { a, b, c, fixture } from './fixtures.mjs';

const commit = (version) => '_delta_log/' + String(version).padStart(20, '0') + '.json';
const conflict = { code: 'CONFLICT' };

test('an unchanged Delta input verifies one snapshot per check and preview', async (t) => {
  const { lake, delta, sources } = await fixture(t);
  await (await openTable(delta)).append([b]);
  const review = await lake.create('input', { orders: sources.orders });
  const files = t.mock.method(DeltaTable.prototype, 'files');
  assert.equal((await review.check()).ok, true);
  assert.equal(files.mock.callCount(), 1);
  assert.deepEqual((await review.preview('orders', ['id'])).rows, [a, b]);
  assert.equal(files.mock.callCount(), 2);
  files.mock.restore();
  const restore = await replaceAppend(delta);
  assert.equal((await review.check()).ok, false);
  await assert.rejects(review.preview('orders', ['id']), conflict);
  await restore();
  await (await openTable(delta)).append([c]);
  assert.deepEqual((await review.preview('orders', ['id'])).rows, [a, b, c]);
  assert.equal((await review.check()).ok, false);
  await review.drop();
});

// A restored table can keep its UUID, version number and review marker.
async function replaceAppend(delta) {
  const storage = new FileStorage(delta);
  const key = commit(1);
  const original = await storage.read(key);
  await storage.remove(key);
  await (await openTable(delta)).append([c]);
  return async () => {
    await storage.remove(key);
    assert.equal(await storage.create(key, original), true);
  };
}

test('review pins the Delta snapshot across a restore and workspace restart', async (t) => {
  const { lake, work, delta, sources, mainDelta, mainIce } = await fixture(t);
  await (await openTable(delta)).append([b]);
  const review = await lake.create('orders', { stores: sources.stores, orders: sources.orders });
  await review.append('stores', [b]);
  await review.overwrite('orders', [a]);
  const { revision } = await review.check();
  const restore = await replaceAppend(delta);
  const branch = new Lakebranch(work).open('orders');
  const report = await branch.check();
  assert.equal(report.ok, false);
  assert.match(report.changes[1].conflict, /pinned Delta snapshot/);
  for (const op of [
    () => branch.readBase('orders'),
    () => branch.read('orders'),
    () => branch.preview('orders', ['id']),
    () => branch.append('orders', [b]),
    () => branch.merge({ revision, allowPartial: true }),
  ]) {
    await assert.rejects(op(), conflict);
  }
  assert.deepEqual(await mainIce(), [a]);
  assert.deepEqual(await mainDelta(), [a, c]);
  await restore();
  assert.deepEqual(await branch.readBase('orders'), [a, b]);
  await branch.merge({ revision, allowPartial: true });
  assert.deepEqual(await mainDelta(), [a]);
  await branch.drop();
});

test('the active files identify a fork even when the last log entry is identical', async (t) => {
  const { lake, delta, sources } = await fixture(t);
  const table = await (await openTable(delta)).append([b]);
  await table.append([a]);
  const branch = await lake.create('inventory', { orders: sources.orders });
  const storage = new FileStorage(delta);
  const last = await storage.read(commit(2));
  await storage.remove(commit(2));
  await replaceAppend(delta);
  await storage.create(commit(2), last);
  assert.equal((await branch.check()).ok, false);
  await branch.drop();
});

test('a checkpoint preserves the reviewed Delta snapshot and its private edits', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  const table = await (await openTable(delta)).append([b]);
  const branch = await lake.create('checkpoint', { orders: sources.orders });
  await branch.append('orders', [c]);
  const { revision } = await branch.check();
  await table.checkpoint();
  assert.equal((await branch.check()).ok, true);
  await branch.merge({ revision });
  assert.deepEqual(await mainDelta(), [a, b, c]);
  await branch.drop();
});

test('a restore while staging the publication stops the final log create', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  await (await openTable(delta)).append([b]);
  const branch = await lake.create('review', { orders: sources.orders });
  await branch.overwrite('orders', [a]);
  const create = FileStorage.prototype.create;
  let staged;
  t.mock.method(FileStorage.prototype, 'create', async function (path, bytes) {
    const saved = await create.call(this, path, bytes);
    if (!staged && saved && path.endsWith('.parquet')) {
      staged = path;
      await replaceAppend(delta);
    }
    return saved;
  });
  await assert.rejects(branch.merge(), conflict);
  assert.ok(staged);
  await assert.rejects(new FileStorage(delta).stat(staged), { code: 'ENOENT' });
  assert.deepEqual(await mainDelta(), [a, c]);
  await branch.drop({ abandon: true });
});

test('resuming a publication checks the exact Delta receipt before completing', async (t) => {
  const { lake, work, delta, sources, mainDelta } = await fixture(t);
  const branch = await lake.create('interrupted', { orders: sources.orders });
  await branch.append('orders', [b]);
  await branch.merge();
  await locked(work, async (log) => {
    const state = log.find('interrupted');
    state.status = 'merging';
    log.save(state);
  });
  const resumed = new Lakebranch(work).open('interrupted');
  const restore = await replaceAppend(delta);
  assert.equal((await resumed.check()).ok, false);
  await assert.rejects(resumed.merge(), conflict);
  assert.deepEqual(await mainDelta(), [a, c]);
  await restore();
  const storage = new FileStorage(delta);
  await (await openTable(delta)).checkpoint();
  const receipt = await storage.read(commit(1));
  await storage.remove(commit(1));
  assert.deepEqual(await mainDelta(), [a, b]);
  assert.equal((await resumed.check()).ok, false);
  await assert.rejects(resumed.merge(), conflict);
  assert.equal(await storage.create(commit(1), receipt), true);
  assert.equal((await resumed.merge()).status, 'merged');
  assert.deepEqual(await mainDelta(), [a, b]);
  await resumed.drop();
});

test('an earlier journal can release its marker and start a fresh Delta review', async (t) => {
  const { lake, work, sources, mainDelta } = await fixture(t);
  const branch = await lake.create('legacy', { orders: sources.orders });
  await branch.append('orders', [b]);
  await locked(work, async (log) => {
    const state = log.find('legacy');
    delete state.entries[0].baseDigest;
    log.save(state);
  });
  assert.equal((await branch.check()).ok, false);
  await assert.rejects(branch.merge(), conflict);
  assert.deepEqual(await mainDelta(), [a]);
  await branch.drop();
  const fresh = await lake.create('legacy', { orders: sources.orders });
  assert.equal((await fresh.check()).ok, true);
  await fresh.drop();
});

test('a restore at the same Delta version during rebase preserves the original review', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  const branch = await lake.create('original', { orders: sources.orders });
  await branch.overwrite('orders', [{ ...a, region: 'changed' }]);
  const { revision } = await branch.check();
  await (await openTable(delta)).append([b]);
  const create = FileStorage.prototype.create;
  let restore;
  t.mock.method(FileStorage.prototype, 'create', async function (path, bytes) {
    const saved = await create.call(this, path, bytes);
    if (!restore && saved && path.startsWith('_lakebranch/')) {
      restore = await replaceAppend(delta);
    }
    return saved;
  });
  await assert.rejects(branch.rebase('second', { revision, keys: { orders: ['id'] } }), conflict);
  assert.deepEqual(await mainDelta(), [a, c]);
  assert.deepEqual(
    (await lake.list()).map((x) => x.name),
    ['original'],
  );
  assert.equal((await new FileStorage(delta).list('_lakebranch')).length, 1);
  await restore();
  const fresh = await branch.rebase('second', { revision, keys: { orders: ['id'] } });
  assert.deepEqual(await fresh.readBase('orders'), [a, b]);
  await fresh.drop();
  await branch.drop();
});

for (const [source, resume, when] of [
  ['a read-only Delta input', false, 2],
  ['a resumed Delta append', true, 2],
  ['an unconfirmed Delta receipt', true, 1],
]) {
  test('a same-version restore during marker validation blocks publication for ' + source, async (t) => {
    const { lake, work, sources, delta, mainDelta, mainIce } = await fixture(t);
    await (await openTable(delta)).append([b]);
    const restore = await replaceAppend(delta);
    const review = await lake.create('delivery', sources);
    const added = { id: 4n, region: 'south' };
    if (resume) {
      await review.append('orders', [added]);
    }
    await review.append('stores', [added]);
    if (resume) {
      const create = FileStorage.prototype.create;
      const lost = t.mock.method(FileStorage.prototype, 'create', async function (key, data) {
        const saved = await create.call(this, key, data);
        if (saved && key === commit(2)) {
          throw new Error('response lost after commit');
        }
        return saved;
      });
      await assert.rejects(review.merge({ allowPartial: true }));
      lost.mock.restore();
    }
    assert.deepEqual(await mainDelta(), resume ? [a, c, added] : [a, c]);
    const read = FileStorage.prototype.read;
    let markers = 0;
    t.mock.method(FileStorage.prototype, 'read', async function (key, ...args) {
      const bytes = await read.call(this, key, ...args);
      // Replace only the base, preserving the marker and any later commit receipt.
      if (key.startsWith('_lakebranch/') && ++markers === when) {
        await restore();
      }
      return bytes;
    });
    const branch = new Lakebranch(work).open('delivery');
    await assert.rejects(branch.merge({ allowPartial: true }), conflict);
    if (when === 1) {
      assert.deepEqual((await branch.check()).published, []);
    }
    assert.deepEqual(await mainDelta(), resume ? [a, b, added] : [a, b]);
    assert.deepEqual(await mainIce(), [a]);
    await branch.drop({ abandon: true });
  });
}

for (const method of ['append', 'overwrite']) {
  test('a restored checkpoint cannot stand in for an interrupted Delta ' + method, async (t) => {
    const { lake, work, sources, delta, mainDelta, mainIce } = await fixture(t);
    const review = await lake.create('delivery', sources);
    await review[method]('orders', [b]);
    await review.append('stores', [b]);
    const create = FileStorage.prototype.create;
    const lost = t.mock.method(FileStorage.prototype, 'create', async function (key, data) {
      const saved = await create.call(this, key, data);
      if (saved && key === commit(1)) {
        throw new Error('response lost after commit');
      }
      return saved;
    });
    await assert.rejects(review.merge({ allowPartial: true }));
    lost.mock.restore();
    const expected = method === 'append' ? [a, b] : [b];
    assert.deepEqual(await mainDelta(), expected);
    const restore = await replaceAppend(delta);
    await (await openTable(delta)).checkpoint();
    await restore();
    assert.deepEqual(await mainDelta(), [a, c]);
    const retry = new Lakebranch(work).open('delivery');
    const report = await retry.check();
    assert.equal(report.ok, false);
    assert.deepEqual(report.published, []);
    await assert.rejects(retry.merge({ allowPartial: true }), conflict);
    assert.deepEqual(await mainIce(), [a]);
    const storage = new FileStorage(delta);
    for (const file of await storage.list('_delta_log')) {
      if (file.name.includes('checkpoint')) {
        await storage.remove('_delta_log/' + file.name);
      }
    }
    await (await openTable(delta)).checkpoint();
    assert.equal((await retry.merge({ allowPartial: true })).status, 'merged');
    assert.deepEqual(await mainDelta(), expected);
    assert.deepEqual(
      (await mainIce()).sort((x, y) => Number(y.id - x.id)),
      [a, b],
    );
    assert.equal((await openTable(delta)).version, 1n);
    await retry.drop();
  });
}

for (const evidence of ['intact', 'replaced', 'shadowed by a checkpoint']) {
  test('Delta recovery after a later append, receipt ' + evidence, async (t) => {
    const { lake, work, delta, sources, mainDelta, mainIce } = await fixture(t);
    const branch = await lake.create('delivery', sources);
    await branch.append('orders', [b]);
    await branch.append('stores', [c]);
    const { revision } = await branch.check();
    const options = { revision, allowPartial: true };
    const create = FileStorage.prototype.create;
    const lost = t.mock.method(FileStorage.prototype, 'create', async function (key, data) {
      const saved = await create.call(this, key, data);
      if (saved && key === commit(1)) {
        throw new Error('lost response');
      }
      return saved;
    });
    await assert.rejects(branch.merge(options));
    lost.mock.restore();
    assert.deepEqual(await mainDelta(), [a, b]);
    if (evidence !== 'intact') {
      const restore = await replaceAppend(delta);
      if (evidence === 'shadowed by a checkpoint') {
        await (await openTable(delta)).checkpoint();
        await restore();
      }
    }
    await (await openTable(delta)).append([{ id: 4n, region: 'south' }]);
    const before = await mainDelta();
    const reopened = new Lakebranch(work).open('delivery');
    const report = await reopened.check();
    assert.equal(report.ok, false);
    assert.deepEqual(report.published, evidence === 'intact' ? ['orders'] : []);
    assert.equal(report.changes[0].current, 2n);
    await assert.rejects(new Lakebranch(work).open('delivery').merge(options), conflict);
    assert.deepEqual(await mainDelta(), before);
    assert.deepEqual(await mainIce(), [a]);
    await reopened.drop({ abandon: true });
  });
}
