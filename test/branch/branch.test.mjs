import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FileStorage, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { locked } from '../../dist/branch/journal.js';
import { fixture, a, b, c } from './fixtures.mjs';

async function reviewMarker(delta) {
  const storage = new FileStorage(delta);
  const [file] = await storage.list('_lakebranch');
  const key = '_lakebranch/' + file.name;
  return { storage, key, bytes: await storage.read(key) };
}

for (const formatVersion of [2, 3]) {
  test(
    'isolated Delta and Iceberg v' +
      formatVersion +
      ' writes, durable review, guarded publication and cleanup',
    async (t) => {
      const { work, lake, sources, ice, delta, mainIce, mainDelta } = await fixture(t, { formatVersion });
      const branch = await lake.create('review', sources);
      const base = await branch.check();
      assert.equal(base.ok, true);
      assert.equal(base.atomic, true);
      await branch.append('orders', [b]);
      await branch.append('orders', [c]);
      await branch.overwrite('stores', [b]);
      assert.deepEqual(await mainDelta(), [a]);
      assert.deepEqual(await mainIce(), [a]);
      assert.deepEqual(await branch.readBase('stores'), [a]);
      assert.deepEqual(await branch.readBase('orders'), [a]);
      assert.deepEqual(await branch.read('stores'), [b]);
      assert.deepEqual(await branch.changes('stores', ['id']), [
        { type: 'delete', before: a },
        { type: 'insert', after: b },
      ]);
      const reopened = new Lakebranch(work).open('review');
      assert.deepEqual(await reopened.read('orders'), [a, b, c]);
      const review = await reopened.check();
      assert.equal(review.ok, true);
      assert.equal(review.atomic, false);
      assert.deepEqual(
        review.changes.map((row) => row.change),
        ['append', 'overwrite'],
      );
      await assert.rejects(reopened.merge({ revision: base.revision, allowPartial: true }), {
        code: 'CONFLICT',
      });
      await assert.rejects(reopened.merge(), { code: 'PARTIAL' });
      await assert.rejects(
        reopened.merge({
          allowPartial: true,
          validate: async ({ read }) => {
            assert.deepEqual(await read('stores'), [b]);
            throw new Error('Rule veto');
          },
        }),
        /Rule veto/,
      );
      assert.deepEqual(await mainDelta(), [a]);
      assert.deepEqual((await reopened.merge({ revision: review.revision, allowPartial: true })).published, [
        'orders',
        'stores',
      ]);
      assert.deepEqual(await mainIce(), [b]);
      assert.deepEqual(await mainDelta(), [a, b, c]);
      assert.equal((await openTable(delta)).version, 1n);
      await reopened.merge();
      assert.equal((await openTable(delta)).version, 1n);
      await assert.rejects(reopened.append('orders', [a]), { code: 'STATE' });
      await reopened.drop();
      assert.deepEqual(await lake.list(), []);
      assert.deepEqual(Object.keys((await LocalTable.open(ice)).refs()), ['main']);
      assert.deepEqual(await mainIce(), [b]);
    },
  );
}

test('empty sources, overwrite and append survive restart', async (t) => {
  const { work, lake, sources, mainIce, mainDelta } = await fixture(t, { empty: true });
  const branch = await lake.create('empty', sources);
  await branch.append('stores', [a]);
  assert.deepEqual(await mainIce(), []);
  await branch.append('orders', [b]);
  await branch.overwrite('orders', [a]);
  await branch.append('orders', [c]);
  assert.deepEqual(await branch.readBase('orders'), []);
  await new Lakebranch(work).open('empty').merge({ allowPartial: true });
  assert.deepEqual(await mainDelta(), [a, c]);
  assert.deepEqual(await mainIce(), [a]);
  await branch.drop();
});

test('Delta publishes only appended files even when their rows repeat existing values', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  await (await openTable(delta)).append([b]);
  const branch = await lake.create('duplicates', { orders: sources.orders });
  await branch.append('orders', [a, a]);
  await branch.append('orders', [c]);
  await branch.merge();
  assert.deepEqual(await mainDelta(), [a, b, a, a, c]);
  assert.equal((await openTable(delta)).version, 2n);
  await branch.drop();
});

test('clearing a private append to empty Delta changes the review but leaves main at its base', async (t) => {
  const { lake, work, sources, delta } = await fixture(t, { empty: true });
  const branch = await lake.create('reset', { orders: sources.orders });
  await branch.append('orders', [a]);
  const previous = await branch.check();
  await branch.overwrite('orders', []);
  const reopened = new Lakebranch(work).open('reset');
  const review = await reopened.check();
  assert.notEqual(review.revision, previous.revision);
  assert.equal(review.changes[0].change, 'none');
  assert.deepEqual(await reopened.changes('orders', ['id']), []);
  await assert.rejects(reopened.merge({ revision: previous.revision }), { code: 'CONFLICT' });
  const result = await reopened.merge({ revision: review.revision });
  assert.equal(result.status, 'merged');
  assert.deepEqual(result.published, []);
  assert.deepEqual(await reopened.merge(), result);
  assert.equal((await openTable(delta)).version, 0n);
  await reopened.drop();
});

test('an empty Delta input remains guarded during a single Iceberg publication', async (t) => {
  const { lake, sources, delta, mainIce } = await fixture(t, { empty: true });
  const branch = await lake.create('guard', sources);
  await branch.overwrite('orders', [a]);
  await branch.overwrite('orders', []);
  await branch.append('stores', [b]);
  assert.equal((await branch.check()).atomic, true);
  await assert.rejects(
    branch.merge({
      validate: async () => {
        await (await openTable(delta)).append([c]);
      },
    }),
    { code: 'CONFLICT' },
  );
  assert.equal((await branch.check()).ok, false);
  assert.deepEqual(await mainIce(), []);
  await branch.drop();
});

test('a fresh append after a reset publishes only the new rows', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t, { empty: true });
  const branch = await lake.create('reset', { orders: sources.orders });
  await branch.append('orders', [a]);
  await branch.overwrite('orders', []);
  await branch.append('orders', [b]);
  assert.equal((await branch.diff())[0].change, 'append');
  assert.deepEqual((await branch.merge()).published, ['orders']);
  assert.deepEqual(await mainDelta(), [b]);
  assert.equal((await openTable(delta)).version, 1n);
  await branch.drop();
});

for (const status of ['open', 'merging']) {
  test('resume an older ' + status + ' journal with an empty Delta overwrite', async (t) => {
    const { lake, sources, work, delta, mainIce } = await fixture(t, { empty: true });
    const branch = await lake.create('resume', sources);
    await branch.append('orders', [a]);
    await branch.overwrite('orders', []);
    await branch.append('stores', [b]);
    // Older journals kept the overwrite flag even after the private table returned to empty.
    const revision = await locked(work, async (log) => {
      const state = log.find('resume');
      state.status = status;
      state.entries[0].edit = 'overwrite';
      log.save(state);
      return state.revision;
    });
    const reopened = new Lakebranch(work).open('resume');
    const result = await reopened.merge({ revision });
    assert.equal(result.status, 'merged');
    assert.deepEqual(result.published, ['stores']);
    assert.equal((await reopened.diff())[0].change, 'none');
    assert.deepEqual(await mainIce(), [b]);
    assert.equal((await openTable(delta)).version, 0n);
    await reopened.drop();
  });
}

test('preflight rejects changes to main before publishing any staged table', async (t) => {
  const { lake, sources, ice, mainIce, mainDelta } = await fixture(t);
  const branch = await lake.create('conflict', sources);
  await branch.append('orders', [b]);
  await branch.append('stores', [c]);
  await (await LocalTable.open(ice)).append([b]);
  assert.equal((await branch.check()).ok, false);
  await assert.rejects(branch.merge({ allowPartial: true }), { code: 'CONFLICT' });
  assert.deepEqual(await mainDelta(), [a]);
  assert.deepEqual(
    (await mainIce()).sort((x, y) => Number(y.id - x.id)),
    [a, b],
  );
  await branch.drop();
});

test('a private Delta log masks competing appends at the same version', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  const branch = await lake.create('conflict', sources);
  await (await openTable(delta)).append([c]);
  assert.deepEqual(await branch.read('orders'), [a]);
  await branch.append('orders', [b]);
  assert.deepEqual(await branch.read('orders'), [a, b]);
  await assert.rejects(branch.merge(), { code: 'CONFLICT' });
  assert.deepEqual(await mainDelta(), [a, c]);
  await branch.drop();
});

test('invalid edits roll back and key diffs distinguish revisions', async (t) => {
  const { lake, sources, mainDelta, mainIce } = await fixture(t);
  const branch = await lake.create('rules', sources);
  const changed = { ...a, region: 'north' };
  for (const table of ['stores', 'orders']) {
    await assert.rejects(branch.append(table, [{ id: 'text', region: 123 }]));
    assert.deepEqual(await branch.read(table), [a]);
    await branch.overwrite(table, [changed, b]);
    assert.deepEqual(await branch.changes(table, ['id']), [
      { type: 'update', before: a, after: changed },
      { type: 'insert', after: b },
    ]);
    await branch.append(table, [b]);
    await assert.rejects(branch.changes(table, ['id']), /unique/);
    await branch.overwrite(table, []);
    assert.deepEqual(await branch.read(table), []);
  }
  await branch.merge({ allowPartial: true });
  assert.deepEqual(await mainDelta(), []);
  assert.deepEqual(await mainIce(), []);
  await branch.drop();
});

test('same-workspace concurrent edits get a retryable error and stale handles stay detached', async (t) => {
  const { lake, work, sources } = await fixture(t);
  const branch = await lake.create('audit', sources);
  await branch.check(async () => {
    await assert.rejects(new Lakebranch(work).open('audit').append('orders', [b]), { code: 'BUSY' });
  });
  await branch.drop();
  const next = await lake.create('audit', sources);
  await assert.rejects(branch.drop(), { code: 'NOT_FOUND' });
  assert.deepEqual(await next.read('orders'), [a]);
  await next.drop();
  await assert.rejects(lake.create('main', sources), { code: 'INVALID' });
  await assert.rejects(lake.create('dup', { a: sources.stores, b: sources.stores }), { code: 'INVALID' });
  assert.deepEqual(await lake.list(), []);
});

for (const method of ['append', 'overwrite']) {
  test('resume after process exit between Delta ' + method + ' and Iceberg publication', async (t) => {
    const { fileURLToPath } = await import('node:url');
    const { spawnSync } = await import('node:child_process');
    const { lake, work, sources, mainDelta, mainIce, delta } = await fixture(t);
    const branch = await lake.create('deploy', sources);
    await branch[method]('orders', [b]);
    await branch.overwrite('stores', [c]);
    const result = spawnSync(
      process.execPath,
      [fileURLToPath(new URL('./recover-worker.mjs', import.meta.url)), work],
      { encoding: 'utf8', timeout: 60000 },
    );
    assert.equal(result.status, 81, result.stderr);
    assert.deepEqual(await mainDelta(), method === 'append' ? [a, b] : [b]);
    assert.deepEqual(await mainIce(), [a]);
    const resumed = new Lakebranch(work).open('deploy');
    const { storage, key, bytes } = await reviewMarker(delta);
    await storage.remove(key);
    const interrupted = await resumed.check();
    assert.equal(interrupted.ok, false);
    assert.deepEqual(interrupted.published, ['orders']);
    await assert.rejects(resumed.merge({ allowPartial: true }), { code: 'CONFLICT' });
    assert.deepEqual(await mainIce(), [a]);
    await storage.create(key, bytes);
    const report = await resumed.check();
    assert.equal(report.ok, true);
    assert.equal(report.status, 'merging');
    assert.deepEqual(report.published, ['orders']);
    await resumed.merge({ allowPartial: true });
    assert.deepEqual(await mainIce(), [c]);
    assert.equal((await openTable(delta)).version, 1n);
    await resumed.drop();
  });
}

test('stream both formats and release the workspace on early return or cancellation', async (t) => {
  const { lake, sources, mainDelta } = await fixture(t);
  const branch = await lake.create('stream', sources);
  for (const table of ['orders', 'stores']) {
    await branch.append(table, [b]);
    assert.deepEqual(await Array.fromAsync(branch.scan(table, { base: true })), [a]);
    const rows = [];
    for await (const row of branch.scan(table)) {
      rows.push(row);
      break;
    }
    assert.equal(rows.length, 1);
    assert.equal((await lake.list()).length, 1);
    const signal = AbortSignal.abort(new Error('stop'));
    await assert.rejects(Array.fromAsync(branch.scan(table, { signal })), /stop/);
    assert.equal((await branch.read(table)).length, 2);
  }
  await assert.rejects(branch.merge({ allowPartial: true, validate: () => false }), { code: 'VALIDATION' });
  assert.deepEqual(await mainDelta(), [a]);
  await branch.drop();
});

test('Iceberg review preserves its complete ancestry across expiration and releases it on drop', async (t) => {
  const { lake, sources, ice } = await fixture(t);
  await (await LocalTable.open(ice)).updateProperties({ 'history.expire.max-ref-age-ms': '1' });
  const branch = await lake.create('long-review', { stores: sources.stores });
  for (const id of [2n, 3n, 4n]) {
    await branch.append('stores', [{ id, region: 'south' }]);
  }
  const now = Date.now() + 10 * 86_400_000;
  const expire = async () =>
    (await LocalTable.open(ice)).expireSnapshots({
      now,
      olderThan: now,
      retainLast: 1,
      cleanupLevel: 'none',
    });
  assert.equal((await expire()).metadata.snapshots.length, 4);
  assert.equal((await branch.check()).ok, true);
  await branch.merge();
  await branch.drop();
  const after = await expire();
  assert.equal(after.metadata.snapshots.length, 1);
  assert.equal((await Array.fromAsync(after.scan())).length, 4);
});

test('each Delta review owns one vacuum guard until its own cleanup', async (t) => {
  const { lake, sources, delta, work } = await fixture(t);
  const storage = new FileStorage(delta);
  const guards = async () => (await storage.list('_lakebranch')).map((file) => file.name);
  const first = await lake.create('one', { orders: sources.orders });
  const [firstId] = await guards();
  const second = await lake.create('two', { orders: sources.orders });
  assert.equal((await guards()).length, 2);
  await first.append('orders', [b]);
  await first.merge();
  assert.equal((await guards()).length, 2);
  assert.deepEqual(await second.read('orders'), [a]);
  await new Lakebranch(work).open('one').drop();
  const active = await guards();
  assert.equal(active.length, 1);
  assert.notEqual(active[0], firstId);
  await second.drop();
  assert.deepEqual(await guards(), []);
});

test('a missing Delta marker blocks edits, reads and publication of dependent Iceberg changes', async (t) => {
  const { lake, sources, delta, mainIce, work } = await fixture(t);
  const branch = await lake.create('review', sources);
  await branch.append('stores', [b]);
  const { storage, key } = await reviewMarker(delta);
  const review = await branch.check();
  await storage.remove(key);
  const reopened = new Lakebranch(work).open('review');
  const error = { code: 'CONFLICT', message: /Restore.*_lakebranch\// };
  await assert.rejects(reopened.append('orders', [c]), error);
  await assert.rejects(reopened.readBase('orders'), error);
  const report = await reopened.check();
  assert.equal(report.ok, false);
  assert.equal(report.revision, review.revision);
  assert.ok(report.changes[0].conflict.includes(key));
  await assert.rejects(reopened.merge({ revision: review.revision }), error);
  assert.deepEqual(await mainIce(), [a]);
  await reopened.drop();
  assert.deepEqual(await lake.list(), []);
});

test('a changed Delta marker is preserved during validation and cleanup', async (t) => {
  const { lake, sources, delta, mainDelta } = await fixture(t);
  const branch = await lake.create('review', { orders: sources.orders });
  await branch.append('orders', [b]);
  const { storage, key, bytes } = await reviewMarker(delta);
  const changed = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), bytes]);
  await assert.rejects(
    branch.merge({
      validate: async () => {
        await storage.remove(key);
        await storage.create(key, changed);
      },
    }),
    { code: 'CONFLICT' },
  );
  assert.deepEqual(await mainDelta(), [a]);
  assert.equal((await branch.check()).ok, false);
  await assert.rejects(branch.drop(), { code: 'CONFLICT' });
  assert.deepEqual(Buffer.from(await storage.read(key)), changed);
  await storage.remove(key);
  await lake.open('review').drop();
  assert.deepEqual(await lake.list(), []);
});

for (const method of ['append', 'overwrite']) {
  test(`Delta rechecks its marker after writing data and before publishing the ${method} log`, async (t) => {
    const { lake, sources, delta, mainDelta } = await fixture(t);
    const branch = await lake.create('review', { orders: sources.orders });
    await branch[method]('orders', [b]);
    const { storage, key, bytes } = await reviewMarker(delta);
    const create = FileStorage.prototype.create;
    let stagedFile;
    t.mock.method(FileStorage.prototype, 'create', async function (path, data) {
      const saved = await create.call(this, path, data);
      if (!stagedFile && saved && path.endsWith('.parquet')) {
        stagedFile = path;
        await storage.remove(key);
      }
      return saved;
    });
    await assert.rejects(branch.merge(), { code: 'CONFLICT' });
    assert.ok(stagedFile);
    await assert.rejects(storage.stat(stagedFile), { code: 'ENOENT' });
    assert.deepEqual(await mainDelta(), [a]);
    await storage.create(key, bytes);
    await branch.merge();
    assert.deepEqual(await mainDelta(), method === 'append' ? [a, b] : [b]);
    await branch.drop();
  });
}
