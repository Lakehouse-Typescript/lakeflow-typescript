import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileStorage } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { locked } from '../../dist/branch/journal.js';
import { a, b, c, fixture } from './fixtures.mjs';

const privateRef = (table) => Object.keys(table.refs()).find((key) => key !== 'main');
const conflict = { code: 'CONFLICT' };

test('a moved Iceberg branch blocks reads, writes and cleanup before any other pin is released', async (t) => {
  const { lake, sources, ice, delta, mainIce } = await fixture(t);
  const review = await lake.create('review', sources);
  await review.append('stores', [b]);
  const storage = new FileStorage(delta);
  const pins = await storage.list('_lakebranch');
  const table = await LocalTable.open(ice);
  const ref = privateRef(table);
  const moved = await table.append([c], { branch: ref });
  assert.equal((await review.check()).ok, false);
  await assert.rejects(review.read('stores'), conflict);
  await assert.rejects(review.readBase('stores'), conflict);
  await assert.rejects(Array.fromAsync(review.scan('stores')), conflict);
  await assert.rejects(review.changes('stores', ['id']), conflict);
  await assert.rejects(review.append('stores', [c]), conflict);
  await assert.rejects(review.drop(), conflict);
  assert.deepEqual((await LocalTable.open(ice)).refs(), moved.refs());
  assert.deepEqual(await storage.list('_lakebranch'), pins);
  assert.equal((await lake.list())[0].status, 'open');
  assert.deepEqual(await mainIce(), [a]);

  const saved = await moved.renameBranch(ref, 'external');
  await saved.setRef(ref, table.refs()[ref]['snapshot-id'], 'branch');
  assert.deepEqual(await review.changes('stores', ['id']), [{ type: 'insert', after: b }]);
  await review.drop();
  assert.deepEqual((await LocalTable.open(ice)).refs().external, moved.refs()[ref]);
});

test('a changed Delta marker preserves the preceding Iceberg pin', async (t) => {
  const { lake, sources, ice, delta } = await fixture(t);
  const review = await lake.create('review', { stores: sources.stores, orders: sources.orders });
  const refs = (await LocalTable.open(ice)).refs();
  const storage = new FileStorage(delta);
  const [file] = await storage.list('_lakebranch');
  const key = '_lakebranch/' + file.name;
  await storage.remove(key);
  await storage.create(key, Buffer.from('changed'));
  await assert.rejects(review.drop(), conflict);
  assert.deepEqual((await LocalTable.open(ice)).refs(), refs);
  await storage.remove(key);
  await review.drop();
});

test('a missing pin blocks scans and permits idempotent cleanup', async (t) => {
  const { lake, sources, ice } = await fixture(t);
  const review = await lake.create('review', { stores: sources.stores });
  const table = await LocalTable.open(ice);
  await table.removeRef(privateRef(table));
  await assert.rejects(review.read('stores'), conflict);
  await review.drop();
  assert.deepEqual(await lake.list(), []);
});

test('an acknowledged private append must belong to the pending edit', async (t) => {
  const { lake, sources, ice } = await fixture(t);
  const review = await lake.create('review', { stores: sources.stores });
  const append = LocalTable.prototype.append;
  t.mock.method(LocalTable.prototype, 'append', async function (rows, options) {
    const written = await append.call(this, rows, options);
    return append.call(written, [c], { branch: options.branch });
  });
  await assert.rejects(review.append('stores', [b]), conflict);
  await assert.rejects(review.read('stores'), conflict);
  await assert.rejects(review.drop(), conflict);
  const changed = await LocalTable.open(ice);
  await changed.renameBranch(privateRef(changed), 'external');
  await review.drop();
});

test('cleanup recognizes its own committed edit after a lost response', async (t) => {
  const { lake, sources, ice } = await fixture(t);
  const review = await lake.create('review', { stores: sources.stores });
  const append = LocalTable.prototype.append;
  t.mock.method(LocalTable.prototype, 'append', async function (rows, options) {
    await append.call(this, rows, options);
    throw new Error('response lost');
  });
  await assert.rejects(review.append('stores', [b]), /response lost/);
  await lake.open('review').drop();
  assert.equal(privateRef(await LocalTable.open(ice)), undefined);
});

test('cleanup recognizes a private empty seed committed before the journal recorded its head', async (t) => {
  const { lake, sources, work, ice } = await fixture(t, { empty: true });
  await lake.create('review', { stores: sources.stores });
  await locked(work, async (log) => {
    const s = log.find('review');
    s.status = 'creating';
    s.entries[0].head = null;
    log.save(s);
  });
  await lake.open('review').drop();
  assert.equal(privateRef(await LocalTable.open(ice)), undefined);
});

for (const stage of ['before claim', 'after claim']) {
  test('Delta cleanup preserves a replacement marker ' + stage, async (t) => {
    const { lake, sources, delta } = await fixture(t);
    const review = await lake.create('review', { orders: sources.orders });
    const storage = new FileStorage(delta);
    const key = '_lakebranch/' + (await storage.list('_lakebranch'))[0].name;
    const external = Buffer.from('external marker');
    const read = FileStorage.prototype.read;
    let replaced = false;
    t.mock.method(FileStorage.prototype, 'read', async function (name, ...args) {
      const result = await read.call(this, name, ...args);
      if (!replaced && (stage === 'before claim' ? name === key : name.startsWith(key + '.dropping-'))) {
        replaced = true;
        if (name === key) {
          await storage.remove(key);
        }
        assert.equal(await storage.create(key, external), true);
      }
      return result;
    });
    await assert.rejects(review.drop(), conflict);
    assert.equal(replaced, true);
    assert.deepEqual(Buffer.from(await storage.read(key)), external);
    assert.equal((await lake.list())[0].status, 'dropping');
    await storage.remove(key);
    await lake.open('review').drop();
    assert.deepEqual(await storage.list('_lakebranch'), []);
  });
}

test('a crash after claiming a marker preserves the vacuum guard and cleanup resumes', async (t) => {
  const { lake, sources, delta } = await fixture(t);
  const review = await lake.create('review', { orders: sources.orders });
  const storage = new FileStorage(delta);
  const remove = FileStorage.prototype.remove;
  const interruption = t.mock.method(FileStorage.prototype, 'remove', async function (key) {
    if (key.includes('.dropping-')) {
      throw new Error('interrupted');
    }
    return remove.call(this, key);
  });
  await assert.rejects(review.drop(), /interrupted/);
  assert.match((await storage.list('_lakebranch'))[0].name, /\.dropping-/);
  interruption.mock.restore();
  await lake.open('review').drop();
  assert.deepEqual(await storage.list('_lakebranch'), []);
  assert.deepEqual(await lake.list(), []);
});
