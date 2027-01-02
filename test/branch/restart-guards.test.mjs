import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { a, b, c, fixture } from './fixtures.mjs';

test('old journals and earlier writers keep branch handles bound across processes', async (t) => {
  const { work, lake, sources } = await fixture(t);
  const original = await lake.create('review', { orders: sources.orders });
  const file = join(work, 'branches.sqlite');
  const db = new DatabaseSync(file);
  t.after(() => db.close());
  // Recreate the earlier schema and retain its original serialized review.
  db.exec(`ALTER TABLE branches RENAME TO old_branches;
    CREATE TABLE branches(name TEXT PRIMARY KEY, body BLOB NOT NULL);
    INSERT INTO branches SELECT * FROM old_branches;
    DROP TABLE old_branches;
    DROP TABLE branch_ids;`);
  const beforeUpgrade = lake.open('review');
  assert.deepEqual(await beforeUpgrade.read('orders'), [a]);
  await original.append('orders', [b]);
  const indexed = () => db.prepare('SELECT id FROM branch_ids WHERE name=?').get('review')?.id;
  assert.equal(indexed(), (await beforeUpgrade.check()).id);
  for (const sql of [
    'UPDATE branches SET body=? WHERE name=?',
    'INSERT OR REPLACE INTO branches(body,name) VALUES (?,?)',
  ]) {
    const stale = lake.open('review');
    const id = randomUUID();
    execFileSync(process.execPath, [
      '--input-type=module',
      '--eval',
      `
      import { DatabaseSync } from 'node:sqlite';
      import { deserialize, serialize } from 'node:v8';
      const [,file,sql,id] = process.argv;
      const db = new DatabaseSync(file);
      const row = db.prepare('SELECT body FROM branches WHERE name=?').get('review');
      db.prepare(sql).run(serialize({...deserialize(row.body), id}), 'review');
      db.close();
    `,
      file,
      sql,
      id,
    ]);
    assert.equal(indexed(), undefined);
    await assert.rejects(stale.drop(), { code: 'NOT_FOUND' });
    const current = lake.open('review');
    assert.equal((await current.check()).id, id);
    await current.overwrite('orders', [b]);
    assert.equal(indexed(), id);
    assert.deepEqual(await current.read('orders'), [b]);
  }
  await lake.open('review').drop();
  assert.equal(indexed(), undefined);
});

test('a failed identity write rolls back the journal body and staged Delta files together', async (t) => {
  const { work, lake, sources } = await fixture(t);
  const review = await lake.create('review', { orders: sources.orders });
  const before = await review.check();
  const db = new DatabaseSync(join(work, 'branches.sqlite'));
  t.after(() => db.close());
  db.exec(
    "CREATE TRIGGER fail_identity BEFORE INSERT ON branch_ids BEGIN SELECT RAISE(ABORT,'identity interrupted'); END;",
  );
  await assert.rejects(review.append('orders', [b]), /identity interrupted/);
  db.exec('DROP TRIGGER fail_identity');
  assert.equal(db.prepare('SELECT count(*) AS n FROM files').get().n, 0);
  const reopened = lake.open('review');
  assert.deepEqual(await reopened.check(), before);
  assert.deepEqual(await reopened.read('orders'), [a]);
  await reopened.append('orders', [b]);
  assert.deepEqual(await reopened.read('orders'), [a, b]);
  await reopened.drop();
});

test('open binds identity before first use and keeps following revisions of that review', async (t) => {
  const { work, lake, sources, mainDelta } = await fixture(t);
  const tables = { orders: sources.orders };
  const missing = lake.open('review');
  const ready = await lake.create('review', tables);
  await assert.rejects(missing.drop(), { code: 'NOT_FOUND' });
  const existing = new Lakebranch(work).open('review');
  await ready.append('orders', [b]);
  assert.deepEqual(await existing.read('orders'), [a, b]);
  let concurrent;
  await ready.check(async () => {
    concurrent = lake.open('review');
    await assert.rejects(concurrent.read('orders'), { code: 'BUSY' });
  });
  assert.deepEqual(await concurrent.read('orders'), [a, b]);

  // Save a separate, unused handle for each operation.
  const operations = [
    (branch) => branch.read('orders'),
    (branch) => Array.fromAsync(branch.scan('orders')),
    (branch) => branch.append('orders', [c]),
    (branch) => branch.overwrite('orders', []),
    (branch) => branch.check(),
    (branch) => branch.merge(),
    (branch) => branch.drop(),
  ];
  const stale = operations.map(() => new Lakebranch(work).open('review'));
  await ready.drop();
  const absent = lake.open('review');
  const replacement = await lake.create('review', tables);
  await replacement.append('orders', [c]);
  const before = await replacement.check();
  await assert.rejects(absent.merge(), { code: 'NOT_FOUND' });
  for (const [i, call] of operations.entries()) {
    await assert.rejects(call(stale[i]), { code: 'NOT_FOUND' });
  }
  assert.deepEqual(await replacement.check(), before);
  assert.deepEqual(await replacement.read('orders'), [a, c]);
  assert.deepEqual(await mainDelta(), [a]);
  await replacement.drop();
});

for (const action of ['rollback', 'append', 'expired history']) {
  test('Iceberg recovery after a lost publication reply, ' + action, async (t) => {
    const { work, lake, ice, sources, mainIce, mainDelta } = await fixture(t);
    const review = await lake.create('release', { stores: sources.stores, orders: sources.orders });
    await review.append('stores', [b]);
    await review.append('orders', [b]);
    const {
      revision,
      changes: [{ base, head }],
    } = await review.check();
    const options = { revision, allowPartial: true };
    const transaction = LocalTable.prototype.transaction;
    const failure = t.mock.method(LocalTable.prototype, 'transaction', async function (...args) {
      await transaction.apply(this, args);
      throw new Error('Lost response');
    });
    await assert.rejects(review.merge(options), /Lost response/);
    failure.mock.restore();
    let table = await LocalTable.open(ice);
    assert.equal(table.currentSnapshot()['snapshot-id'], head);
    if (action !== 'rollback') {
      table = await table.append([c]);
    }
    if (action !== 'append') {
      table = await table.setCurrentSnapshot(base);
    }
    const expired = action === 'expired history';
    if (expired) {
      const now = Date.now() + 10 * 86400000;
      const cleaned = await table.expireSnapshots({
        now,
        olderThan: now,
        retainLast: 1,
        cleanupLevel: 'none',
      });
      assert.deepEqual(
        cleaned.metadata['snapshot-log'].map((entry) => entry['snapshot-id']),
        [base],
      );
    }
    const before = await mainIce();
    const reopened = new Lakebranch(work).open('release');
    const report = await reopened.check();
    assert.equal(report.ok, false);
    assert.deepEqual(report.published, expired ? [] : ['stores']);
    assert.equal(report.changes[0].published, !expired);
    await assert.rejects(new Lakebranch(work).open('release').merge(options), { code: 'CONFLICT' });
    assert.deepEqual(await mainIce(), before);
    assert.deepEqual(await mainDelta(), [a]);
    await reopened.drop({ abandon: true });
  });
}

test('a restart before local Iceberg publication retries the unchanged review once', async (t) => {
  const { lake, work, sources, mainIce } = await fixture(t);
  const review = await lake.create('release', { stores: sources.stores });
  await review.append('stores', [b]);
  const { revision } = await review.check();
  const failure = t.mock.method(LocalTable.prototype, 'transaction', async () => {
    throw new Error('before publication');
  });
  await assert.rejects(review.merge({ revision }), /before publication/);
  failure.mock.restore();
  assert.deepEqual(await mainIce(), [a]);
  const reopened = new Lakebranch(work).open('release');
  assert.equal((await reopened.check()).ok, true);
  assert.deepEqual((await reopened.merge({ revision })).published, ['stores']);
  assert.deepEqual((await new Lakebranch(work).open('release').merge({ revision })).published, ['stores']);
  assert.deepEqual(new Set(await mainIce()), new Set([a, b]));
  await reopened.drop();
});
