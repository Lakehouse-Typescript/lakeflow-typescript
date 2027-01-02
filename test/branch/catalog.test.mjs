import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';
import { RestCatalog } from 'iceberg-typescript/rest';
import { Lakebranch } from 'lakeflow/branch';
import { root, schema, a, b, c } from './fixtures.mjs';

async function setup(t) {
  const folder = await root(t);
  const token = randomUUID();
  const server = await createSQLiteCatalogServer({
    database: join(folder, 'catalog.sqlite'),
    warehouse: join(folder, 'warehouse'),
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const { port } = await server.listen(0, '127.0.0.1');
  t.after(() => server.close());
  const catalog = await RestCatalog.connect('http://127.0.0.1:' + port, {
    token,
    allowLocalFileIO: true,
    metadataLocationGuard: (location) => ({
      type: 'assert-metadata-location',
      'metadata-location': location,
    }),
  });
  const namespace = ['retail'];
  await catalog.createNamespace(namespace);
  const one = { namespace, name: 'orders' },
    two = { namespace, name: 'stores' };
  for (const id of [one, two]) {
    const table = await catalog.createTable(id, schema);
    if (id === one) {
      await table.append([a]);
    }
  }
  const workspace = join(folder, 'workspace');
  const open = () => new Lakebranch(workspace, { catalog });
  const tables = {
    orders: { format: 'iceberg', identifier: one },
    stores: { format: 'iceberg', identifier: two },
  };
  const branch = await open().create('audit', tables);
  const read = async (id) =>
    (await Array.fromAsync((await catalog.loadTable(id)).scan())).sort((x, y) => Number(y.id - x.id));
  return { catalog, open, branch, read, one, two };
}
test('REST commitTransaction publishes two checked Iceberg snapshots together', async (t) => {
  const { catalog, open, branch, read, one, two } = await setup(t);
  await branch.append('orders', [b]);
  await branch.overwrite('stores', [c]);
  assert.deepEqual(await read(one), [a]);
  assert.deepEqual(await read(two), []);
  assert.deepEqual(
    (await branch.read('orders')).sort((x, y) => Number(y.id - x.id)),
    [a, b],
  );
  assert.deepEqual(await branch.read('stores'), [c]);
  const review = await branch.check();
  assert.equal(review.atomic, true);
  let commits = 0;
  const commit = catalog.commitTransaction.bind(catalog);
  catalog.commitTransaction = async (changes) => {
    assert.equal(changes.length, 2);
    commits++;
    return commit(changes);
  };
  const merged = await open().open('audit').merge({ revision: review.revision });
  assert.equal(commits, 1);
  assert.equal(merged.status, 'merged');
  assert.deepEqual(await read(one), [a, b]);
  assert.deepEqual(await read(two), [c]);
  await branch.drop();
  for (const id of [one, two]) {
    assert.deepEqual(Object.keys((await catalog.loadTable(id)).refs()), ['main']);
  }
});
test('REST preview reads a single catalog revision and preserves the staged branch', async (t) => {
  const { catalog, branch, one, read } = await setup(t);
  await branch.append('orders', [b]);
  const other = { ...b, region: 'east' };
  await (await catalog.loadTable(one)).append([other, c]);
  const load = catalog.loadTable.bind(catalog);
  let reads = 0;
  catalog.loadTable = (...args) => {
    reads++;
    return load(...args);
  };
  assert.deepEqual(await branch.changes('orders', ['id']), [{ type: 'insert', after: b }]);
  assert.equal(reads, 1);
  reads = 0;
  const plan = await branch.preview('orders', ['id']);
  assert.equal(reads, 1);
  assert.deepEqual(plan.conflicts, [{ key: { id: b.id }, base: null, staged: b, current: other }]);
  assert.deepEqual(
    plan.rows.sort((x, y) => Number(y.id - x.id)),
    [a, c, other],
  );
  assert.deepEqual(await read(one), [a, c, other]);
  await assert.rejects(branch.merge(), { code: 'CONFLICT' });
  await branch.drop();
});
test('REST transaction catches concurrent changes to read-only input and keeps target unchanged', async (t) => {
  const { catalog, branch, read, one, two } = await setup(t);
  await branch.append('stores', [b]);
  const commit = catalog.commitTransaction.bind(catalog);
  catalog.commitTransaction = async (changes) => {
    await (await catalog.loadTable(one)).append([c]);
    return commit(changes);
  };
  await assert.rejects(branch.merge());
  assert.deepEqual(await read(one), [a, c]);
  assert.deepEqual(await read(two), []);
  assert.equal((await branch.check()).ok, false);
  await branch.drop({ abandon: true });
});
test('recover an acknowledged REST transaction after a lost response', async (t) => {
  const { catalog, open, branch, read, one, two } = await setup(t);
  await branch.append('orders', [b]);
  await branch.append('stores', [c]);
  const commit = catalog.commitTransaction.bind(catalog);
  catalog.commitTransaction = async (changes) => {
    await commit(changes);
    throw new Error('Lost acknowledgement');
  };
  await assert.rejects(branch.merge(), /Lost acknowledgement/);
  await assert.rejects(branch.drop(), { code: 'STATE' });
  assert.equal((await open().open('audit').merge()).status, 'merged');
  assert.deepEqual(await read(one), [a, b]);
  assert.deepEqual(await read(two), [c]);
  await branch.drop();
});

test('REST review preserves intermediate commits through expiration and releases on drop', async (t) => {
  const { catalog, branch, read, one } = await setup(t);
  for (const id of [2n, 3n, 4n]) {
    await branch.append('orders', [{ id, region: 'south' }]);
  }
  const now = Date.now() + 10 * 86_400_000;
  const expire = () =>
    catalog.expireSnapshots(one, { now, olderThan: now, retainLast: 1, cleanupLevel: 'none' });
  assert.equal((await expire()).metadata.snapshots.length, 4);
  assert.equal((await branch.check()).ok, true);
  await branch.merge();
  await branch.drop();
  assert.equal((await expire()).metadata.snapshots.length, 1);
  assert.equal((await read(one)).length, 4);
});

test('REST rebase stages against new heads and keeps both publications in one transaction', async (t) => {
  const { catalog, branch, one, two, read, open } = await setup(t);
  await branch.append('orders', [b]);
  await branch.append('stores', [a]);
  await (await catalog.loadTable(one)).append([c]);
  await (await catalog.loadTable(two)).append([c]);
  const { revision } = await branch.check();
  const fresh = await branch.rebase('second', { revision, keys: { orders: ['id'], stores: ['id'] } });
  const checked = await fresh.check();
  assert.equal(checked.atomic, true);
  assert.equal(checked.ok, true);
  assert.deepEqual(await read(one), [a, c]);
  assert.deepEqual(await read(two), [c]);
  const commit = catalog.commitTransaction.bind(catalog);
  let commits = 0;
  catalog.commitTransaction = async (changes) => {
    assert.equal(changes.length, 2);
    commits++;
    return commit(changes);
  };
  await open().open('second').merge({ revision: checked.revision });
  assert.equal(commits, 1);
  assert.deepEqual(await read(one), [a, c, b]);
  assert.deepEqual(await read(two), [a, c]);
  await fresh.drop();
  await branch.drop();
});

test('REST rebase aborts when a concurrent writer advances main after the fresh pin', async (t) => {
  const { catalog, branch, one, read, open } = await setup(t);
  await branch.append('orders', [b]);
  const { revision } = await branch.check();
  const original = Object.keys((await catalog.loadTable(one)).refs()).sort();
  const commit = catalog.commitTable.bind(catalog);
  let advanced = false;
  catalog.commitTable = async (change, ...args) => {
    const result = await commit(change, ...args);
    if (!advanced && change.identifier.name === one.name) {
      advanced = true;
      await (await catalog.loadTable(one)).append([c]);
    }
    return result;
  };
  await assert.rejects(branch.rebase('second', { revision, keys: { orders: ['id'] } }), { code: 'CONFLICT' });
  assert.equal(advanced, true);
  assert.deepEqual(
    (await open().list()).map((x) => x.name),
    ['audit'],
  );
  assert.deepEqual(Object.keys((await catalog.loadTable(one)).refs()).sort(), original);
  assert.deepEqual(await read(one), [a, c]);
  assert.equal((await branch.check()).revision, revision);
  await branch.drop();
});

test('REST cleanup preserves all table pins when a later private reference moved', async (t) => {
  const { catalog, open, branch, one, two } = await setup(t);
  const first = (await catalog.loadTable(one)).refs();
  const table = await catalog.loadTable(two);
  const ref = Object.keys(table.refs()).find((key) => key !== 'main');
  const moved = await table.append([c], { branch: ref });
  await assert.rejects(branch.read('stores'), { code: 'CONFLICT' });
  await assert.rejects(branch.drop(), { code: 'CONFLICT' });
  assert.deepEqual((await catalog.loadTable(one)).refs(), first);
  assert.deepEqual((await catalog.loadTable(two)).refs(), moved.refs());
  await catalog.renameBranch(two, ref, 'external');
  await open().open('audit').drop();
  assert.deepEqual((await catalog.loadTable(two)).refs().external, moved.refs()[ref]);
});

const changedAliases = {
  'schema.name-mapping.default': '[{"names":["id","key"],"field-id":1}]',
};

test('a guarded REST transaction pins read-only mappings through publication', async (t) => {
  const { catalog, branch, read, one, two } = await setup(t);
  await branch.append('stores', [b]);
  const commit = catalog.commitTransaction.bind(catalog);
  catalog.commitTransaction = async (changes) => {
    await (await catalog.loadTable(one)).updateProperties(changedAliases);
    return commit(changes);
  };
  await assert.rejects(branch.merge(), /metadata changed/i);
  assert.deepEqual(await read(two), []);
  assert.equal((await branch.check()).ok, false);
  await branch.drop({ abandon: true });
});

test('after a lost REST response the receipt survives a later mapping change', async (t) => {
  const { catalog, branch, read, one, open } = await setup(t);
  await branch.append('orders', [b]);
  const commit = catalog.commitTransaction.bind(catalog);
  catalog.commitTransaction = async (changes) => {
    await commit(changes);
    await (await catalog.loadTable(one)).updateProperties(changedAliases);
    throw new Error('Lost reply');
  };
  await assert.rejects(branch.merge(), /Lost reply/);
  assert.deepEqual(await read(one), [a, b]);
  const retry = open().open('audit');
  const report = await retry.check();
  assert.equal(report.ok, false);
  const [order] = report.changes;
  assert.match(order.conflict, /mapping/);
  assert.equal(order.current, order.head);
  assert.equal(order.published, true);
  await assert.rejects(retry.merge(), { code: 'CONFLICT' });
  assert.deepEqual((await open().open('audit').check()).published, ['orders']);
  await retry.drop({ abandon: true });
});

for (const action of ['rollback', 'partial promotion', 'before publication']) {
  test('REST transaction recovery, ' + action, async (t) => {
    const { catalog, branch, read, one, two, open } = await setup(t);
    await branch.append('orders', [b]);
    await branch.append('stores', [c]);
    const {
      revision,
      changes: [{ base }],
    } = await branch.check();
    const commit = catalog.commitTransaction.bind(catalog);
    let attempts = 0;
    catalog.commitTransaction = async (changes) => {
      if (++attempts > 1) {
        return commit(changes);
      }
      if (action === 'rollback') {
        await commit(changes);
      }
      throw new Error('Interrupted transaction');
    };
    await assert.rejects(branch.merge({ revision }), /Interrupted transaction/);
    if (action === 'rollback') {
      assert.deepEqual(await read(one), [a, b]);
      await catalog.setCurrentSnapshot(one, base);
    }
    if (action === 'partial promotion') {
      const ref = Object.keys((await catalog.loadTable(one)).refs()).find((key) => key !== 'main');
      await catalog.fastForwardBranch(one, 'main', ref);
    }
    const reopened = open().open('audit');
    const report = await reopened.check();
    assert.equal(report.atomic, true);
    if (action === 'before publication') {
      assert.equal(report.ok, true);
      assert.deepEqual((await reopened.merge({ revision })).published, ['orders', 'stores']);
      assert.equal(attempts, 2);
      assert.deepEqual(await read(one), [a, b]);
      assert.deepEqual(await read(two), [c]);
      await reopened.drop();
    } else {
      assert.equal(report.ok, false);
      assert.deepEqual(report.published, action === 'rollback' ? ['orders', 'stores'] : ['orders']);
      await assert.rejects(open().open('audit').merge({ revision }), { code: 'CONFLICT' });
      assert.equal(attempts, 1);
      assert.deepEqual(await read(one), action === 'rollback' ? [a] : [a, b]);
      assert.deepEqual(await read(two), action === 'rollback' ? [c] : []);
      await reopened.drop({ abandon: true });
    }
  });
}
