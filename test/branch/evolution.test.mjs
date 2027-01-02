import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cp, rename } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { bearerToken, createSQLiteCatalogServer } from 'iceberg-catalog';
import { RestCatalog } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { locked } from '../../dist/branch/journal.js';
import { a, b, fixture, root, schema } from './fixtures.mjs';

async function setup(t, mode) {
  const folder = await root(t);
  const workspace = join(folder, 'reviews');
  if (mode === 'local') {
    const path = join(folder, 'stores');
    await LocalTable.create(path, schema);
    return {
      lake: new Lakebranch(workspace),
      source: { format: 'iceberg', path },
      load: () => LocalTable.open(path),
    };
  }
  const token = randomUUID();
  const server = await createSQLiteCatalogServer({
    database: join(folder, 'catalog.sqlite'),
    warehouse: join(folder, 'warehouse'),
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const { port } = await server.listen(0, '127.0.0.1');
  t.after(() => server.close());
  const catalog = await RestCatalog.connect('http://127.0.0.1:' + port, { token, allowLocalFileIO: true });
  const identifier = { namespace: ['retail'], name: 'stores' };
  await catalog.createNamespace(identifier.namespace);
  await catalog.createTable(identifier, schema);
  return {
    lake: new Lakebranch(workspace, { catalog }),
    source: { format: 'iceberg', identifier },
    load: () => catalog.loadTable(identifier),
  };
}

for (const mode of ['local', 'REST']) {
  test(mode + ' Iceberg reviews compare every snapshot using the schema at branch creation', async (t) => {
    const { lake, source, load } = await setup(t, mode);
    const original = await (await load()).append([a]);
    await original.updateSchema((edit) =>
      edit.renameColumn('id', 'store_id').renameColumn('region', 'district').addColumn('note', 'string'),
    );
    const existing = { store_id: a.id, district: a.region, note: null };
    const added = { store_id: 2n, district: 'north', note: 'new' };
    const branch = await lake.create('review', { stores: source });
    assert.deepEqual(await branch.readBase('stores'), [existing]);
    assert.deepEqual(await Array.fromAsync(branch.scan('stores')), [existing]);
    const checked = await branch.check(async ({ read }) => {
      assert.deepEqual(await read('stores'), [existing]);
    });
    assert.equal(checked.ok, true);

    await branch.append('stores', [added]);
    assert.deepEqual(await Array.fromAsync(branch.scan('stores', { base: true })), [existing]);
    assert.deepEqual(await branch.changes('stores', ['store_id']), [{ type: 'insert', after: added }]);
    const preview = await branch.preview('stores', ['store_id']);
    assert.deepEqual(preview.conflicts, []);
    assert.deepEqual(preview.rows, [existing, added]);
    await branch.merge({ revision: preview.revision });
    assert.deepEqual(new Set(await Array.fromAsync((await load()).scan())), new Set([existing, added]));
    await branch.drop();
  });
}

test('Iceberg reviews detect schema changes made after branch creation', async (t) => {
  const { lake, source, load } = await setup(t, 'local');
  await (await load()).append([a]);
  const branch = await lake.create('review', { stores: source });
  await (await load()).updateSchema((edit) => edit.renameColumn('region', 'district'));
  assert.equal((await branch.check()).ok, false);
  await assert.rejects(branch.readBase('stores'), { code: 'CONFLICT' });
  await assert.rejects(branch.preview('stores', ['id']), { code: 'CONFLICT' });
  await assert.rejects(branch.merge(), { code: 'CONFLICT' });
  await branch.drop();
});

for (const formatVersion of [2, 3]) {
  test(
    'Iceberg v' + formatVersion + ' detects a restored schema even with the original ID and ref',
    async (t) => {
      const { folder, work, ice, lake, mainDelta, sources } = await fixture(t, { formatVersion });
      const metadata = join(ice, 'metadata');
      const backup = join(folder, 'backup');
      const base = await LocalTable.open(ice);
      await cp(metadata, backup, { recursive: true });
      const approved = await base.updateSchema((edit) => edit.renameColumn('region', 'district'));
      const branch = await lake.create('delivery', sources);
      await branch.append('orders', [b]);
      const { revision } = await branch.check();
      const ref = await locked(
        work,
        async (log) => log.find('delivery').entries.find((e) => e.name === 'stores').ref,
      );
      await rename(metadata, join(folder, 'approved'));
      await cp(backup, metadata, { recursive: true });
      const fork = await (
        await LocalTable.open(ice)
      ).updateSchema((edit) => edit.renameColumn('region', 'area'));
      assert.equal(approved.uuid(), fork.uuid());
      assert.equal(approved.schema['schema-id'], fork.schema['schema-id']);
      await fork.setRef(ref, base.currentSnapshot()['snapshot-id'], 'branch');
      const reopened = new Lakebranch(work).open('delivery');
      const report = await reopened.check();
      assert.equal(report.ok, false);
      assert.match(report.changes.find((c) => c.table === 'stores').conflict, /schema/);
      for (const call of [
        () => reopened.read('stores'),
        () => reopened.preview('stores', ['id']),
        () => reopened.rebase('replacement', { revision, keys: { orders: ['id'] } }),
        () => reopened.merge({ revision }),
      ]) {
        await assert.rejects(call(), { code: 'CONFLICT' });
      }
      assert.deepEqual(await mainDelta(), [a]);
      await reopened.drop();
    },
  );
}

for (const mode of ['local', 'REST']) {
  test(mode + ' review pins Iceberg field aliases and accepts equivalent JSON', async (t) => {
    const { lake, source, load } = await setup(t, mode);
    const key = 'schema.name-mapping.default';
    const table = await (await load()).append([a]);
    const mapped = await table.updateProperties({ [key]: '[{"field-id":1,"names":["id"]}]' });
    const review = await lake.create('aliases', { stores: source });
    const same = await (await load()).updateProperties({ [key]: '[ { "names": ["id"], "field-id": 1 } ]' });
    assert.equal(same.schema['schema-id'], mapped.schema['schema-id']);
    assert.equal((await review.check()).ok, true);
    await same.updateProperties({ [key]: '[{"names":["id","external_id"],"field-id":1}]' });
    assert.equal((await review.check()).ok, false);
    await assert.rejects(review.merge(), { code: 'CONFLICT' });
    await review.drop();
  });
}

test('a review from an older journal can export staged rows and requires a new publication review', async (t) => {
  const { work, sources, lake, mainIce } = await fixture(t);
  const review = await lake.create('older', { stores: sources.stores });
  await review.append('stores', [b]);
  await locked(work, async (log) => {
    const state = log.find('older');
    delete state.entries[0].schemaDigest;
    log.save(state);
  });
  const reopened = new Lakebranch(work).open('older');
  assert.equal((await reopened.read('stores')).length, 2);
  assert.equal((await reopened.check()).ok, false);
  await assert.rejects(reopened.merge(), { code: 'CONFLICT' });
  assert.deepEqual(await mainIce(), [a]);
  await reopened.drop();
});
