import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FileStorage, openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { compare, reconcile } from '../../dist/branch/diff.js';
import { a, b, c, fixture } from './fixtures.mjs';

const sort = (rows) => [...rows].sort((x, y) => Number(x.id - y.id));
const order = (id, region) => ({ id: BigInt(id), region });

for (const table of ['orders', 'stores']) {
  test(table + ' preview preserves both sides of conflicts, staging and publication guards', async (t) => {
    const { lake, work, sources, delta, ice, mainIce, mainDelta } = await fixture(t);
    const replace = async (rows) => {
      if (table === 'orders') {
        return (await openTable(delta)).overwrite(rows);
      }
      return (await LocalTable.open(ice)).replacePartitions(rows, { overwriteByRowFilter: true });
    };
    const read = table === 'orders' ? mainDelta : mainIce;
    const d = order(4, 'north');
    const e = order(5, 'east');
    const f = order(6, 'south');
    const g = order(7, 'west');
    const adjacent = order(a.id - 1n, 'north');
    const base = [a, adjacent, b, c, d, e, f, g];
    await replace(base);
    const branch = await lake.create('review', { [table]: sources[table] });
    const staged = [
      order(a.id, 'branch'),
      adjacent,
      order(2, 'changed'),
      d,
      order(5, 'same'),
      order(6, 'edited'),
      order(8, 'new'),
      order(9, 'shared'),
      order(10, 'ours'),
    ];
    const current = [
      order(a.id, 'main'),
      order(adjacent.id, 'main'),
      order(3, 'changed'),
      d,
      order(5, 'same'),
      f,
      order(8, 'concurrent'),
      order(9, 'shared'),
      order(11, 'theirs'),
    ];
    await branch.overwrite(table, staged);
    const { revision } = await branch.check();
    await replace(current);
    const reopened = new Lakebranch(work).open('review');
    const before = await reopened.check();
    const preview = await reopened.preview(table, ['id']);
    assert.equal(preview.table, table);
    assert.equal(preview.revision, revision);
    for (const field of ['base', 'head', 'current']) {
      assert.equal(preview[field], before.changes[0][field]);
    }
    if (table === 'orders') {
      assert.equal(preview.current, preview.head);
    }
    const conflict = (id, base, staged, current) => ({ key: { id: BigInt(id) }, base, staged, current });
    assert.deepEqual(
      preview.conflicts.sort((x, y) => Number(x.key.id - y.key.id)),
      [
        conflict(2, b, order(2, 'changed'), null),
        conflict(3, c, null, order(3, 'changed')),
        conflict(8, null, order(8, 'new'), order(8, 'concurrent')),
        conflict(a.id, a, order(a.id, 'branch'), order(a.id, 'main')),
      ],
    );
    assert.deepEqual(
      sort(preview.rows),
      sort([...current.filter((row) => row.id !== f.id), order(6, 'edited'), order(10, 'ours')]),
    );
    assert.deepEqual(await reopened.check(), before);
    assert.deepEqual(sort(await reopened.read(table)), sort(staged));
    assert.deepEqual(sort(await reopened.readBase(table)), sort(base));
    await assert.rejects(reopened.merge({ revision }), { code: 'CONFLICT' });
    assert.deepEqual(sort(await read()), sort(current));
    await reopened.drop();
  });

  test(table + ' preview combines disjoint changes from an empty table for a new review', async (t) => {
    const { lake, sources, delta, ice, mainIce, mainDelta } = await fixture(t, { empty: true });
    const tables = { [table]: sources[table] };
    const original = await lake.create('original', tables);
    assert.deepEqual((await original.preview(table, ['id'])).rows, []);
    await original.append(table, [a]);
    const main = table === 'orders' ? await openTable(delta) : await LocalTable.open(ice);
    await main.append([b]);
    const plan = await original.preview(table, ['id']);
    assert.deepEqual(plan.conflicts, []);
    assert.deepEqual(sort(plan.rows), sort([a, b]));
    await assert.rejects(original.merge({ revision: plan.revision }), { code: 'CONFLICT' });
    const fresh = await lake.create('fresh', tables);
    assert.equal((await fresh.diff())[0].base, plan.current);
    await fresh.overwrite(table, plan.rows);
    const review = await fresh.check();
    await assert.rejects(fresh.merge({ revision: plan.revision }), { code: 'CONFLICT' });
    await fresh.merge({ revision: review.revision });
    await assert.rejects(fresh.preview(table, ['id']), { code: 'STATE' });
    assert.deepEqual(sort(await (table === 'orders' ? mainDelta : mainIce)()), sort([a, b]));
    await fresh.drop();
    await original.drop();
  });
}

test('key validation covers the current snapshot and accepts composite keys', async (t) => {
  const { lake, sources, delta } = await fixture(t);
  const branch = await lake.create('review', { orders: sources.orders });
  const repeated = { ...a, region: 'north' };
  await (await openTable(delta)).append([repeated]);
  for (const keys of [[], [''], ['id', 'id'], ['missing'], ['id'], 'id', null]) {
    await assert.rejects(branch.preview('orders', keys), { code: 'INVALID' });
  }
  const keys = ['region', 'id'];
  const pending = branch.preview('orders', keys);
  keys.pop();
  assert.deepEqual((await pending).rows, [a, repeated]);
  await branch.drop();
});

test('a changed Delta schema or missing pin blocks comparison', async (t) => {
  const { lake, sources, delta } = await fixture(t);
  const branch = await lake.create('review', { orders: sources.orders });
  await (
    await openTable(delta)
  ).addColumns([{ name: 'extra', type: 'string', nullable: true, metadata: {} }]);
  await assert.rejects(branch.preview('orders', ['id']), /schema changed/);
  const storage = new FileStorage(delta);
  const [marker] = await storage.list('_lakebranch');
  await storage.remove('_lakebranch/' + marker.name);
  await assert.rejects(branch.preview('orders', ['id']), /Missing Delta review marker/);
  await branch.drop();
});

test('every absent, unchanged or changed row combination follows three-way comparison', async () => {
  const key = ['tenant', 'id'];
  const states = [null, 'one', 'two', 'three'];
  const rows = (value) => (value === null ? [] : [{ tenant: 'a|b', id: a.id, value }]);
  for (const limit of [0, 100]) {
    for (const base of states)
      for (const staged of states)
        for (const current of states) {
          const result = await compare(
            { base: rows(base), staged: rows(staged), current: rows(current) },
            key,
            limit,
            (index) => {
              const conflicts = [];
              reconcile(index, key, (item) => conflicts.push(item));
              return { rows: [...index.rows()], conflicts };
            },
          );
          const conflict = new Set([base, staged, current]).size === 3;
          assert.deepEqual(result.rows, rows(current === base ? staged : current));
          assert.equal(result.conflicts.length, Number(conflict));
          if (conflict) assert.deepEqual(result.conflicts[0].key, { tenant: 'a|b', id: a.id });
        }
  }
});
