import assert from 'node:assert/strict';
import { test } from 'node:test';
import { openTable } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { compare, differences, reconcile } from '../../dist/branch/diff.js';
import { a, b, c, fixture } from './fixtures.mjs';

function inspect(inputs, limit, keys = ['id']) {
  return compare(inputs, keys, limit, (index) => {
    const changes = differences(index);
    const conflicts = [];
    const edit = reconcile(index, keys, (row) => conflicts.push(row));
    return { changes, conflicts, edit, rows: [...index.rows()], write: [...index.rows(edit === 'append')] };
  });
}

test('comparisons preserve value types, ordering and conflict images across the spill boundary', async () => {
  const before = {
    id: new Uint8Array([0, 255]),
    time: new Date(1700000000000),
    detail: new Map([[1n, [null, -0, NaN, Infinity, -Infinity, undefined]]]),
    nested: { ['__proto__']: 'data', $bigint: 'literal' },
  };
  const stable = { id: -5n, ['__proto__']: 'ordinary column', value: false, count: Number.MAX_VALUE };
  const after = { ...before, time: new Date(1700000000010) };
  const live = { ...before, time: new Date(1700000000020) };
  const insert = { id: 'i-5', value: 'hello\0world' };
  const base = [a, b, c, stable, before];
  const staged = [c, { ...b, region: 'changed' }, stable, after, insert];
  const current = [live, stable, b, a, c];
  const expected = await inspect({ base, staged, current }, 1000);
  assert.equal(expected.edit, 'overwrite');
  assert.deepEqual(expected.rows, [live, stable, staged[1], c, insert]);
  assert.deepEqual(expected.conflicts, [
    { key: { id: before.id }, base: before, staged: after, current: live },
  ]);
  for (let limit = 0; limit <= base.length + staged.length + current.length; limit++) {
    assert.deepEqual(await inspect({ base, staged, current }, limit), expected);
  }
});

test('an insert-only plan streams only fresh inserts in their original order', async () => {
  const extra = { id: 4n, region: 'extra' };
  for (const limit of [0, 1, 4, 7, 8, 100]) {
    const plan = await inspect({ base: [a], staged: [c, a, b, extra], current: [b, a] }, limit);
    assert.equal(plan.edit, 'append');
    assert.deepEqual(plan.rows, [b, a, c, extra]);
    assert.deepEqual(plan.write, [c, extra]);
    assert.deepEqual(plan.conflicts, []);
  }
});

test('duplicate keys fail on every input, including the first row after spilling', async () => {
  for (const limit of [0, 1, 2, 3, 4, 5, 10]) {
    for (const side of ['base', 'staged', 'current']) {
      await assert.rejects(
        inspect({ base: [a], staged: [a], current: [a], [side]: [a, b, { ...a }] }, limit),
        /unique/,
      );
    }
  }
  for (const comparisonRows of [NaN, -1, 0.1, Infinity, '1', 2 ** 53]) {
    assert.throws(() => new Lakebranch('work', { comparisonRows }), { code: 'INVALID' });
  }
});

for (const table of ['orders', 'stores']) {
  test(table + ' stages streamed replacements with identical previews after reopening', async (t) => {
    const { work, sources, lake, delta, ice } = await fixture(t);
    const original = await lake.create('proposed', { [table]: sources[table] });
    const proposed = { ...a, region: 'mine' };
    await original.overwrite(table, [proposed, b]);
    if (table === 'orders') {
      await (await openTable(delta)).append([c]);
    } else {
      await (await LocalTable.open(ice)).append([c]);
    }
    const disk = new Lakebranch(work, { comparisonRows: 0 }).open('proposed');
    const preview = await original.preview(table, ['id']);
    assert.deepEqual(await disk.preview(table, ['id']), preview);
    assert.deepEqual(await disk.changes(table, ['id']), await original.changes(table, ['id']));
    const fresh = await disk.rebase('rebased', { revision: preview.revision, keys: { [table]: ['id'] } });
    assert.equal((await fresh.diff())[0].change, 'overwrite');
    assert.deepEqual(
      (await fresh.read(table)).sort((x, y) => Number(x.id - y.id)),
      [b, c, proposed],
    );
    await fresh.merge();
    await fresh.drop();
    await original.drop();
  });
}

test('Delta checks key collisions in retained files, additions and updated files', async (t) => {
  const { work, sources, delta } = await fixture(t);
  const lake = new Lakebranch(work, { comparisonRows: 0 });
  const original = await lake.create('proposed', { orders: sources.orders });
  await original.append('orders', [b, c]);
  const revision = (await original.check()).revision;
  const rebase = () => original.rebase('fresh', { revision, keys: { orders: ['id'] } });
  const current = await (await openTable(delta)).append([a]);
  await assert.rejects(rebase(), /unique/);
  const changed = await current.overwrite([{ ...a, region: 'corrected' }, b]);
  const fresh = await rebase();
  assert.deepEqual(
    (await fresh.read('orders')).sort((x, y) => Number(x.id - y.id)),
    [b, c, { ...a, region: 'corrected' }],
  );
  await fresh.drop();
  await changed.overwrite([{ ...b, region: 'different' }]);
  await assert.rejects(rebase(), { code: 'CONFLICT' });
  assert.deepEqual(
    (await lake.list()).map((review) => review.name),
    ['proposed'],
  );
  await original.drop();
});

test('Delta streams a multi-batch rebase and publishes it once', async (t) => {
  const { work, sources, delta } = await fixture(t);
  const lake = new Lakebranch(work, { comparisonRows: 1 });
  const original = await lake.create('proposed', { orders: sources.orders });
  const rows = Array.from({ length: 4100 }, (_, i) => ({ id: BigInt(i + 10), region: 'extra' }));
  await original.append('orders', rows);
  const current = await (await openTable(delta)).append([b, rows[0]]);
  const revision = (await original.check()).revision;
  const fresh = await original.rebase('fresh', { revision, keys: { orders: ['id'] } });
  const [{ change, base, head }] = await fresh.diff();
  assert.deepEqual([change, head - base], ['append', 1n]);
  await fresh.merge();
  const merged = await openTable(delta);
  assert.equal(merged.version, current.version + 1n);
  const actual = (await merged.read()).sort((x, y) => Number(x.id - y.id));
  assert.deepEqual(actual, [b, ...rows, a]);
  await fresh.drop();
  await original.drop();
});

test('shared-file validation reports the first duplicate before scanning later invalid keys', async () => {
  for (const limit of [0, 1, 2, 100]) {
    await assert.rejects(
      inspect({ base: [a], staged: [a], current: [{ id: null }], sharedBase: true }, limit),
      /unique/,
    );
    await assert.rejects(
      inspect({ base: [a], staged: [b], current: [a, { id: null }], sharedBase: true }, limit),
      /unique/,
    );
  }
});

test('unchanged scans validate the whole key set when main appends or replaces rows', async () => {
  for (const limit of [0, 1, 2, 3, 100]) {
    const base = [a, b];
    const inputs = { base, staged: base };
    const extended = { ...inputs, current: [c], mainExtendsBase: true };
    assert.deepEqual((await inspect(extended, limit)).rows, [a, b, c]);
    assert.deepEqual((await inspect({ ...inputs, current: base }, limit)).rows, base);
    assert.deepEqual((await inspect({ ...inputs, current: [c, a] }, limit)).rows, [c, a]);
    await assert.rejects(inspect({ ...extended, current: [c, b] }, limit), /unique/);
    await assert.rejects(inspect({ ...extended, current: [c, c] }, limit), /unique/);
    await assert.rejects(inspect({ ...extended, current: [{ id: null }] }, limit), /scalar/);
    const repeated = [a, a];
    await assert.rejects(inspect({ base: repeated, staged: repeated, current: repeated }, limit), /unique/);
  }
});

for (const order of ['first', 'last']) {
  test('append previews preserve main file order with the shared rows ' + order, async () => {
    const entered = { id: 9n, region: 'new' };
    const ours = { ...c, region: 'proposed' };
    for (const limit of [0, 1, 3, 100]) {
      const result = await inspect(
        { base: [a, b], staged: [ours, entered], current: [c], sharedBase: true, baseOrder: order },
        limit,
      );
      assert.deepEqual(result.rows, order === 'first' ? [a, b, c, entered] : [c, a, b, entered]);
      assert.deepEqual(result.conflicts, [{ key: { id: c.id }, base: null, current: c, staged: ours }]);
      assert.deepEqual(result.write, [entered]);
    }
  });
}
