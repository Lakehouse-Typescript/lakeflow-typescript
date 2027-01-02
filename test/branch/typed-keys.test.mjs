import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s, variantScalarValue, VARIANT_NULL } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { decodeJson, encodeJson } from '../../dist/branch/cli-json.js';
import { root } from './fixtures.mjs';

const minus = { id: -0, tenant: 'A', nested: { note: 'original' } };
const plus = { ...minus, id: 0 };

async function fixture(t, format, comparisonRows, rows) {
  const folder = await root(t);
  const path = join(folder, 'data');
  if (format === 'delta') {
    const schema = s.struct({ id: s.double(), tenant: s.string(), nested: s.struct({ note: s.string() }) });
    await createTable(path, schema, { rows });
  } else {
    const schema = defineSchema([
      required('id', 'double'),
      required('tenant', 'string'),
      required('nested', { type: 'struct', fields: [required('note', 'string')] }),
    ]);
    const table = await LocalTable.create(path, schema);
    if (rows.length) {
      await table.append(rows);
    }
  }
  const lake = new Lakebranch(join(folder, 'work'), { comparisonRows });
  return lake.create('review', { data: { format, path } });
}

async function rebase(branch, keys, name = 'next') {
  const { revision } = await branch.check();
  return branch.rebase(name, { revision, keys: { data: keys } });
}

for (const [store, comparisonRows] of [
  ['SQLite', 0],
  ['memory', 100],
]) {
  for (const format of ['delta', 'iceberg']) {
    test(format + ' in ' + store + ' checks key fields on empty snapshots', async (t) => {
      const branch = await fixture(t, format, comparisonRows, []);
      assert.deepEqual(await branch.changes('data', ['id']), []);
      assert.deepEqual((await branch.preview('data', ['tenant', 'id'])).rows, []);
      for (const keys of [['missing'], ['id', 'missing'], ['nested']]) {
        await assert.rejects(branch.changes('data', keys), { code: 'INVALID' });
        await assert.rejects(branch.preview('data', keys), { code: 'INVALID' });
        await assert.rejects(rebase(branch, keys), { code: 'INVALID' });
      }
      await (await rebase(branch, ['id'])).drop();
      await branch.drop();
    });

    test(format + ' in ' + store + ' preserves signed zero in single and composite keys', async (t) => {
      const branch = await fixture(t, format, comparisonRows, [minus]);
      const choices = [['id'], ['tenant', 'id']];
      await branch.overwrite('data', [plus]);
      for (const keys of choices) {
        assert.deepEqual(await branch.changes('data', keys), [
          { type: 'delete', before: minus },
          { type: 'insert', after: plus },
        ]);
        assert.deepEqual((await branch.preview('data', keys)).rows, [plus]);
      }
      const fresh = await rebase(branch, ['tenant', 'id']);
      assert.deepEqual(await fresh.read('data'), [plus]);
      await fresh.drop();
      await branch.overwrite('data', [minus, plus]);
      for (const keys of choices) {
        assert.deepEqual(await branch.changes('data', keys), [{ type: 'insert', after: plus }]);
        assert.deepEqual((await branch.preview('data', keys)).rows, [minus, plus]);
      }
      await branch.overwrite('data', [minus, minus]);
      for (const keys of choices) {
        await assert.rejects(branch.changes('data', keys), { code: 'INVALID' });
        await assert.rejects(branch.preview('data', keys), { code: 'INVALID' });
        await assert.rejects(rebase(branch, keys), { code: 'INVALID' });
      }
      await branch.drop();
    });
  }

  test('Delta Variant values retain their types through ' + store + ' comparison and rebase', async (t) => {
    const folder = await root(t);
    const path = join(folder, 'data');
    const schema = {
      type: 'struct',
      fields: [
        { name: 'id', type: 'long', nullable: false, metadata: {} },
        { name: 'payload', type: 'variant', nullable: true, metadata: {} },
      ],
    };
    const stamp = variantScalarValue({ type: 'timestamp', value: 123456789n });
    const tag = Object.getOwnPropertySymbols(stamp)[0];
    const rows = [
      { id: 1n, payload: stamp },
      { id: 2n, payload: VARIANT_NULL },
      { id: 3n, payload: { deep: [stamp], literal: { $variant: null } } },
      { id: 4n, payload: null },
    ];
    const verify = (result, expected) => {
      assert.deepEqual(result, expected);
      assert.equal(result[0].payload[tag], expected[0].payload[tag]);
      assert.equal(result[2].payload.deep[0][tag], true);
    };
    await createTable(path, schema, { rows });
    const lake = new Lakebranch(join(folder, 'work'), { comparisonRows });
    const branch = await lake.create('review', { data: { format: 'delta', path } });
    verify((await branch.preview('data', ['id'])).rows, rows);
    const reopened = new Lakebranch(join(folder, 'work'), { comparisonRows: 3 }).open('review');
    verify((await reopened.preview('data', ['id'])).rows, rows);
    const foreign = Object.freeze(
      Object.defineProperty({ ...stamp }, Symbol('Variant scalar'), { value: true }),
    );
    for (const payload of [foreign, Symbol('Delta Variant null')]) {
      await assert.rejects(branch.overwrite('data', [{ id: 1n, payload: { deep: [payload] } }]), {
        code: 'INVALID',
        message: /same delta-typescript installation/,
      });
    }
    verify(await branch.read('data'), rows);
    await branch.overwrite('data', rows);
    verify(await branch.read('data'), rows);
    assert.deepEqual(await branch.changes('data', ['id']), []);
    const staged = [{ id: 1n, payload: { ...stamp } }, ...rows.slice(1)];
    await branch.overwrite('data', staged);
    const changes = await branch.changes('data', ['id']);
    assert.deepEqual(changes, [{ type: 'update', before: rows[0], after: staged[0] }]);
    assert.equal(changes[0].before.payload[tag], true);
    assert.equal(changes[0].after.payload[tag], undefined);
    verify((await branch.preview('data', ['id'])).rows, staged);
    const fresh = await rebase(branch, ['id']);
    verify(await fresh.read('data'), staged);
    await fresh.merge({ revision: (await fresh.check()).revision });
    verify(await (await openTable(path)).read(), staged);
    const current = variantScalarValue({ type: 'timestamp', value: 987654321n });
    await (await openTable(path)).overwrite([{ id: 1n, payload: current }, ...rows.slice(1)]);
    const { conflicts, rows: proposed } = await branch.preview('data', ['id']);
    assert.equal(conflicts.length, 1);
    assert.equal(conflicts[0].base.payload[tag], true);
    assert.equal(conflicts[0].staged.payload[tag], undefined);
    assert.equal(conflicts[0].current.payload[tag], true);
    assert.equal(proposed[0].payload[tag], true);
    assert.equal(proposed[0].payload.value, current.value);
    await assert.rejects(rebase(branch, ['id'], 'conflicted'), { code: 'CONFLICT' });
    await fresh.drop();
    await branch.drop();
  });
}

test('CLI round-trips typed Variant values, JSON null and escaped records inside maps', () => {
  const scalar = variantScalarValue({ type: 'decimal', unscaled: 1234567890123456789n, scale: 5 });
  const data = new Map([
    ['nested', [scalar, VARIANT_NULL, null, { $variant: null }, { $variant: [scalar] }]],
  ]);
  const value = decodeJson(encodeJson(data));
  assert.deepEqual(value, data);
  const tag = Object.getOwnPropertySymbols(scalar)[0];
  assert.equal(value.get('nested')[0][tag], true);
  assert.equal(value.get('nested')[4].$variant[0][tag], true);
  for (const bad of [
    { type: 'unknown', value: 1 },
    { type: 'timestamp', value: 123 },
    { type: ['time'], value: 1n },
  ]) {
    assert.throws(() => decodeJson('{"$variant":' + encodeJson(bad) + '}'), /Invalid \$variant/);
  }
});
