import assert from 'node:assert/strict';
import { symlink } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable, openTable, s, variantScalarValue, VARIANT_NULL } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Lakebranch } from 'lakeflow/branch';
import { captureRows } from '../../dist/branch/capture.js';
import { packVariants, unpackVariants } from '../../dist/branch/variant.js';
import { a, b, fixture, root } from './fixtures.mjs';

const initial = Uint8Array.of(1, 2, 3);
function binaryRow(id, payload) {
  return { id, payload, detail: { blob: payload }, items: [payload], byKey: new Map([['first', payload]]) };
}
async function prepare(t, format) {
  const folder = await root(t);
  const path = join(folder, 'data');
  const rows = [binaryRow(1n, initial)];
  if (format === 'delta') {
    const schema = s.struct({
      id: s.long(),
      payload: s.binary(),
      detail: s.struct({ blob: s.binary() }),
      items: s.array(s.binary()),
      byKey: s.map(s.string(), s.binary()),
    });
    await createTable(path, schema, { rows });
  } else {
    const schema = defineSchema([
      required('id', 'long'),
      required('payload', 'binary'),
      required('detail', { type: 'struct', fields: [required('blob', 'binary')] }),
      required('items', { type: 'list', element: 'binary' }),
      required('byKey', { type: 'map', key: 'string', value: 'binary' }),
    ]);
    await (await LocalTable.create(path, schema)).append(rows);
  }
  return { path, work: join(folder, 'work') };
}

for (const format of ['delta', 'iceberg']) {
  for (const edit of ['append', 'overwrite']) {
    test(
      format + ' ' + edit + ' captures shared byte windows through comparison, rebase and publication',
      async (t) => {
        const { path, work } = await prepare(t, format);
        const branch = await new Lakebranch(work).create('review', { data: { format, path } });
        const bytes = new Uint8Array(new SharedArrayBuffer(32), 7, 3);
        bytes.set([6, 7, 8]);
        const id = edit === 'append' ? 2n : 1n;
        const row = binaryRow(id, bytes);
        const staged = binaryRow(id, Uint8Array.of(6, 7, 8));
        const pending = branch[edit]('data', [row]);
        bytes.fill(99);
        row.items.length = 0;
        row.byKey.clear();
        row.detail.blob = initial;
        await pending;
        const change =
          edit === 'append'
            ? { type: 'insert', after: staged }
            : { type: 'update', before: binaryRow(1n, initial), after: staged };
        const current = format === 'delta' ? await openTable(path) : await LocalTable.open(path);
        const added = binaryRow(3n, Uint8Array.of(10));
        await current.append([added]);
        const expected = edit === 'append' ? [binaryRow(1n, initial), staged, added] : [staged, added];
        const sorted = (rows) => rows.sort((x, y) => Number(x.id - y.id));
        for (const comparisonRows of [0, 100]) {
          const reopened = new Lakebranch(work, { comparisonRows }).open('review');
          assert.deepEqual(await reopened.changes('data', ['id']), [change]);
          const preview = await reopened.preview('data', ['id']);
          assert.deepEqual(preview.conflicts, []);
          assert.deepEqual(sorted(preview.rows), expected);
          const next = await reopened.rebase('new' + comparisonRows, {
            revision: preview.revision,
            keys: { data: ['id'] },
          });
          assert.deepEqual(sorted(await next.read('data')), expected);
          if (comparisonRows === 100) {
            await next.merge();
          }
          await next.drop();
        }
        const main =
          format === 'delta'
            ? await (await openTable(path)).read()
            : await Array.fromAsync((await LocalTable.open(path)).scan());
        assert.deepEqual(sorted(main), expected);
        await branch.drop();
      },
    );
  }
}

test('class records preserve scalar identity, JSON null and ordinary lookalikes', async (t) => {
  const folder = await root(t);
  const path = join(folder, 'data');
  const schema = {
    type: 'struct',
    fields: [
      { name: 'id', type: 'long', nullable: false, metadata: {} },
      { name: 'payload', type: 'variant', nullable: true, metadata: {} },
    ],
  };
  await createTable(path, schema, { rows: [] });
  const stamp = variantScalarValue({ type: 'timestamp', value: 123456789n });
  const tag = Object.getOwnPropertySymbols(stamp)[0];
  class Record {
    constructor(id, payload) {
      this.id = id;
      this.payload = payload;
    }
  }
  const rows = [
    new Record(1n, stamp),
    new Record(2n, { deep: [stamp], plain: { ...stamp }, literal: { $variant: null } }),
    new Record(3n, VARIANT_NULL),
  ];
  const branch = await new Lakebranch(join(folder, 'work'), { comparisonRows: 0 }).create('review', {
    data: { format: 'delta', path },
  });
  const pending = branch.overwrite('data', rows);
  rows[1].payload.deep.length = 0;
  await pending;
  const verify = (items) => {
    assert.equal(items[0].payload[tag], true);
    assert.equal(items[1].payload.deep[0][tag], true);
    assert.equal(items[1].payload.plain[tag], undefined);
    assert.deepEqual(items[1].payload.literal, { $variant: null });
    assert.equal(items[2].payload, VARIANT_NULL);
  };
  verify(await branch.read('data'));
  const preview = await branch.preview('data', ['id']);
  verify(preview.rows);
  const fresh = await branch.rebase('fresh', { revision: preview.revision, keys: { data: ['id'] } });
  verify(await fresh.read('data'));
  await fresh.merge();
  verify(await (await openTable(path)).read());
  await fresh.drop();
  await branch.drop();
});

test('capture reads each array slot and aliased field once and copies only visible bytes', () => {
  let fields = 0,
    slots = 0;
  const bytes = Buffer.alloc(1024 * 1024).subarray(256, 260);
  bytes.set([1, 2, 3, 4]);
  const alias = {
    get number() {
      return ++fields;
    },
    ['__proto__']: 'data',
  };
  const when = new Date(123);
  const row = { first: alias, second: alias, bytes, when, items: new Map([[alias, [alias, bytes, when]]]) };
  const input = [row];
  Object.defineProperty(input, '0', {
    get() {
      slots++;
      return row;
    },
  });
  const [copy] = captureRows(input);
  bytes.fill(99);
  when.setTime(999);
  assert.equal(fields, 1);
  assert.equal(slots, 1);
  assert.equal(copy.first.number, 1);
  assert.equal(copy.first, copy.second);
  assert.notEqual(copy.first, alias);
  assert.equal(copy.first.__proto__, 'data');
  assert.equal(Object.getPrototypeOf(copy.first), Object.prototype);
  assert.equal(copy.items.get(copy.first)[0], copy.first);
  assert.equal(copy.items.get(copy.first)[1], copy.bytes);
  assert.deepEqual(copy.bytes, Uint8Array.of(1, 2, 3, 4));
  assert.equal(copy.bytes.buffer.byteLength, 4);
  assert.equal(copy.when.getTime(), 123);
  assert.equal(copy.items.get(copy.first)[2], copy.when);
});

test('staging reads each field once and invalid inputs leave the review intact', async (t) => {
  const { lake, sources } = await fixture(t);
  const review = await lake.create('review', sources);
  for (const name of ['orders', 'stores']) {
    let calls = 0;
    const row = {
      get id() {
        calls++;
        return calls === 1 ? b.id : a.id;
      },
      region: b.region,
    };
    await review.overwrite(name, [row]);
    assert.equal(calls, 1);
    assert.deepEqual(await review.read(name), [b]);
    const before = await review.check();
    const cycle = {};
    cycle.self = cycle;
    for (const invalid of [
      null,
      {},
      [null],
      new Array(1),
      [[]],
      [new Map()],
      [{ ...a, region: () => 1 }],
      [{ ...a, region: cycle }],
      [{ ...a, region: new Set() }],
    ]) {
      await assert.rejects(review.append(name, invalid), { code: 'INVALID' });
    }
    await assert.rejects(
      review.overwrite(name, [
        {
          ...a,
          get region() {
            throw new Error('field unavailable');
          },
        },
      ]),
      /field unavailable/,
    );
    assert.deepEqual(await review.check(), before);
    assert.deepEqual(await review.read(name), [b]);
  }
  await review.drop();
});

test('ordinary maps keep their input and escaped keys keep iteration order', () => {
  const row = {
    data: new Map([
      [1n, initial],
      [2n, { nested: [1n] }],
    ]),
  };
  assert.equal(packVariants(row), row);
  const tag = variantScalarValue({ type: 'date', value: 4 });
  const input = {
    data: new Map([
      ['before', 1n],
      [tag, VARIANT_NULL],
      ['after', 2n],
    ]),
  };
  const restored = unpackVariants(packVariants(input));
  assert.deepEqual([...restored.data], [...input.data]);
  assert.equal([...restored.data.keys()][1][Object.getOwnPropertySymbols(tag)[0]], true);
});

test('alternate paths to the same physical source are rejected before pinning', async (t) => {
  const { folder, lake, sources } = await fixture(t);
  for (const source of Object.values(sources)) {
    const link = join(folder, source.format + '-link');
    await symlink(source.path, link, 'dir');
    await assert.rejects(lake.create('review', { one: source, two: { ...source, path: link } }), {
      code: 'INVALID',
    });
    assert.deepEqual(await lake.list(), []);
  }
});
