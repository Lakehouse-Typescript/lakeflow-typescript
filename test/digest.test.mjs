import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { serialize, deserialize } from 'node:v8';
import { Pipeline, fromRows } from 'lakeflow';
import { batchDigest } from '../dist/digest.js';
import { temporary } from './temp.mjs';

test('publication fingerprints remain compatible across processes and object layouts', () => {
  const rows = [
    { id: 9007199254740993n, amount: -1200n, observed: new Date(-1), attachment: Uint8Array.of(0, 255) },
    { id: -1n, note: '€\n' },
  ];
  const expected = '2ee505fdd88545eb9df6d5011bcc4003a621161757b53e28ebb0b34b7663485a';
  assert.equal(batchDigest(rows), expected);
  assert.equal(batchDigest(deserialize(serialize(rows))), expected);
  assert.equal(
    batchDigest([
      {
        attachment: Buffer.from([55, 0, 255, 100]).subarray(1, 3),
        observed: new Date(-1),
        amount: -1200n,
        id: 9007199254740993n,
      },
      { note: '€\n', id: -1n },
    ]),
    expected,
  );
  assert.notEqual(batchDigest(rows.reverse()), expected);
});

test('SQLite publication can resume after a floating-point row changes V8 number storage', async (t) => {
  const checkpoint = join(temporary(t), 'readings');
  function open() {
    const flow = new Pipeline('readings', { checkpoint });
    const stream = flow.connect('source', fromRows([{ temperature_c: 1 }]));
    return { flow, stream };
  }
  const { flow, stream } = open();
  await flow.run();
  const source = flow.publicationSource(stream);
  let pending = null;
  const writer = {
    async snapshot() {
      return { source, offsets: new Map(), pending };
    },
    async run(batch, deliver) {
      if (pending) {
        assert.deepEqual(batch, pending);
      }
      pending = batch;
      await deliver('db');
    },
  };
  await assert.rejects(
    flow.publish(stream, writer, () => {
      throw new Error('lost ack');
    }),
    /lost ack/,
  );
  assert.equal(pending.digest, batchDigest([{ temperature_c: 1 }]));
  // A separate collection can introduce doubles for a previously integer-valued field.
  deserialize(serialize([{ temperature_c: 1.5 }]));
  const reopened = open();
  assert.equal(
    await reopened.flow.publish(reopened.stream, writer, (rows, sink) => {
      assert.deepEqual(rows, [{ temperature_c: 1 }]);
      return sink;
    }),
    1,
  );
});

test('different scalar types, numeric limits and binary views have independent fingerprints', () => {
  const values = [
    null,
    undefined,
    'undefined',
    false,
    true,
    0,
    -0,
    1,
    '1',
    1n,
    9007199254740992n,
    9007199254740993n,
    Number.EPSILON,
    NaN,
    Infinity,
    -Infinity,
    'NaN',
    new Date(0),
    new Date(1),
    Uint8Array.of(1),
    Uint8Array.of(2),
    Uint8Array.of(1).buffer,
    new DataView(Uint8Array.of(1).buffer),
    Int8Array.of(1),
    'AQ==',
    '\ud800',
    '\ufffd',
    [],
    new Array(1),
    [undefined],
    [null],
    ['undefined'],
    ['bigint', '1'],
    ['number', '-0'],
    new Map(),
    new Set(),
    {},
    { key: undefined },
    { key: null },
  ];
  const digests = values.map((value) => batchDigest([{ value }]));
  assert.equal(new Set(digests).size, values.length);
});

test('nested records use value semantics, maps and sets retain iteration order', () => {
  const value = { amount: 1n, bytes: new Uint8Array([2]) };
  const original = [{ items: [value, value], other: new Map([[1n, new Set(['a', 'b'])]]) }];
  const equivalent = [
    {
      other: new Map([[1n, new Set(['a', 'b'])]]),
      items: [structuredClone(value), { bytes: new Uint8Array([2]), amount: 1n }],
    },
  ];
  assert.equal(batchDigest(original), batchDigest(equivalent));
  assert.equal(batchDigest(original), batchDigest(deserialize(serialize(original))));
  equivalent[0].other.set(1n, new Set(['b', 'a']));
  assert.notEqual(batchDigest(original), batchDigest(equivalent));
  assert.notEqual(batchDigest([{ x: 'x\n' }, { x: 'y' }]), batchDigest([{ x: 'x\ny' }]));
});

test('invalid, cyclic and unsupported content fails before a token can be issued', () => {
  const cycle = {};
  cycle.recursive = [cycle];
  const circularMap = new Map();
  circularMap.set('self', circularMap);
  for (const value of [cycle, circularMap]) {
    assert.throws(() => batchDigest([{ value }]), /Cyclic publication/);
  }
  assert.throws(() => batchDigest([{ value: new Date(NaN) }]), /Invalid publication date/);
  for (const value of [
    Symbol(),
    () => 1,
    /x/,
    new Error('x'),
    new Uint8Array(new SharedArrayBuffer(1)),
    { [Symbol()]: 1 },
    {
      get id() {
        throw new Error('getter evaluated');
      },
    },
  ]) {
    assert.throws(() => batchDigest([{ value }]), /Unsupported .*publication/);
  }
});
