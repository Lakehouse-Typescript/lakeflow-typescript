import assert from 'node:assert/strict';
import test from 'node:test';
import { diffRows, diffSorted, diffUnordered } from 'lakeflow/diff';
import { prepare, settings } from '../../dist/diff/values.js';

const keys = ['id'];
const opts = { keys };
const row = (id, value = 'x') => ({ id, value });

test('empty sides, duplicate counts and stable matching within an unordered key', async () => {
  const a = [row(1, 'c'), row(1, 'a'), row(1, 'a'), row(2), row(3)];
  const b = [row(1, 'a'), row(1, 'b'), row(3), row(3)];
  const result = diffRows(a, b, opts);
  assert.deepEqual(result, {
    equal: false,
    leftRows: 5,
    rightRows: 4,
    matched: 2,
    changed: 1,
    leftOnly: 2,
    rightOnly: 1,
    leftDuplicates: 2,
    rightDuplicates: 2,
    samples: [
      { kind: 'changed', key: { id: 1 }, left: a[1], right: b[1], columns: ['value'] },
      { kind: 'leftOnly', key: { id: 1 }, left: a[0] },
      { kind: 'leftOnly', key: { id: 2 }, left: a[3] },
      { kind: 'rightOnly', key: { id: 3 }, right: b[2] },
    ],
  });
  assert.deepEqual(result, diffRows(a.toReversed(), b.toReversed(), opts));
  assert.deepEqual(result, await diffSorted(a, b, opts));
  assert.equal(a[0].value, 'c');
  for (const [l, r] of [
    [[], a],
    [a, []],
    [[], []],
    [b, b],
  ]) {
    const compare = diffRows(l, r, opts);
    assert.deepEqual(await diffSorted(l, r, opts), compare);
    assert.equal(compare.equal, l.length === r.length);
    assert.equal(compare.leftOnly, Math.max(0, l.length - r.length));
    assert.equal(compare.rightOnly, Math.max(0, r.length - l.length));
  }
});

test('exact payload types, signed edges, object order and embedded delimiters', () => {
  const base = [
    row(9007199254740992n, [1n, { tenant: 'north\0east', x: null }]),
    row(9007199254740993n, ['bigint', '1']),
    row(-9223372036854775808n, Uint8Array.of(255, 0, 1).subarray(1)),
    row(9223372036854775807n, new Date('2026-04-04')),
    row(
      'a',
      new Map([
        ['a', 1n],
        ['b', 2n],
      ]),
    ),
    row(null, { ['__proto__']: { amount: '1.00' } }),
  ];
  const copy = structuredClone(base);
  copy[0].value[1] = { x: null, tenant: 'north\0east' };
  copy[2].value = Buffer.from([0, 1]);
  copy[4].value = new Map([
    ['b', 2n],
    ['a', 1n],
  ]);
  assert(diffRows(base, copy, opts).equal);
  copy[1].value = 1n;
  copy[2].value = { 0: 0, 1: 1 };
  copy[3].value = copy[3].value.toISOString();
  copy[4].value = { a: 1n, b: 2n };
  assert.equal(diffRows(base, copy, opts).changed, 4);
  const composite = { keys: ['tenant', 'id'] };
  const x = [
    { tenant: 'a|b', id: 'c' },
    { tenant: 'a', id: 'b|c' },
  ];
  assert.equal(diffRows(x, [x[0], x[0]], composite).matched, 1);
  assert.equal(diffRows([row(1), row(1n)], [row('1'), row(1n)], opts).matched, 1);
  assert(diffRows([row({ a: '', b: 1n })], [row({ b: 1n, a: '' })], opts).equal);
});

test('missing, null, undefined and sparse list elements stay distinct', () => {
  const absent = { id: 1 },
    nil = { id: 1, v: null },
    undefinedValue = { id: 1, v: undefined };
  for (const [left, right] of [
    [absent, nil],
    [absent, undefinedValue],
    [nil, undefinedValue],
  ]) {
    const r = diffRows([left], [right], opts);
    assert.deepEqual(r.samples[0].columns, ['v']);
    assert.equal(r.changed, 1);
  }
  assert.equal(diffRows([row(1, new Array(1))], [row(1, [undefined])], opts).changed, 1);
  assert(diffRows([absent], [nil], { ...opts, columns: ['id'] }).equal);
  assert.throws(() => diffRows([{}], [], opts), /Missing key/);
  assert.throws(() => diffRows([{ id: undefined }], [], opts), /defined key/);
});

test('explicit schema matches decimal coefficients with text and catches attempts to round', () => {
  const schema = { amount: { kind: 'decimal', scale: 3, precision: 20 }, id: 'integer' };
  const left = [
    { id: '9007199254740993', amount: '-0012345678901234567.8910' },
    { id: 7, amount: '-0.000' },
  ];
  const right = [
    { id: 9007199254740993n, amount: -12345678901234567891n },
    { id: 7n, amount: 0n },
  ];
  assert(diffRows(left, right, { keys, schema }).equal);
  const wrong = structuredClone(right);
  wrong[0].amount++;
  assert.deepEqual(diffRows(left, wrong, { keys, schema }).samples[0].columns, ['amount']);
  for (const amount of [0.1, '1e4', 'NaN', '3.0001', '123456789012345678.9', 10n ** 20n]) {
    assert.throws(() => diffRows([{ id: 1, amount }], [], { keys, schema }));
  }
  for (const id of [9007199254740992, '3.0', '1e2']) {
    assert.throws(() => diffRows([{ id }], [], { keys, schema }));
  }
  assert(diffRows([{ id: null, amount: null }], [{ id: null, amount: null }], { keys, schema }).equal);
});

test('bounded examples leave all mismatch totals intact', () => {
  const a = Array.from({ length: 50 }, (_, i) => row(i));
  const b = Array.from({ length: 50 }, (_, i) => row(i + 5, 'changed'));
  for (const maxSamples of [0, 1, 20, 90]) {
    const r = diffRows(a, b, { keys, maxSamples });
    assert.equal(r.changed, 45);
    assert.equal(r.leftOnly, 5);
    assert.equal(r.rightOnly, 5);
    assert.equal(r.equal, false);
    assert.equal(r.samples.length, Math.min(maxSamples, 55));
  }
});

test('totals-only preparation releases source rows and the backing pages of key views', () => {
  const page = new Uint8Array(128 * 1024);
  page[10] = 37;
  const input = { id: page.subarray(10, 11), value: 42, ignored: page };
  const config = settings({ keys, columns: ['value'], maxSamples: 0 });
  for (const copy of [false, true]) {
    const prepared = prepare(input, config, copy);
    assert.ok(prepared.row === undefined, 'retained a source row');
    assert.ok(prepared.parts[0].value === undefined, 'retained a key view');
  }
});

test('totals match sampled reports across duplicate groups with reused binary keys', async () => {
  function* scan(entries) {
    const page = new Uint8Array(4096);
    const item = { id: page.subarray(10, 11), value: '', ignored: page };
    for (const [id, value] of entries) {
      item.id[0] = id;
      item.value = value;
      yield item;
    }
    page.fill(255);
  }
  const left = [
    [1, 'a'],
    [1, 'b'],
    [1, 'a'],
    [2, 'c'],
    [4, 'd'],
  ];
  const right = [
    [1, 'b'],
    [1, 'c'],
    [3, 'c'],
    [4, 'd'],
  ];
  const options = { keys, columns: ['value'], runRows: 1 };
  const sampled = diffRows(scan(left), scan(right), options);
  assert.deepEqual(
    sampled.samples.map((s) => s.kind),
    ['changed', 'leftOnly', 'leftOnly', 'rightOnly'],
  );
  for (const compare of [diffRows, diffSorted, diffUnordered]) {
    for (const maxSamples of [0, 1, 3]) {
      const report = await compare(scan(left), scan(right), { ...options, maxSamples });
      assert.deepEqual(report, { ...sampled, samples: sampled.samples.slice(0, maxSamples) });
    }
  }
});

test('sorted streams stop copying unselected fields once the sample limit is full', async () => {
  let reads = 0;
  function* input() {
    yield row(1, 'first');
    yield row(2, 'lookahead');
    for (let i = 0; i < 50; i++) {
      yield {
        id: 2,
        value: i,
        get ignored() {
          reads++;
          return 0;
        },
      };
    }
  }
  const options = { keys, columns: ['value'], maxSamples: 1 };
  const report = await diffSorted(input(), [row(1, 'changed'), row(2, 10)], options);
  assert.equal(reads, 0);
  assert.deepEqual(
    report.samples.map((s) => s.left.value),
    ['first'],
  );
  assert.equal(report.matched, 1);
  assert.equal(report.changed, 1);
  assert.equal(report.leftOnly, 50);
  assert.equal(report.leftDuplicates, 50);
  await assert.rejects(diffSorted(input(), [], { ...options, maxGroupRows: 10 }), /maxGroupRows/);
});

test('rejects unsupported data and malformed comparison options', () => {
  for (const options of [
    { keys: [] },
    { keys: ['x', 'x'] },
    { keys: [''] },
    { keys, maxSamples: NaN },
    { keys, maxGroupRows: 0 },
    { keys, columns: [] },
    { keys, nulls: 'middle' },
    { keys, schema: { x: 'bad' } },
    { keys, schema: { x: { kind: 'decimal', precision: 0, scale: 0 } } },
  ]) {
    assert.throws(() => diffRows([], [], options));
  }
  const cycle = {};
  cycle.child = cycle;
  for (const value of [
    cycle,
    NaN,
    Infinity,
    Number.MAX_SAFE_INTEGER + 1,
    () => {},
    Symbol(),
    new Set(),
    new Date(NaN),
  ]) {
    assert.throws(() => diffRows([row(1, value)], [], opts));
  }
  assert.throws(() => diffRows([new Date()], [], opts));
});

test('streaming enforces ordering, group size, null policy, UTF-8 order and cancellation', async () => {
  const a = [row(null), row('A'), row('\uE000'), row('🧊')];
  assert((await diffSorted(a, a, opts)).equal);
  const b = [row(1), row(2), row(null)];
  assert((await diffSorted(b, b, { keys, nulls: 'last' })).equal);
  await assert.rejects(diffSorted(a, b, opts), /Right input out of order at row 2/);
  await assert.rejects(diffSorted([row(2), row(1)], [], opts), /Left input out of order/);
  await assert.rejects(diffSorted([row(3), row(3)], [], { keys, maxGroupRows: 1 }), /maxGroupRows/);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(diffSorted(a, a, { keys, signal: controller.signal }), { name: 'AbortError' });
  assert.throws(() => diffRows(a, a, { keys, signal: controller.signal }), { name: 'AbortError' });
});

test('text keys follow UTF-8 byte order and break encoding ties by the original string', async () => {
  const suffixes = [
    '',
    '\0',
    'a',
    'é',
    '\uD7FF',
    '\uE000',
    'Ａ',
    '\uFFFF',
    '\u{10000}',
    '🚚',
    '🚛',
    '\u{10FFFF}',
    '\uD800',
    '\uDC00',
    '\uFFFD',
    '\uD800z',
    '\uDC00a',
    '\uFFFDa',
    '\uD800\uD800',
    '\uFFFD\uFFFD',
  ];
  const ids = ['', 'tenant🚚/', '🏞\uFE0F/'].flatMap((prefix) => suffixes.map((suffix) => prefix + suffix));
  const expected = ids.toSorted((a, b) => {
    const bytes = Buffer.compare(Buffer.from(a), Buffer.from(b));
    if (bytes || a === b) {
      return bytes;
    }
    return a < b ? -1 : 1;
  });
  const sorted = expected.map((id) => row(id));
  const reversed = sorted.toReversed();
  const options = { keys, columns: ['value'], maxGroupRows: 1, maxSamples: ids.length };
  for (const result of [
    diffRows(reversed, [], options),
    await diffSorted(sorted, [], options),
    await diffUnordered(reversed, [], { ...options, runRows: 1 }),
  ]) {
    assert.equal(result.leftDuplicates, 0);
    assert.deepEqual(
      result.samples.map((sample) => sample.key.id),
      expected,
    );
  }
  const totals = await diffUnordered(reversed, sorted, { ...options, runRows: 2, maxSamples: 0 });
  assert.equal(totals.matched, ids.length);
});

test('streaming closes both cursors on failure and retains stable rows from a reused buffer', async () => {
  const closed = new Set();
  async function* read(name, keys) {
    const item = row(0);
    try {
      for (const id of keys) {
        item.id = id;
        yield item;
      }
    } finally {
      closed.add(name);
    }
  }
  const result = await diffSorted(read('a', [1, 2, 3]), read('b', [2]), opts);
  assert.deepEqual(
    result.samples.map((s) => s.left.id),
    [1, 3],
  );
  await assert.rejects(diffSorted(read('c', [0, 1, 2, 3]), read('d', [0, 2, 1]), opts), /out of order/);
  assert.deepEqual(closed, new Set(['a', 'b', 'c', 'd']));
});

test('a streaming source can reuse both the primary key and a nested binary buffer', async () => {
  async function* input() {
    const item = { id: new Uint8Array(1), nested: { bytes: new Uint8Array(1) } };
    for (let i = 0; i < 4; ++i) {
      item.id[0] = i;
      item.nested.bytes[0] = 10 * i;
      yield item;
    }
  }
  const result = await diffSorted(input(), [], opts);
  assert.deepEqual(
    result.samples.map((sample) => sample.key.id[0]),
    [0, 1, 2, 3],
  );
  assert.deepEqual(
    result.samples.map((sample) => sample.left.nested.bytes[0]),
    [0, 10, 20, 30],
  );
});

test('a failed first row closes the peer without draining its duplicate group', async () => {
  let closed = false;
  let reads = 0;
  async function* peer() {
    try {
      for (let i = 0; i < 4096; i++) {
        reads++;
        yield row(1);
      }
    } finally {
      closed = true;
    }
  }
  await assert.rejects(diffSorted([{}], peer(), opts), /Missing key/);
  assert(closed);
  assert.ok(reads > 0 && reads < 4096, 'peer reads: ' + reads);
});

test('a peer cleanup error does not replace the input error', async () => {
  let closed = false,
    id = 0;
  const peer = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      return { done: false, value: row(id++) };
    },
    async return() {
      closed = true;
      throw new Error('cleanup failed');
    },
  };
  async function* invalid() {
    await new Promise((resolve) => setImmediate(resolve));
    yield {};
  }
  await assert.rejects(diffSorted(peer, invalid(), opts), /Missing key/);
  assert(closed);
});

test('scheduled cancellation interrupts a ready duplicate group and closes both inputs', async () => {
  const controller = new AbortController();
  const reason = new Error('stop comparison');
  let closed = 0,
    reads = 0;
  function* input() {
    try {
      for (let i = 0; i < 8192; i++) {
        reads++;
        yield row(1);
      }
    } finally {
      closed++;
    }
  }
  setImmediate(() => controller.abort(reason));
  await assert.rejects(
    diffSorted(input(), input(), { keys, signal: controller.signal }),
    (error) => error === reason,
  );
  assert.equal(closed, 2);
  assert.ok(reads < 8192, 'rows read across both inputs: ' + reads);
});

test('in-memory comparison checks for cancellation at the end of each iterator', () => {
  for (const side of ['left', 'right']) {
    const controller = new AbortController();
    function* input() {
      yield row(1);
      controller.abort();
    }
    const a = side === 'left' ? input() : [];
    const b = side === 'right' ? input() : [];
    assert.throws(() => diffRows(a, b, { keys, signal: controller.signal }), { name: 'AbortError' });
  }
});
