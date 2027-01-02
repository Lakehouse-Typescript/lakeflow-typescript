import test from 'node:test';
import assert from 'node:assert/strict';
import { decimal, field, schema, tableFromArrays, tableFromIPC, tableToIPC } from 'arrow-typescript';
import { diffRows, diffSorted, rowsFromBatches } from 'lakeflow/diff';

const columns = schema([field('id', 'int64'), field('amount', decimal(19, 2)), field('note', 'utf8')]);
const table = tableFromArrays(
  {
    id: [9007199254740992n, 9007199254740993n],
    amount: [123n, -9999999999999999999n],
    note: [null, '\uFEFFé\0a'],
  },
  columns,
);
const source = tableFromIPC(tableToIPC(table, 'file'));
const jsonRows = [
  { id: '9007199254740992', amount: '1.23', note: null },
  { id: '9007199254740993', amount: '-99999999999999999.99', note: '\uFEFFé\0a' },
];
const options = {
  keys: ['id'],
  schema: { id: 'integer', amount: { kind: 'decimal', scale: 2, precision: 19 } },
};
async function collect(input) {
  const rows = [];
  for await (const row of rowsFromBatches(input)) {
    rows.push(row);
  }
  return rows;
}

test('Arrow IPC tables and batch readers preserve adjacent IDs, decimal coefficients and nulls', async () => {
  const batch = source.batches[0];
  let closed = false;
  const reader = {
    schema: source.schema,
    async *[Symbol.asyncIterator]() {
      try {
        yield batch.slice(0, 1);
        yield batch.slice(1, 1);
        yield batch.slice(1, 2);
      } finally {
        closed = true;
      }
    },
  };
  assert.equal((await diffSorted(rowsFromBatches(reader), jsonRows, options)).matched, 2);
  assert.equal(closed, true);
  for (const value of [
    source,
    batch,
    [batch],
    { schema: source.schema, batches: [batch] },
    { schema: batch.schema, numRows: 2, getChildAt: (i) => batch.getChildAt(i) },
  ]) {
    const rows = await collect(value);
    assert.equal(diffRows(rows, jsonRows, options).equal, true);
    assert.deepEqual(rows, table.toArray());
  }
});

test('metadata validation, early termination and driver cleanup apply to empty and malformed batches', async () => {
  const batch = source.batches[0];
  const bad = { fields: [{ name: 'id' }, { name: 'id' }] };
  await assert.rejects(collect({ schema: bad, batches: [] }), /distinct/);
  await assert.rejects(collect({ numRows: 1, schema: source.schema, batches: [batch] }), /count/);
  await assert.rejects(collect({ numRows: -1, schema: source.schema, columns: [] }), /count/);
  await assert.rejects(collect({ numRows: 1, schema: source.schema, columns: batch.columns }), /disagree/);
  let closed = 0;
  async function* batches() {
    try {
      yield batch;
      yield batch.select(['id']);
    } finally {
      closed++;
    }
  }
  await assert.rejects(collect(batches()), /field order/);
  for await (const row of rowsFromBatches(batches())) {
    assert.equal(row.id, 9007199254740992n);
    break;
  }
  const ctl = new AbortController();
  const cursor = rowsFromBatches(batches(), { signal: ctl.signal });
  await cursor.next();
  ctl.abort();
  await assert.rejects(cursor.next(), { name: 'AbortError' });
  assert.equal(closed, 3);
});

test('ordinary data fields survive special property names', async () => {
  const data = {
    numRows: 1,
    schema: { fields: [{ name: '__proto__' }, { name: 'constructor' }] },
    columns: [
      { length: 1, get: () => 'text' },
      { length: 1, get: () => 34n },
    ],
  };
  const rows = await collect(data);
  assert.deepEqual(rows, [{ ['__proto__']: 'text', constructor: 34n }]);
  assert.equal(diffRows(rows, rows, { keys: ['__proto__'] }).matched, 1);
});

test('binary samples own only the visible Arrow bytes across duplicate and nullable keys', async () => {
  const id = -9223372036854775808n;
  const rows = tableFromArrays(
    {
      id: [null, id, id, 9223372036854775807n],
      bytes: [null, Uint8Array.of(7), Uint8Array.of(9, 8), new Uint8Array(4096)],
    },
    schema([field('id', 'int64'), field('bytes', 'binary')]),
  );
  const expected = [
    { id: null, bytes: null },
    { id: String(id), bytes: Uint8Array.of(7) },
  ];
  for (const format of ['file', 'stream']) {
    const batch = tableFromIPC(tableToIPC(rows, format)).batches[0];
    const input = rowsFromBatches([batch.slice(0, 2), batch.slice(2, 4)]);
    const report = await diffSorted(input, expected, { keys: ['id'], schema: { id: 'integer' } });
    assert.equal(report.matched, 2);
    assert.equal(report.leftDuplicates, 1);
    assert.equal(report.leftOnly, 2);
    const sample = report.samples[0];
    assert.equal(sample.key.id, id);
    assert.deepEqual(sample.left.bytes, Uint8Array.of(9, 8));
    assert.equal(sample.left.bytes.buffer.byteLength, 2);
  }
});

test('a driver can reuse shared binary views in keys and nested nullable values', async () => {
  const bytes = new Uint8Array(new SharedArrayBuffer(32));
  const key = bytes.subarray(0, 1);
  const value = bytes.subarray(10, 12);
  const fields = [{ name: 'key' }, { name: 'meta' }];
  async function* batches() {
    for (let i = 0; i < 4; ++i) {
      key[0] = i;
      value.set([i, i + 1]);
      const meta = new Map([['note', i % 2 ? null : { data: [value] }]]);
      yield {
        schema: { fields },
        numRows: 1,
        columns: [
          { length: 1, get: () => key },
          { length: 1, get: () => meta },
        ],
      };
    }
    bytes.fill(99);
  }
  const report = await diffSorted(rowsFromBatches(batches()), [], { keys: ['key'] });
  assert.deepEqual(
    report.samples.map((s) => s.key.key[0]),
    [0, 1, 2, 3],
  );
  const totals = await diffSorted(rowsFromBatches(batches()), [], { keys: ['key'], maxSamples: 0 });
  assert.deepEqual(totals, { ...report, samples: [] });
  for (const [i, sample] of report.samples.entries()) {
    assert.equal(sample.left.key, sample.key.key);
    assert.deepEqual(sample.left.meta.get('note'), i % 2 ? null : { data: [Uint8Array.of(i, i + 1)] });
  }
});
