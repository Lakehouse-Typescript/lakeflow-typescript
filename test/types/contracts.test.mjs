import assert from 'node:assert/strict';
import test from 'node:test';
import { tableFromIPC, tableToIPC } from 'arrow-typescript';
import { contractColumns, defineRecord } from 'lakeflow/types';
import { arrowContract, arrowRecord } from 'lakeflow/types/arrow';

const projection = {
  type: 'struct',
  fields: [
    { name: 'order_id', required: true, type: 'long' },
    { name: 'revision', required: true, type: 'int' },
    { name: 'amount', required: true, type: 'decimal(26, 4)' },
    { name: 'observed', required: true, type: 'timestamptz' },
    { name: 'name', required: false, type: 'string' },
  ],
};

test('one projection supplies JSON, native and Arrow fields for a pre-epoch payment', () => {
  const record = arrowRecord(contractColumns(projection));
  const row = {
    order_id: 9007199254740993n,
    revision: 2,
    amount: -12345678901234567890123456n,
    observed: -1n,
    name: null,
  };
  const wire = {
    order_id: '9007199254740993',
    revision: 2,
    amount: '-1234567890123456789012.3456',
    observed: '1969-12-31T23:59:59.999999Z',
    name: null,
  };
  assert.deepEqual(record.encode(row), wire);
  const optional = { ...wire };
  delete optional.name;
  assert.deepEqual(record.decode(optional), row);
  assert.deepEqual([...record.rows(tableFromIPC(tableToIPC(record.table([row]))))], [row]);
  const schema = record.jsonSchema();
  assert.equal(schema.additionalProperties, false);
  assert.deepEqual(schema.required, ['order_id', 'revision', 'amount', 'observed']);
  assert.deepEqual(schema.properties.name, { type: ['string', 'null'] });
  assert.deepEqual(schema.properties.revision, {
    type: 'integer',
    minimum: -2147483648,
    maximum: 2147483647,
  });
  assert.equal(schema.properties.observed.format, 'date-time');
  for (const name of ['order_id', 'amount', 'observed']) {
    assert.match(wire[name], new RegExp(schema.properties[name].pattern, 'u'));
  }
  schema.properties.revision.minimum = 0;
  schema.required.pop();
  assert.equal(record.jsonSchema().properties.revision.minimum, -2147483648);
  assert.equal(record.jsonSchema().required.length, 4);
});

test('Arrow contract field IDs and version survive IPC and projection changes stay isolated', () => {
  const input = {
    fields: [
      { name: 'id', type: 'int64', nullable: false, metadata: { 'PARQUET:field_id': '19' } },
      {
        name: 'observed',
        type: { kind: 'timestamp', timezone: 'UTC', unit: 'ns' },
        nullable: false,
        metadata: {},
      },
      {
        name: 'amount',
        type: { kind: 'decimal', precision: 22, scale: 5, bitWidth: 128 },
        nullable: true,
        metadata: {},
      },
    ],
    metadata: { contract: 'station', version: '1.2.3' },
  };
  const expected = structuredClone(input);
  const record = arrowContract(input);
  input.fields[1].type.unit = 'us';
  input.fields[0].metadata['PARQUET:field_id'] = '24';
  input.metadata.version = '2';
  const row = { id: 9007199254740993n, observed: 1n, amount: 1399n };
  const result = tableFromIPC(tableToIPC(record.table([row])));
  assert.deepEqual(result.schema, expected);
  assert.equal(record.encode(row).observed, '1970-01-01T00:00:00.000000001Z');
  assert.deepEqual([...record.rows(result)], [row]);
  assert.equal(record.encode(row).amount, '0.01399');
});

const matcher = (type) =>
  new RegExp(defineRecord([{ name: 'x', type }]).jsonSchema().properties.x.pattern, 'u');

test('64-bit wire patterns cover every boundary without floating point conversion', () => {
  const signed = matcher('int64');
  const unsigned = matcher('uint64');
  const limit = 1n << 63n;
  const points = [
    0n,
    1n,
    7n,
    99n,
    9007199254740993n,
    limit - 1n,
    limit,
    limit + 1n,
    2n * limit - 1n,
    2n * limit,
  ];
  for (const bound of [limit - 1n, limit, 2n * limit - 1n]) {
    for (let power = 1n; power <= bound; power *= 10n) {
      const start = (bound / power) * power;
      points.push(start - 1n, start, start + 1n, start + power - 1n);
    }
  }
  for (const value of points.flatMap((n) => [n, -n])) {
    assert.equal(signed.test(String(value)), value >= -limit && value < limit);
    assert.equal(unsigned.test(String(value)), value >= 0n && value < 2n * limit);
  }
  for (const bad of ['-0', '00', '1e2', '1.0', '+1', '1\n', '']) {
    assert.doesNotMatch(bad, signed);
    assert.doesNotMatch(bad, unsigned);
  }
});

test('a scale change updates the event format, bounds, and native conversion together', () => {
  const current = structuredClone(projection);
  current.fields[2].type = 'decimal(26,2)';
  const original = defineRecord(contractColumns(projection));
  const next = defineRecord(contractColumns(current));
  const row = { order_id: 1n, revision: 1, amount: 12345n, observed: 0n, name: null };
  assert.equal(original.encode(row).amount, '1.2345');
  assert.equal(next.encode(row).amount, '123.45');
  assert.throws(() => next.decode(original.encode(row)), /amount: Decimal would lose precision/);
  const pattern = new RegExp(next.jsonSchema().properties.amount.pattern, 'u');
  assert.match(next.encode(row).amount, pattern);
  for (const bad of ['1.2345', '1.2', '1e2', '1'.repeat(25) + '.01', '01.11']) {
    assert.doesNotMatch(bad, pattern);
  }
  const unit = matcher({ kind: 'decimal', precision: 3, scale: 3 });
  assert.match('-0.001', unit);
  assert.doesNotMatch('1.000', unit);
  assert.match('9'.repeat(76), matcher({ kind: 'decimal', precision: 76, scale: 0 }));
  assert.doesNotMatch('1970-01-01T00:00:00.000Z', matcher({ kind: 'timestamp', unit: 'us' }));
});

test('primitive fields, canonical base64 and timestamps agree with the encoding', () => {
  for (const [type, target] of [
    ['boolean', 'boolean'],
    ['double', 'number'],
    ['binary', 'string'],
  ]) {
    const columns = contractColumns({ fields: [{ name: 'x', required: true, type }] });
    assert.equal(defineRecord(columns).jsonSchema().properties.x.type, target);
  }
  const pattern = matcher('bytes');
  for (let i = 0; i < 256; i++) {
    for (const bytes of [[], [i], [i, i], [i, i, i], [1, 2, 3, i]]) {
      assert.match(Buffer.from(bytes).toString('base64'), pattern);
    }
  }
  for (const text of ['AA', 'AB==', 'abx=', 'AAAA!', '____']) {
    assert.doesNotMatch(text, pattern);
  }
  for (const unit of ['s', 'ms', 'us', 'ns']) {
    const type = { kind: 'timestamp', unit };
    const record = defineRecord([{ name: 'x', type }]);
    assert.match(record.encode({ x: -1n }).x, matcher(type));
  }
});

test('ambiguous timezones, unsupported shapes and conflicting physical names fail at setup', () => {
  for (const type of [
    'timestamp',
    'timestamp_ns',
    'decimal(2,3)',
    'date',
    'decimal(3, -1)',
    { kind: 'timestamp', unit: 'ns' },
    { kind: 'list' },
    { type: 'struct' },
  ]) {
    assert.throws(() => contractColumns({ fields: [{ name: 'bad', required: true, type }] }), /bad:/);
  }
  for (const flags of [{}, { required: true, nullable: false }, { nullable: 0 }, { required: 'yes' }]) {
    assert.throws(() => contractColumns({ fields: [{ name: 'bad', type: 'int32', ...flags }] }), /bad:/);
  }
  assert.throws(() => contractColumns({ fields: [] }), /fields/);
  assert.throws(() => contractColumns({ fields: [...projection.fields, ...projection.fields] }), /distinct/);
});
