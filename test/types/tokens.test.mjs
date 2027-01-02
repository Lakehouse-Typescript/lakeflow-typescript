import assert from 'node:assert/strict';
import test from 'node:test';
import { defineRecord, parseExactJson } from 'lakeflow/types';

const record = (type) => defineRecord([{ name: 'x', type }]);
const token = (x) => '{"x":' + x + '}';

test('fractional values near the precision boundary never round to an integer', () => {
  for (const x of [
    '9007199254740991.1',
    '0.99999999999999999',
    '1e-400',
    '-1e-9999999',
    '1.00000000000000001',
  ]) {
    for (const type of ['int32', 'int64', 'uint64']) {
      assert.throws(() => record(type).parse(token(x)), /x:/);
    }
    assert.throws(() => parseExactJson(x), /precision/);
  }
  const id = record('uint64');
  assert.deepEqual(id.parse(token('184467440737095516150e-1')), { x: 18446744073709551615n });
  assert.deepEqual(id.parse(token('0e999999999')), { x: 0n });
  for (const value of ['18446744073709551616', '1e30000000', '-1']) {
    assert.throws(() => id.parse(token(value)));
  }
});

test('bare JSON decimals have the same scale as their quoted counterparts', () => {
  const amount = record({ kind: 'decimal', precision: 24, scale: 3 });
  for (const v of ['42', '-1.123', '9007199254740993', '9007199254740993.000']) {
    assert.deepEqual(amount.parse(token(v)), amount.decode({ x: v }));
  }
  assert.deepEqual(amount.parse(token('12.3e-2')), { x: 123n });
  assert.throws(() => amount.parse(token('1e-4')), /precision/);
  assert.throws(() => amount.parse(token('1e21')), /precision/);
});

test('schema-aware floating point fields preserve the full finite range', () => {
  const doubles = record('float64');
  for (const x of [1e20, Number.MAX_VALUE, Number.MIN_VALUE, 0.5, -1e30]) {
    assert.deepEqual(doubles.parse(doubles.stringify({ x })), { x });
  }
  assert.throws(() => doubles.parse(token('1e400')), /finite/);
  assert.equal(doubles.decode({ x: '2.5' }, 'protojson').x, 2.5);
  for (const x of ['', ' ', '0xff', 'Infinity']) {
    assert.throws(() => doubles.decode({ x }, 'protojson'));
  }
});

test('ProtoJSON scalar forms and UTC bounds agree with the reference implementation', () => {
  assert.deepEqual(record('int64').parse('{"x":"1e2"}', 'protojson'), { x: 100n });
  assert.deepEqual(record('int32').decode({ x: '42.0' }, 'protojson'), { x: 42 });
  assert.throws(() => record('int64').decode({ x: '1e-400' }, 'protojson'));
  const time = record({ kind: 'timestamp', unit: 'us' });
  for (const x of ['0000-12-31T23:59:59Z', '0001-01-01T00:00:00+01:00', '9999-12-31T23:00:00-02:00', 0]) {
    assert.throws(() => time.decode({ x }, 'protojson'));
  }
  for (const x of ['0001-01-01T00:00:00Z', '9999-12-31T23:59:59.999999Z']) {
    assert.deepEqual(time.encode(time.decode({ x }, 'protojson'), 'protojson'), { x });
  }
  assert.throws(() => defineRecord([{ name: '\ud800', type: 'string' }]), /name/);
});
