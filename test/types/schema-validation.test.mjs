import assert from 'node:assert/strict';
import test from 'node:test';
import { defineRecord, formatDecimal, parseDecimal } from 'lakeflow/types';
import { arrowRecord } from 'lakeflow/types/arrow';

test('record decimals require both precision and scale before any rows are read', () => {
  for (const create of [defineRecord, arrowRecord]) {
    for (const type of [
      { kind: 'decimal', scale: 2 },
      { kind: 'decimal', precision: 21 },
      { kind: 'decimal', precision: '21', scale: 2 },
      { kind: 'decimal', precision: 1, scale: 2 },
      { kind: 'decimal', precision: 77, scale: 0 },
    ]) {
      assert.throws(() => create([{ name: 'amount', type }]), /amount: .*precision/);
    }
  }
});

test('quoted and bare amounts beyond 20 digits agree with both generated schemas', () => {
  const type = { kind: 'decimal', precision: 21, scale: 2 };
  const payment = defineRecord([{ name: 'amount', type }]);
  const text = '1234567890123456789.12';
  const row = { amount: 123456789012345678912n };
  assert.deepEqual(payment.parse('{"amount":' + text + '}'), row);
  assert.deepEqual(payment.parse(payment.stringify(row)), row);
  assert.match(text, new RegExp(payment.jsonSchema().properties.amount.pattern, 'u'));
  assert.deepEqual(payment.avroSchema('Payment').fields[0].type, {
    type: 'bytes',
    logicalType: 'decimal',
    precision: 21,
    scale: 2,
  });
  assert.equal(parseDecimal(text, 2), row.amount);
  assert.equal(formatDecimal(row.amount, 2), text);
});

test('nullable flags must be booleans so required values cannot silently become null', () => {
  for (const nullable of ['false', 0, 1, null]) {
    assert.throws(() => defineRecord([{ name: 'id', type: 'int64', nullable }]), /id: .*nullable/);
  }
  const required = defineRecord([{ name: 'id', type: 'int64', nullable: false }]);
  assert.throws(() => required.parse('{}'), /Required column id/);
  const optional = defineRecord([{ name: 'id', type: 'int64', nullable: true }]);
  assert.deepEqual(optional.parse('{}'), { id: null });
});

test('timestamp units and Avro names must be strings even when coercion would succeed', () => {
  const type = { kind: 'timestamp', unit: ['s'] };
  assert.throws(() => defineRecord([{ name: 'at', type }]), /at: .*time unit/);
  const record = defineRecord([{ name: 'id', type: 'int64' }]);
  for (const name of [undefined, null, ['Payment']]) {
    assert.throws(() => record.avroSchema(name), /Avro names/);
  }
});
