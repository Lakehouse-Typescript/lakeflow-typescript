import assert from 'node:assert/strict';
import test from 'node:test';
import { Table, tableFromArrays, tableFromIPC, tableToIPC } from 'arrow-typescript';
import { arrowContract, arrowRecord } from 'lakeflow/types/arrow';

const readings = arrowRecord([
  { name: 'id', type: 'int64' },
  { name: 'name', type: 'string', nullable: true },
  { name: 'time', type: { kind: 'timestamp', unit: 'us' } },
  { name: 'balance', type: { kind: 'decimal', precision: 26, scale: 4 } },
  { name: 'bytes', type: 'bytes' },
]);
const rows = [-(1n << 63n), 9007199254740992n, 9007199254740993n, (1n << 63n) - 1n].map((id, i) => ({
  id,
  name: [null, '', '東京', 'cafe\u0301'][i],
  time: BigInt(i - 1),
  balance: -123456789012345678901234n + BigInt(i),
  bytes: Uint8Array.of(0, i, 255).subarray(1),
}));

test('Arrow encodes sliced batches directly into each wire format', () => {
  const [batch] = readings.table(rows).batches;
  const table = new Table(readings.schema, [batch.slice(1), batch.slice(0, 0), batch.slice(0, 1)]);
  for (const mode of ['file', 'stream']) {
    const input = tableFromIPC(tableToIPC(table, mode));
    const projected = arrowContract(input.schema);
    for (const format of ['json', 'protojson', 'avro', 'sql', 'native']) {
      const expected = [...rows.slice(1), rows[0]].map((r) => readings.encode(r, format));
      assert.deepEqual([...projected.encodeRows(input, format)], expected);
      assert.deepEqual(
        input.batches.flatMap((b) => [...readings.encodeRows(b, format)]),
        expected,
      );
      if (format === 'json') {
        assert.deepEqual([...readings.encodeRows(input)], expected);
      }
    }
  }
});

test('Arrow checks schema and target for empty batches and validates values on demand', () => {
  const record = arrowRecord([{ name: 'temperature', type: 'float64' }]);
  const empty = new Table(record.schema, []);
  assert.deepEqual([...record.encodeRows(empty)], []);
  assert.throws(() => [...record.encodeRows(empty, 'other')], /format/);
  assert.throws(() => [...readings.encodeRows(empty)], /schema/);
  const source = tableFromArrays({ temperature: [1.25, Infinity] }, record.schema);
  const values = record.encodeRows(source);
  assert.deepEqual(values.next().value, { temperature: 1.25 });
  assert.throws(() => values.next(), /temperature: Expected a finite number/);
});
