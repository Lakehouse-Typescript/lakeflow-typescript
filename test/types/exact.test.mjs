import test from 'node:test';
import assert from 'node:assert/strict';
import { compileAvroDatum, encodeAvroDecimal } from 'avro-type';
import { tableFromIPC, tableToIPC, tableFromArrays } from 'arrow-typescript';
import {
  int64,
  parseExactJson,
  stringifyExactJson,
  parseTimestamp,
  formatTimestamp,
  convertTime,
  parseDecimal,
  formatDecimal,
  signedBytes,
  fromSignedBytes,
  defineRecord,
} from 'lakeflow/types';
import { arrowRecord } from 'lakeflow/types/arrow';

const min = -(1n << 63n),
  max = (1n << 63n) - 1n;
const fields = [
  { name: 'id', type: 'int64' },
  { name: 'amount', type: { kind: 'decimal', precision: 26, scale: 4 } },
  { name: 'captured', type: { kind: 'timestamp', unit: 'us' } },
  { name: 'label', type: 'string', nullable: true },
  { name: 'raw', type: 'bytes' },
  { name: 'ready', type: 'bool' },
  { name: 'revision', type: 'int32' },
  { name: 'distance', type: 'float64' },
];
const reading = arrowRecord(fields);
const ingest = compileAvroDatum(reading.avroSchema('Reading'));
const row = {
  id: 9007199254740993n,
  amount: -123450n,
  captured: -1n,
  label: null,
  raw: Uint8Array.of(255, 2),
  ready: true,
  revision: 1,
  distance: 0.25,
};

test('a signed and unsigned integer each enforce their own limits', () => {
  for (const n of [min, min + 1n, -9007199254740993n, 0n, 9007199254740993n, max]) {
    assert.equal(int64(String(n)), n);
  }
  assert.equal(int64('18446744073709551615', true), (1n << 64n) - 1n);
  for (const value of [
    Number.MAX_SAFE_INTEGER + 1,
    1.25,
    '',
    true,
    ' 4',
    '03',
    '3e1',
    '4.0',
    null,
    min - 1n,
    max + 1n,
  ]) {
    assert.throws(() => int64(value));
  }
  assert.throws(() => int64(-1n, true));
  assert.throws(() => int64(1n << 64n, true));
  assert.throws(() => defineRecord([{ name: 'id', type: 'uint64' }]).avroSchema('Unsigned'), /signed/);
});

test('wide JSON tokens stay distinct and JSON strings remain strings', () => {
  const value = {
    ids: [9007199254740992n, 9007199254740993n, '9007199254740993', -9223372036854775808n],
    small: 1.5,
  };
  assert.deepEqual(parseExactJson(stringifyExactJson(value)), value);
  assert.equal(parseExactJson('9223372036854775808'), 1n << 63n);
  for (const n of [Infinity, NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => stringifyExactJson(n));
  }
  for (const s of ['1e400', '9007199254740993.0', '1e20']) {
    assert.throws(() => parseExactJson(s));
  }
  assert.throws(() => parseExactJson('02'));
});

test('decimal precision and trailing zeros stay exact', () => {
  assert.equal(parseDecimal('-0012.340000', 2, 4), -1234n);
  assert.equal(formatDecimal(-1n, 4, 4), '-0.0001');
  assert.equal(formatDecimal(0n, 0), '0');
  assert.equal(parseDecimal('0.00', 2, 2), 0n);
  assert.equal(parseDecimal('9'.repeat(76), 0, 76), 10n ** 76n - 1n);
  for (const s of ['0.001', '1e-3', '100.00', '0x10', '-0.00001']) {
    assert.throws(() => parseDecimal(s, 2, 4));
  }
  assert.throws(() => formatDecimal(12n, 2, 1));
  assert.throws(() => parseDecimal('0', 0, 77));
});

test('signed decimal byte boundaries match the independent Avro implementation', () => {
  for (let n = 0; n <= 120; n++) {
    for (const v of [(1n << BigInt(n)) - 1n, 1n << BigInt(n), -(1n << BigInt(n)), -(1n << BigInt(n)) - 1n]) {
      const bytes = signedBytes(v);
      assert.equal(fromSignedBytes(bytes), v);
      assert.deepEqual(bytes, encodeAvroDecimal(formatDecimal(v, 5), { precision: 38, scale: 5 }));
    }
  }
  assert.throws(() => fromSignedBytes(new Uint8Array()));
});

test('time conversions handle UTC offsets, leap years and pre-epoch fractions', () => {
  assert.equal(parseTimestamp('1970-01-01T00:59:59.999999+01:00'), -1n);
  assert.equal(parseTimestamp('1969-12-31T23:00:00-01:00'), 0n);
  assert.equal(parseTimestamp('2024-02-29T00:00:00Z', 's'), 1709164800n);
  assert.equal(formatTimestamp(-1n, 'ns'), '1969-12-31T23:59:59.999999999Z');
  for (const u of ['s', 'ms', 'us', 'ns']) {
    for (const v of [-86401n, -999n, -1n, 0n, 1n, 999n, 86401n])
      assert.equal(parseTimestamp(formatTimestamp(v, u), u), v);
  }
  for (const d of [
    '2023-02-29T00:00:00Z',
    '2024-02-29T24:00:00Z',
    '2023-01-01T01:00:00+24:00',
    '2020-01-01T00:00:00',
    '2020-01-01T00:00:00.000000001Z',
  ]) {
    assert.throws(() => parseTimestamp(d));
  }
  assert.equal(convertTime(-1000000n, 'ns', 'ms'), -1n);
  assert.throws(() => convertTime(-1n, 'ns', 'us'), /precision/);
});

test('canonical data travels via real Avro messages and IPC files', () => {
  const rows = [
    row,
    { ...row, id: min, amount: 10n ** 26n - 1n, raw: new Uint8Array(), label: '\uFEFF雪\0é', ready: false },
    { ...row, id: max, label: '', captured: 1780000000000001n },
  ];
  const restored = rows.map((item) => {
    const packet = ingest.encode(reading.encode(item, 'avro'));
    return reading.decode(ingest.decode(packet), 'avro');
  });
  assert.deepEqual(restored, rows);
  for (const format of ['file', 'stream']) {
    const ipc = tableToIPC(reading.table(restored), format);
    const decoded = [...reading.rows(tableFromIPC(ipc))];
    assert.deepEqual(decoded, rows);
    assert.deepEqual(
      decoded.map((r) => reading.parse(reading.stringify(r))),
      rows,
    );
  }
  assert.deepEqual([...reading.rows(reading.table([]))], []);
  assert.throws(() => [...reading.rows(tableFromArrays({ id: [1n] }))], /schema/);
});

test('plain SQL and ProtoJSON scalar mappings preserve the exact record', () => {
  for (const f of ['sql', 'protojson', 'json']) {
    const wire = reading.encode(row, f);
    assert.equal(wire.id, '9007199254740993');
    assert.equal(wire.amount, '-12.3450');
    assert.equal(wire.captured, '1969-12-31T23:59:59.999999Z');
    assert.deepEqual(reading.decode(wire, f), row);
  }
  assert.equal(reading.encode({ ...row, captured: 0n }, 'protojson').captured, '1970-01-01T00:00:00Z');
  assert.equal(reading.encode({ ...row, captured: 1000n }, 'protojson').captured, '1970-01-01T00:00:00.001Z');
  assert.deepEqual(reading.decode({ ...reading.encode(row), raw: '_wI' }, 'protojson').raw, row.raw);
});

test('schema and value failures identify columns and avoid ambiguous conversions', () => {
  assert.throws(() => defineRecord([]));
  assert.throws(() => defineRecord([fields[0], fields[0]]));
  assert.throws(() => reading.decode({ ...row, extra: 1 }), /extra/);
  assert.throws(() => reading.decode({ ...row, id: undefined }), /id/);
  for (const raw of ['?', 'ab=', 'x', 'abc===']) {
    assert.throws(() => reading.decode({ ...reading.encode(row), raw }), /raw/);
  }
  for (const bad of [
    { label: '\ud800' },
    { ready: 1 },
    { revision: 2 ** 31 },
    { distance: NaN },
    { amount: 1.5 },
  ]) {
    assert.throws(() => reading.encode({ ...row, ...bad }));
  }
  assert.throws(() => reading.transcode(row, 'native', 'unknown'));
  const custom = defineRecord([{ name: '__proto__', type: 'string' }]);
  assert.equal(custom.parse('{"__proto__":"ok"}').__proto__, 'ok');
  const fieldsCopy = [{ name: 'ts', type: { kind: 'timestamp', unit: 's' } }];
  const decoder = defineRecord(fieldsCopy);
  fieldsCopy[0].type.unit = 'ms';
  assert.equal(decoder.decode({ ts: 1000n }, 'avro').ts, 1n);
  assert.throws(() => decoder.decode({ ts: 999n }, 'avro'), /precision/);
});

test('Arrow ingestion snapshots binary views before moving to the next row', () => {
  const codec = arrowRecord([{ name: 'bytes', type: 'bytes' }]);
  function* stream() {
    const bytes = new Uint8Array(1);
    for (let i = 0; i < 3; i++) {
      bytes[0] = i;
      yield { bytes };
    }
  }
  const ipc = tableToIPC(codec.table(stream()), 'stream');
  assert.deepEqual(
    [...codec.rows(tableFromIPC(ipc))].map((row) => row.bytes[0]),
    [0, 1, 2],
  );
});

test('JSON timestamps require a textual UTC time or explicit offset', () => {
  const codec = defineRecord([{ name: 't', type: { kind: 'timestamp', unit: 'ms' } }]);
  for (const numeric of ['0.99999999999999999', '1e-400', '9007199254740991.1', '0']) {
    assert.throws(() => codec.parse('{"t":' + numeric + '}'), /RFC 3339/);
  }
  assert.equal(codec.decode({ t: -1n }, 'sql').t, -1n);
});
